"""Deterministic crash-campaign engine.

Each campaign runs in a real directory with fsynced file-backed services and
exercises, in one seeded scenario:

  1. N_AB native messages produced to A (service objects reopened between
     batches to simulate independent service restarts);
  2. the AB bridge runs under randomized crash injection at every durable
     window; after a few segments are done, a crash is forced immediately
     after sealing a segment -- leaving an unacknowledged segment that the
     old generation would retry;
  3. the switch protocol: begin_switch fences epoch-1 tokens; a stale
     old-generation publisher retries the pending segment and is rejected;
     a new epoch-2 drain bridge takes the journal over, recovers every
     pending segment and converges the takeover gate;
  4. commit_switch flips to BA (epoch 3); post-commit zombie retries are
     fenced again;
  5. N_BA native segments are produced to B and the BA bridge runs with
     independent crashes;
  6. quiet convergence followed by full invariant verification and a
     recompute-vs-journal cross-check.

Crashes are simulated hard process deaths: the injected Crash unwinds the
actor, all in-memory state is discarded, and the next generation reopens the
durable files and replays.  ``tests/test_subprocess_chaos.py`` adds real
SIGKILL coverage of the CLI bridge process.
"""
from __future__ import annotations

import json
import random
import shutil
import tempfile
import traceback
from pathlib import Path
from typing import Any, Callable

from .bridge import Bridge, SegmentPolicy, StaleBridgePublisher
from .durable import AuditLog, Crash, Faults, FencedError, atomic_write_json
from .gate import Control, ProducerCred
from .journal import BridgeJournal
from .mapping import takeover_conditions
from .model import ORIGIN_A, ORIGIN_B, member_sha
from .services import PointwiseService, SegmentService
from .verify import verify_campaign


def fixed_payload(tag: str, length: int) -> str:
    base = f"PAYLOAD[{tag}] "
    if length <= len(base):
        return base[:length]
    return base + ("x" * (length - len(base)))


class CampaignAborted(RuntimeError):
    def __init__(self, reason: str, root: str, gate: dict[str, Any] | None = None):
        super().__init__(reason)
        self.reason = reason
        self.root = root
        self.gate = gate


def _fresh_ab_bridge(root: Path, audit: AuditLog, faults: Faults, policy: SegmentPolicy,
                     bridge_id: str, instance_tag: str) -> Bridge:
    token = Control(root).mint_token(bridge_id, "AB", instance_id=instance_tag)
    return Bridge(root, "AB", token, audit=audit, faults=faults, policy=policy)


def _fresh_ba_bridge(root: Path, audit: AuditLog, faults: Faults, policy: SegmentPolicy,
                     bridge_id: str, instance_tag: str) -> Bridge:
    token = Control(root).mint_token(bridge_id, "BA", instance_id=instance_tag)
    return Bridge(root, "BA", token, audit=audit, faults=faults, policy=policy)


def _ab_members_from_journal(root: Path, row: dict[str, Any], audit: AuditLog) -> list[dict[str, Any]]:
    a = PointwiseService(root, audit=audit, faults=Faults(prob=0.0))
    members = []
    for ref in row["members"]:
        e = a.get(int(ref["a_seq"]))
        if e is None:
            raise RuntimeError(f"cannot resolve A seq {ref['a_seq']} for zombie retry")
        members.append(
            {
                "msg_id": e.msg_id,
                "origin": e.origin,
                "payload": e.payload,
                "a_seq": e.seq,
                "sha": member_sha(e.msg_id, e.payload),
            }
        )
    return members


def run_campaign(
    seed: int,
    base_dir: str | Path | None = None,
    prob: float | None = None,
    force_points: tuple[str, ...] = (),
    keep_root: bool = False,
    n_ab: int | None = None,
    n_ba_seg: int | None = None,
    verbose: bool = False,
) -> dict[str, Any]:
    rng = random.Random(seed * 7919 + 13)
    if prob is None:
        prob = rng.uniform(0.03, 0.08)
    faults = Faults(rng=rng, prob=prob, force_points=force_points)
    root = Path(tempfile.mkdtemp(prefix=f"bl-chaos-{seed}-", dir=str(base_dir) if base_dir else None))
    audit = AuditLog(root)
    control = Control(root)
    control.init()

    manifest: dict[str, Any] = {
        "seed": seed,
        "root": str(root),
        "messages": [],
        "fence_rejections": 0,
        "crashes": 0,
        "crash_events": [],
        "script": {},
    }

    def say(msg: str) -> None:
        if verbose:
            print(f"[seed {seed}] {msg}")

    try:
        policy_kind = rng.choice(["latency", "batch", "batch"])
        k = int(rng.choice([2, 4, 8, 16]))
        policy = SegmentPolicy.latency() if policy_kind == "latency" else SegmentPolicy.batch(k)
        payload_len = int(rng.choice([32, 64, 128, 256]))
        n_ab_msgs = int(n_ab if n_ab is not None else rng.randint(20, 48))
        n_ba_segments = int(n_ba_seg if n_ba_seg is not None else rng.randint(8, 20))
        ba_max_members = int(rng.choice([1, 2, 3, 5]))
        manifest["script"] = {
            "policy": policy.as_dict(), "payload_len": payload_len,
            "n_ab_messages": n_ab_msgs, "n_ba_segments": n_ba_segments,
            "ba_max_members": ba_max_members, "crash_prob": prob,
            "force_points": list(force_points),
        }
        say(f"start policy={policy.name} k={policy.max_entries} n_ab={n_ab_msgs} n_ba={n_ba_segments}")

        producer_a = ProducerCred(target="A", producer_id=f"pa-{seed}")
        producer_b = ProducerCred(target="B", producer_id=f"pb-{seed}")

        # ---- Wave 1 AB production (quiet; service objects reopened) -------
        prod_a = PointwiseService(root, audit=audit, faults=Faults(prob=0.0))
        for i in range(1, n_ab_msgs + 1):
            payload = fixed_payload(f"A-s{seed}-{i}", payload_len)
            entry = prod_a.append(payload, producer_a, origin=ORIGIN_A)
            manifest["messages"].append(
                {"msg_id": entry.msg_id, "seq": entry.seq, "phase": "AB", "payload": payload}
            )
            if i % 5 == 0:
                # Simulate an independent A service restart between batches.
                prod_a = PointwiseService(root, audit=audit, faults=Faults(prob=0.0))
        wave1_tail = PointwiseService(root, audit=audit, faults=Faults(prob=0.0)).tail_seq
        assert wave1_tail == n_ab_msgs, (wave1_tail, n_ab_msgs)
        say(f"wave-1 AB production done tail={wave1_tail}")

        # ---- Run the AB bridge under chaos until wave 1 is fully caught up.
        ab = _fresh_ab_bridge(root, audit, faults, policy, "ab-active", f"g{seed}-0")
        gen = 0
        steps = 0
        drained = False
        while steps < 20000:
            steps += 1
            try:
                res = ab.step_ab()
            except Crash:
                manifest["crashes"] = len(faults.events)
                gen += 1
                ab = _fresh_ab_bridge(root, audit, faults, policy, "ab-active", f"g{seed}-{gen}")
                continue
            except FencedError as exc:
                raise CampaignAborted(f"active AB bridge fenced: {exc}", str(root)) from exc
            frontier = PointwiseService(root, audit=audit, faults=Faults(prob=0.0)).contiguous_frontier()
            if not res.get("progress") and frontier >= wave1_tail:
                drained = True
                break
        if not drained:
            raise CampaignAborted("wave-1 AB bridge did not drain in budget", str(root))
        say(f"wave-1 AB drained after {steps} steps, crashes={len(faults.events)}")

        # ---- Wave 2: a small late batch produced just before the cut.  A
        # dedicated generation crashes EXACTLY after sealing it, leaving one
        # durable-but-unpublished segment: the state the old bridge is still
        # trying to publish at switch time. ----------------------------------
        extra_n = int(rng.choice([1, max(1, policy.max_entries), max(1, policy.max_entries - 1)]))
        extra_n = min(extra_n, policy.max_entries) if policy.name == "batch" else 1
        for j in range(1, extra_n + 1):
            idx = n_ab_msgs + j
            payload = fixed_payload(f"A-s{seed}-{idx}", payload_len)
            entry = prod_a.append(payload, producer_a, origin=ORIGIN_A)
            manifest["messages"].append(
                {"msg_id": entry.msg_id, "seq": entry.seq, "phase": "AB", "payload": payload}
            )
        cut_a = PointwiseService(root, audit=audit, faults=Faults(prob=0.0)).tail_seq
        say(f"wave-2 late batch +{extra_n}; cut_a={cut_a}")

        script_faults = Faults(rng=random.Random(seed + 4242), prob=0.0,
                               force_points=("ab.after_seal",))
        script_bridge = Bridge(root, "AB",
                               Control(root).mint_token("ab-scripted", "AB", f"script-{seed}"),
                               audit=audit, faults=script_faults, policy=policy)
        script_crash_point = None
        try:
            script_bridge.step_ab()
        except Crash as c:
            script_crash_point = c.point
        if script_crash_point != "ab.after_seal":
            raise CampaignAborted(
                f"scripted seal crash expected at ab.after_seal, got {script_crash_point}",
                str(root),
            )
        # Merge the scripted crash into the campaign-wide event ledger so all
        # later accounting / explainability checks see it.
        faults.events.extend(script_faults.events)
        manifest["crashes"] = len(faults.events)

        # Exactly one unfinished AB row must exist: the scripted pending seg.
        ab_journal = BridgeJournal(root, "AB")
        ab_rows = ab_journal.replay_ab()
        pending = [r for r in ab_rows.values() if not r["done"]]
        if len(pending) != 1:
            raise CampaignAborted(
                f"expected exactly 1 pending AB row at switch, got {len(pending)}: "
                f"{[(r['seg_id'], r['state']) for r in pending]}", str(root)
            )
        pending_row = pending[0]
        zombie_members = _ab_members_from_journal(root, pending_row, audit)
        pending_seg_id = pending_row["seg_id"]
        say(f"pending segment {pending_seg_id} covering A {pending_row['a_lo']}..{pending_row['a_hi']}")

        # ---- Switch: fence epoch 1, zombie retries, drain, gate, commit ----
        old_token = Control(root).mint_token("ab-old-zombie", "AB", instance_id=f"zombie-{seed}")
        # The old generation's token must be epoch 1 (control started at 1 and
        # nothing bumped it yet).  mint reads current epoch == 1.
        assert old_token.epoch == 1, old_token
        zombie = StaleBridgePublisher(root, old_token, audit=audit, faults=faults)

        control.begin_switch(cut_a)
        say("control -> SWITCHING epoch 2")

        def zombie_attempts(n: int, phase_label: str) -> None:
            nonlocal zombie
            zgen = 0
            for _ in range(n):
                try:
                    out = zombie.retry_publish(pending_seg_id, zombie_members)
                    if out["outcome"] != "fenced":
                        raise CampaignAborted(
                            f"zombie publish unexpectedly {out['outcome']} in {phase_label}", str(root)
                        )
                    manifest["fence_rejections"] += 1
                except Crash as c:
                    manifest["crash_events"].append({"phase": phase_label, **c.__dict__})
                    manifest["crashes"] = len(faults.events)
                    zgen += 1
                    zombie = StaleBridgePublisher(root, old_token, audit=audit, faults=faults)
                # Model the zombie process itself dying and being revived with
                # the same stale credential.
                if rng.random() < 0.5:
                    zgen += 1
                    zombie = StaleBridgePublisher(root, old_token, audit=audit, faults=faults)

        zombie_attempts(rng.randint(2, 4), "pre-commit-zombie")

        # Drain generation with epoch 2, under chaos.
        drain = _fresh_ab_bridge(root, audit, faults, policy, "ab-drain", f"drain-{seed}-0")
        dgen = 0
        gate = None
        for dstep in range(6000):
            try:
                drain.step_ab()
            except Crash:
                manifest["crashes"] = len(faults.events)
                dgen += 1
                drain = _fresh_ab_bridge(root, audit, faults, policy, "ab-drain",
                                         f"drain-{seed}-{dgen}")
                continue
            except FencedError as exc:
                raise CampaignAborted(f"drain bridge fenced: {exc}", str(root)) from exc
            gate = takeover_conditions(root, cut_a)
            if gate["ok"]:
                break
            # If the drain is idle but gate fails, the loop keeps reconciling;
            # step_ab recovers unfinished rows each call.
        else:
            raise CampaignAborted("drain step budget exhausted", str(root), gate)
        if not gate or not gate["ok"]:
            raise CampaignAborted("takeover conditions failed", str(root), gate)
        manifest["gate"] = gate
        say(f"takeover gate passed after {dstep} drain steps; crashes={len(faults.events)}")

        # More stale retries while still SWITCHING (old epoch still wrong).
        zombie_attempts(rng.randint(1, 3), "gate-zombie")

        control.commit_switch()
        say("control -> BA epoch 3")
        zombie_attempts(rng.randint(2, 4), "post-commit-zombie")

        # ---- Phase BA: native B segments + reverse bridge under chaos ------
        prod_b = SegmentService(root, audit=audit, faults=Faults(prob=0.0))
        for i in range(1, n_ba_segments + 1):
            k_i = rng.randint(1, ba_max_members)
            payloads = [fixed_payload(f"B-s{seed}-{i}-{j}", payload_len) for j in range(k_i)]
            rec = prod_b.append_native_segment(payloads, producer_b, producer_id=f"pb-{seed}")
            for j, m in enumerate(rec["members"]):
                manifest["messages"].append(
                    {"msg_id": m["msg_id"], "b_seg": rec["b_seg"], "b_idx": j,
                     "phase": "BA", "payload": m["payload"]}
                )
            if i % 4 == 0:
                prod_b = SegmentService(root, audit=audit, faults=Faults(prob=0.0))
        b_tail = SegmentService(root, audit=audit, faults=Faults(prob=0.0)).tail_seg
        say(f"BA production done b_tail={b_tail}")

        ba = _fresh_ba_bridge(root, audit, faults, SegmentPolicy.batch(8), "ba-active", f"ba-{seed}-0")
        bgen = 0
        for bstep in range(8000):
            try:
                res = ba.step_ba()
            except Crash:
                manifest["crashes"] = len(faults.events)
                bgen += 1
                ba = _fresh_ba_bridge(root, audit, faults, SegmentPolicy.batch(8),
                                      "ba-active", f"ba-{seed}-{bgen}")
                continue
            except FencedError as exc:
                raise CampaignAborted(f"active BA bridge fenced: {exc}", str(root)) from exc
            if bstep % 7 == 0 and rng.random() < 0.6:
                # Interleave a stale AB zombie retry against B.
                try:
                    out = zombie.retry_publish(pending_seg_id, zombie_members)
                    if out["outcome"] == "fenced":
                        manifest["fence_rejections"] += 1
                except Crash:
                    manifest["crashes"] = len(faults.events)
                    zombie = StaleBridgePublisher(root, old_token, audit=audit, faults=faults)
            frontier = SegmentService(root, audit=audit, faults=Faults(prob=0.0)).contiguous_seg_frontier()
            if frontier >= b_tail and not res.get("progress"):
                break
        else:
            raise CampaignAborted("BA step budget exhausted", str(root))
        manifest["crashes"] = len(faults.events)
        manifest["crash_events"] = [dict(e) for e in faults.events]
        say(f"BA bridge converged; total crashes={manifest['crashes']} "
            f"fence={manifest['fence_rejections']}")

        # ---- Quiet final convergence (no injected crashes) -----------------
        quiet = Faults(rng=random.Random(seed + 999), prob=0.0)
        quiet_ba = Bridge(root, "BA", Control(root).mint_token("ba-quiet", "BA", f"qba-{seed}"),
                          audit=audit, faults=quiet, policy=SegmentPolicy.batch(8))
        for _ in range(2000):
            r = quiet_ba.step_ba()
            if not r.get("progress"):
                break
        quiet_ab = Bridge(root, "AB", Control(root).mint_token("ab-quiet", "AB", f"qab-{seed}"),
                          audit=audit, faults=quiet, policy=policy)
        for _ in range(2000):
            r = quiet_ab.step_ab()
            if not r.get("progress"):
                break

        # ---- Verify ---------------------------------------------------------
        report = verify_campaign(root, manifest)
        report["seed"] = seed
        report["manifest_summary"] = {
            "messages": len(manifest["messages"]),
            "ab_messages": sum(1 for m in manifest["messages"] if m["phase"] == "AB"),
            "ba_messages": sum(1 for m in manifest["messages"] if m["phase"] == "BA"),
            "crashes": manifest["crashes"],
            "crash_points": sorted({e["point"] for e in faults.events}),
            "fence_rejections": manifest["fence_rejections"],
            "policy": manifest["script"]["policy"],
            "root": str(root),
        }
        atomic_write_json(root / "campaign_report.json", report)
        atomic_write_json(root / "manifest.json", manifest)
        if not keep_root and report["ok"]:
            shutil.rmtree(root, ignore_errors=True)
        return report

    except CampaignAborted:
        if not keep_root:
            # Preserve failure artifacts for diagnosis.
            fail_dir = Path("/workspace/results/failed-runs") / f"seed-{seed}"
            fail_dir.parent.mkdir(parents=True, exist_ok=True)
            if fail_dir.exists():
                shutil.rmtree(fail_dir)
            try:
                shutil.move(str(root), str(fail_dir))
            except Exception:
                fail_dir = root
        raise
    except Exception as exc:
        tb = traceback.format_exc()
        atomic_write_json(
            root / "campaign_error.json",
            {"seed": seed, "error": f"{type(exc).__name__}: {exc}", "traceback": tb},
        )
        if not keep_root:
            fail_dir = Path("/workspace/results/failed-runs") / f"seed-{seed}-error"
            fail_dir.parent.mkdir(parents=True, exist_ok=True)
            if fail_dir.exists():
                shutil.rmtree(fail_dir)
            try:
                shutil.move(str(root), str(fail_dir))
            except Exception:
                pass
        raise
