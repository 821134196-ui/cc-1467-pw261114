#!/usr/bin/env python3
"""Real multi-process crash test for the bridge CLI.

The driver produces messages with the library, then runs many bridge
generations as REAL separate `python -m bridge_lab.cli bridge` processes and
kills them two ways:

  * self-SIGKILL: the CLI kills itself (SIGKILL) after a small random number
    of forwarded segments -- deterministic real process death at a durable
    segment boundary;
  * external SIGKILL: the driver kills a paced process at a random wall time,
    which can land inside a crash window.

It drives the AB->BA switch with a stale epoch-1 zombie publisher and polls
the durable takeover gate via the CLI, then runs `cli verify` on the manifest.

The in-process campaign (tests/run_chaos.py) covers every mid-operation crash
hook; this file proves the same recovery works across actual OS process
deaths and the real CLI entry point.
"""
from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from bridge_lab.durable import AuditLog  # noqa: E402
from bridge_lab.gate import Control, ProducerCred, BridgeToken  # noqa: E402
from bridge_lab.services import PointwiseService, SegmentService  # noqa: E402
from bridge_lab.bridge import StaleBridgePublisher  # noqa: E402
from bridge_lab.model import ORIGIN_A, member_sha  # noqa: E402
from bridge_lab.chaos import fixed_payload  # noqa: E402
from bridge_lab.verify import verify_campaign  # noqa: E402

PY = sys.executable
ENV = {**os.environ, "PYTHONPATH": str(ROOT)}


def cli(*args: str, timeout: int = 120) -> subprocess.CompletedProcess:
    return subprocess.run(
        [PY, "-m", "bridge_lab.cli", *args], cwd=str(ROOT), env=ENV,
        capture_output=True, text=True, timeout=timeout,
    )


def run_generation(root: Path, role: str, policy: str, k: int, *,
                   self_kill_after: int = 0, ext_kill_delay: float = 0.0,
                   step_delay_ms: int = 0) -> dict:
    """Run one bridge process generation. Returns how it ended."""
    argv = [PY, "-m", "bridge_lab.cli", "bridge", "--dir", str(root),
            "--role", role, "--policy", policy, "--k", str(k),
            "--bridge-id", f"sub-{role}-{uuid.uuid4().hex[:8]}"]
    if step_delay_ms:
        argv += ["--step-delay-ms", str(step_delay_ms)]
    if self_kill_after:
        argv += ["--self-sigkill-after-steps", str(self_kill_after)]
    p = subprocess.Popen(argv, cwd=str(ROOT), env=ENV,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if ext_kill_delay > 0:
        try:
            out, err = p.communicate(timeout=ext_kill_delay)
            return {"end": "exited", "rc": p.returncode, "out": out or "", "err": err or ""}
        except subprocess.TimeoutExpired:
            p.kill()  # external SIGKILL
            out, err = p.communicate()
            return {"end": "external_kill", "rc": p.returncode, "out": out or "", "err": err or ""}
    out, err = p.communicate(timeout=120)
    # Self-SIGKILL yields returncode -9.
    end = "self_kill" if p.returncode == -9 else "exited"
    return {"end": end, "rc": p.returncode, "out": out or "", "err": err or ""}


def parse_json_stdout(proc: subprocess.CompletedProcess) -> dict:
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError:
        start = proc.stdout.find("{")
        return json.loads(proc.stdout[start:])


def main() -> int:
    rng = random.Random(20261206)
    root = Path(tempfile.mkdtemp(prefix="bl-subproc-", dir="/tmp"))
    print(f"[subproc] workspace: {root}")
    sigkills = 0
    try:
        cli("init", "--dir", str(root))
        audit = AuditLog(root)
        manifest: dict = {"seed": "subprocess", "root": str(root), "messages": [],
                          "fence_rejections": 0, "crashes": 0, "crash_events": [],
                          # Real SIGKILL can land at any durable hook, so all
                          # post-fsync hooks explain idempotent retries.
                          "crash_points": ["a.append_fsync", "a.ack_saved",
                                           "b.segment_fsync", "b.ack_saved"]}

        # ---- Produce A-native messages --------------------------------------
        a = PointwiseService(root, audit=audit)
        pa = ProducerCred(target="A", producer_id="sub-pa")
        n_ab = 48
        for i in range(1, n_ab + 1):
            payload = fixed_payload(f"SUB-A-{i}", 128)
            e = a.append(payload, pa, origin=ORIGIN_A)
            manifest["messages"].append({"msg_id": e.msg_id, "seq": e.seq,
                                         "phase": "AB", "payload": payload})
        cut_a = a.tail_seq

        # ---- AB generations: 8 deterministic self-SIGKILL generations,
        # each advancing exactly one 4-entry segment, plus 2 external kills.
        n_ab_segments = (n_ab + 3) // 4
        for gen in range(8):
            res = run_generation(root, "AB", "batch", 4, self_kill_after=1)
            if res["end"] == "self_kill":
                sigkills += 1
            elif res["rc"] != 0:
                print(f"[subproc] AB self-kill gen {gen} rc={res['rc']}: {res['err'][-600:]}")
        for gen in range(2):
            res = run_generation(root, "AB", "batch", 4,
                                 ext_kill_delay=rng.uniform(0.3, 0.9), step_delay_ms=60)
            if res["end"] in ("self_kill", "external_kill"):
                sigkills += 1
            elif res["rc"] != 0:
                print(f"[subproc] AB ext-kill gen {gen} rc={res['rc']}: {res['err'][-600:]}")
        print(f"[subproc] AB kill phase: sigkills={sigkills}/{8 + 2}; "
              f"A frontier={PointwiseService(root, audit=audit).contiguous_frontier()} "
              f"(of cut_a={cut_a}, {n_ab_segments} segments)")

        # ---- Switch with stale epoch-1 zombie ------------------------------
        old_token = BridgeToken(bridge_id="sub-old-zombie", role="AB", epoch=1,
                                instance_id="zombie-sub", pid=os.getpid())
        zombie = StaleBridgePublisher(root, old_token, audit=audit)
        a_reader = PointwiseService(root, audit=audit)
        zombie_members = []
        for seq in range(1, 5):
            e = a_reader.get(seq)
            zombie_members.append({"msg_id": e.msg_id, "origin": e.origin, "payload": e.payload,
                                  "a_seq": e.seq, "sha": member_sha(e.msg_id, e.payload)})
        cli("switch-begin", "--dir", str(root), "--cut-a", str(cut_a))
        for _ in range(3):
            out = zombie.retry_publish("AB-000001-000004", zombie_members)
            assert out["outcome"] == "fenced", out
            manifest["fence_rejections"] += 1

        # ---- Drain generations (epoch 2), one segment each then SIGKILL;
        # poll the durable gate after every generation ----------------------
        gate_ok = False
        for gen in range(14):
            res = run_generation(root, "AB", "batch", 4, self_kill_after=1)
            if res["end"] == "self_kill":
                sigkills += 1
            elif res["rc"] != 0:
                print(f"[subproc] drain gen {gen} rc={res['rc']}: {res['err'][-600:]}")
            g = cli("gate", "--dir", str(root), "--cut-a", str(cut_a))
            if g.returncode == 0 and parse_json_stdout(g).get("ok"):
                gate_ok = True
                print(f"[subproc] takeover gate open after drain gen {gen}; sigkills={sigkills}")
                break
        if not gate_ok:
            r = cli("bridge", "--dir", str(root), "--role", "AB", "--policy", "batch", "--k", "4")
            g = cli("gate", "--dir", str(root), "--cut-a", str(cut_a))
            if g.returncode != 0:
                print("[subproc] final gate failed:\n", g.stdout[-2000:], g.stderr[-1000:])
                return 1

        out = zombie.retry_publish("AB-000001-000004", zombie_members)
        assert out["outcome"] == "fenced"
        manifest["fence_rejections"] += 1

        cli("switch-commit", "--dir", str(root))
        for _ in range(2):
            out = zombie.retry_publish("AB-000001-000004", zombie_members)
            assert out["outcome"] == "fenced", out
            manifest["fence_rejections"] += 1

        # ---- B-native production + BA generations under SIGKILL ------------
        b = SegmentService(root, audit=audit)
        pb = ProducerCred(target="B", producer_id="sub-pb")
        n_bseg = 12
        for i in range(1, n_bseg + 1):
            k_i = rng.randint(1, 4)
            payloads = [fixed_payload(f"SUB-B-{i}-{j}", 96) for j in range(k_i)]
            rec = b.append_native_segment(payloads, pb, producer_id="sub-pb")
            for j, m in enumerate(rec["members"]):
                manifest["messages"].append({"msg_id": m["msg_id"], "b_seg": rec["b_seg"],
                                             "b_idx": j, "phase": "BA", "payload": m["payload"]})
        n_b_total = n_ab_segments + n_bseg  # BA must walk AB-derived + native segments
        for gen in range(n_b_total):
            res = run_generation(root, "BA", "batch", "8", self_kill_after=1)
            if res["end"] == "self_kill":
                sigkills += 1
            elif res["rc"] != 0:
                print(f"[subproc] BA self-kill gen {gen} rc={res['rc']}: {res['err'][-600:]}")
        for gen in range(2):
            res = run_generation(root, "BA", "batch", "8",
                                 ext_kill_delay=rng.uniform(0.3, 0.9), step_delay_ms=60)
            if res["end"] in ("self_kill", "external_kill"):
                sigkills += 1
        r = cli("bridge", "--dir", str(root), "--role", "BA", "--policy", "batch", "--k", "8")
        if r.returncode != 0:
            print("[subproc] clean BA bridge failed:", r.stderr[-2000:]); return 1

        if sigkills < 20:
            print(f"[subproc] FAIL: only {sigkills} real SIGKILLs (want >= 20)")
            return 1
        manifest["crashes"] = sigkills
        mpath = root / "manifest.json"
        mpath.write_text(json.dumps(manifest, indent=2))

        report = verify_campaign(root, manifest)
        print("[subproc] in-process verify ok:", report["ok"], json.dumps(report["counts"]))
        for c in report["checks"]:
            if not c["ok"]:
                print("  FAIL", c["name"], json.dumps(c["detail"], default=str)[:1200])
        v = cli("verify", "--dir", str(root), "--manifest", str(mpath))
        print("[subproc] `cli verify` rc =", v.returncode)
        if v.returncode != 0:
            print(v.stdout[-3000:]); print(v.stderr[-2000:])
            return 1
        if not report["ok"]:
            return 1
        print(f"[subproc] PASS: {sigkills} real SIGKILLs across bridge generations; "
              f"fence rejections={manifest['fence_rejections']}; artifacts at {root}")
        return 0
    except Exception:
        import traceback
        traceback.print_exc()
        print(f"[subproc] failure artifacts under {root}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
