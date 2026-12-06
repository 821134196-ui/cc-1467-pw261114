"""Recomputable progress mapping and takeover gate.

The mapping is a pure derivation from the durable logs on disk:

  A/entries.jsonl      pointwise entries  (seq dense, msg_id unique)
  A/group_acks.json    per-entry ack sets per consumer group
  B/segments.jsonl     immutable segments (dense b_seg, unique seg_id,
                       ordered members carrying original msg_id / refs)
  B/group_acks.json    per-segment ack sets per consumer group
  control.json         phase + fence epoch

No in-memory bridge state is trusted.  ``recompute_mapping`` rebuilds the
translation table between the per-entry offset space (A seq) and the
per-segment offset space (B b_seg / seg_id), verifies hashes and coverage,
and reports every anomaly.  ``takeover_conditions`` evaluates the exact
preconditions for the AB -> BA handover.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .durable import read_json, read_jsonl
from .journal import BridgeJournal
from .model import (
    ORIGIN_A,
    ORIGIN_B,
    PHASE_AB,
    PHASE_SWITCHING,
    PHASE_BA,
    ROUTE_AB,
    ROUTE_B_NATIVE,
    member_sha,
    segment_content_sha,
)
from .services import AB_GROUP, BA_GROUP


def _load_control(root: Path) -> dict[str, Any]:
    return read_json(root / "control.json", default={}) or {}


def recompute_mapping(root: Path | str) -> dict[str, Any]:
    root = Path(root)
    a_records = read_jsonl(root / "a" / "entries.jsonl")
    b_records = read_jsonl(root / "b" / "segments.jsonl")
    a_acks_state = read_json(root / "a" / "group_acks.json", default={}) or {}
    b_acks_state = read_json(root / "b" / "group_acks.json", default={}) or {}
    control = _load_control(root)

    issues: list[str] = []

    # -- A index ------------------------------------------------------------
    a_by_seq: dict[int, dict[str, Any]] = {}
    a_by_msg: dict[str, dict[str, Any]] = {}
    seen_a_msg: set[str] = set()
    for rec in a_records:
        seq = int(rec["seq"])
        if seq in a_by_seq:
            issues.append(f"A: duplicate seq {seq}")
        a_by_seq[seq] = rec
        mid = rec["msg_id"]
        if mid in seen_a_msg:
            issues.append(f"A: duplicate msg_id {mid}")
        seen_a_msg.add(mid)
        a_by_msg[mid] = rec

    a_acked = set(int(s) for s in a_acks_state.get(AB_GROUP, []))
    a_frontier = 0
    while a_frontier + 1 in a_acked:
        a_frontier += 1

    # -- B index ------------------------------------------------------------
    b_by_seg: dict[int, dict[str, Any]] = {}
    b_by_seg_id: dict[str, dict[str, Any]] = {}
    seen_seg_id: set[str] = set()
    for rec in b_records:
        bseg = int(rec["b_seg"])
        if bseg in b_by_seg:
            issues.append(f"B: duplicate b_seg {bseg}")
        b_by_seg[bseg] = rec
        sid = rec["seg_id"]
        if sid in seen_seg_id:
            issues.append(f"B: duplicate seg_id {sid}")
        seen_seg_id.add(sid)
        b_by_seg_id[sid] = rec

    b_acked = set(int(s) for s in b_acks_state.get(BA_GROUP, []))
    b_frontier = 0
    while b_frontier + 1 in b_acked:
        b_frontier += 1

    # -- AB mapping: A pointwise range <-> B segment ------------------------
    ab_rows: list[dict[str, Any]] = []
    ab_coverage: dict[int, str] = {}
    for rec in sorted(b_records, key=lambda r: int(r["b_seg"])):
        if rec.get("route") != ROUTE_AB:
            continue
        sid = rec["seg_id"]
        members_out: list[dict[str, Any]] = []
        a_seqs: list[int] = []
        for m in rec.get("members", []):
            mid = m["msg_id"]
            arec = a_by_msg.get(mid)
            a_seq_ref = m.get("a_seq")
            payload = m.get("payload", "")
            sha_ok = bool(arec) and member_sha(mid, arec.get("payload", "")) == m.get("sha")
            if arec is None:
                issues.append(f"AB row {sid}: member {mid} missing from A log")
            else:
                if int(arec["seq"]) != int(a_seq_ref or -1):
                    issues.append(
                        f"AB row {sid}: member {mid} ref a_seq={a_seq_ref} "
                        f"but A has seq={arec['seq']}"
                    )
                if arec.get("payload") != payload:
                    issues.append(f"AB row {sid}: member {mid} payload differs from A log")
                if not sha_ok:
                    issues.append(f"AB row {sid}: member {mid} sha mismatch")
            if m.get("origin") != ORIGIN_A:
                issues.append(f"AB row {sid}: member {mid} has origin {m.get('origin')} != A (route leak)")
            if a_seq_ref is not None:
                a_seqs.append(int(a_seq_ref))
            members_out.append(
                {
                    "msg_id": mid,
                    "origin": m.get("origin"),
                    "a_seq": a_seq_ref,
                    "sha": m.get("sha"),
                    "present_in_a": arec is not None,
                    "sha_match": sha_ok,
                }
            )
        if a_seqs:
            lo, hi = min(a_seqs), max(a_seqs)
            if a_seqs != list(range(lo, hi + 1)):
                issues.append(f"AB row {sid}: A seqs {a_seqs} not contiguous")
            for s in a_seqs:
                if s in ab_coverage:
                    issues.append(f"AB coverage overlap: A seq {s} in {ab_coverage[s]} and {sid}")
                ab_coverage[s] = sid
        else:
            lo = hi = None
        if segment_content_sha(sid, rec.get("members", [])) != rec.get("content_sha"):
            issues.append(f"AB row {sid}: segment content_sha mismatch")
        ab_rows.append(
            {
                "dir": "AB",
                "seg_id": sid,
                "b_seg": int(rec["b_seg"]),
                "publish_epoch": rec.get("publish_epoch"),
                "a_lo": lo,
                "a_hi": hi,
                "members": members_out,
                "content_sha": rec.get("content_sha"),
            }
        )

    # -- BA mapping: B segment -> A pointwise entries ------------------------
    ba_rows: list[dict[str, Any]] = []
    for rec in sorted(b_records, key=lambda r: int(r["b_seg"])):
        bseg = int(rec["b_seg"])
        sid = rec["seg_id"]
        is_ab_derived = rec.get("route") == ROUTE_AB
        members_out = []
        for m in rec.get("members", []):
            mid = m["msg_id"]
            arec = a_by_msg.get(mid)
            members_out.append(
                {
                    "msg_id": mid,
                    "origin": m.get("origin"),
                    "b_seg": m.get("b_seg", bseg if not is_ab_derived else None),
                    "b_idx": m.get("b_idx"),
                    "a_seq": int(arec["seq"]) if arec else None,
                    "in_a": arec is not None,
                }
            )
        ba_rows.append(
            {
                "dir": "BA",
                "b_seg": bseg,
                "seg_id": sid,
                "route": rec.get("route"),
                "kind": "ab-derived" if is_ab_derived else "b-native",
                "acknowledged_by_ba_group": bseg in b_acked,
                "members": members_out,
            }
        )

    # Forwarded B-origin entries in A must carry BA provenance and match B.
    ba_forward: list[dict[str, Any]] = []
    for arec in a_records:
        meta = arec.get("meta", {}) or {}
        if meta.get("route") != "BA":
            continue
        ba_forward.append(
            {
                "a_seq": int(arec["seq"]),
                "msg_id": arec["msg_id"],
                "origin": arec.get("origin"),
                "meta": meta,
            }
        )
        if arec.get("origin") != ORIGIN_B:
            issues.append(f"BA entry a_seq={arec['seq']} msg={arec['msg_id']} has origin != B")
        bseg = meta.get("b_seg")
        bidx = meta.get("b_idx")
        brec = b_by_seg.get(int(bseg)) if bseg is not None else None
        if brec is None:
            issues.append(f"BA entry {arec['msg_id']}: source B segment b_seg={bseg} missing")
        else:
            bm = next((x for x in brec["members"] if x["msg_id"] == arec["msg_id"]), None)
            if bm is None:
                issues.append(f"BA entry {arec['msg_id']}: not a member of B seg {brec['seg_id']}")
            elif bm.get("payload") != arec.get("payload"):
                issues.append(f"BA entry {arec['msg_id']}: payload differs from B segment")
            if bidx is not None and int(bm.get("b_idx", -1)) != int(bidx):
                issues.append(f"BA entry {arec['msg_id']}: b_idx mismatch meta={bidx} b={bm.get('b_idx')}")

    # Route invariant: native B segments must contain only B-origin members;
    # AB segments only A-origin (checked above).
    for rec in b_records:
        if rec.get("route") == ROUTE_B_NATIVE:
            for m in rec.get("members", []):
                if m.get("origin") != ORIGIN_B:
                    issues.append(
                        f"B-native seg {rec['seg_id']} member {m['msg_id']} origin {m.get('origin')}"
                    )

    return {
        "root": str(root),
        "control": control,
        "a_tail": len(a_records),
        "b_tail": len(b_records),
        "a_ab_frontier": a_frontier,
        "b_ba_frontier": b_frontier,
        "a_acked_ab": sorted(a_acked),
        "b_acked_ba": sorted(b_acked),
        "ab_rows": ab_rows,
        "ba_rows": ba_rows,
        "ab_coverage": {str(k): v for k, v in sorted(ab_coverage.items())},
        "ba_forward": ba_forward,
        "issues": issues,
    }


# ---------------------------------------------------------------------------
# Journal cross-check
# ---------------------------------------------------------------------------

def journal_matches_recompute(root: Path | str) -> dict[str, Any]:
    """Compare the bridge AB journal's terminal map against recomputed rows."""
    root = Path(root)
    pm = recompute_mapping(root)
    journal = BridgeJournal(root, "AB")
    rows = journal.replay_ab()
    mismatches: list[str] = []
    checked = 0
    recompute_by_seg = {r["seg_id"]: r for r in pm["ab_rows"]}
    for mid, row in rows.items():
        if not row["done"]:
            continue
        rr = recompute_by_seg.get(row["seg_id"])
        checked += 1
        if rr is None:
            mismatches.append(f"journal row {mid} seg {row['seg_id']} absent from recompute")
            continue
        if rr["b_seg"] != row["b_seg"]:
            mismatches.append(
                f"seg {row['seg_id']}: journal b_seg={row['b_seg']} recompute={rr['b_seg']}"
            )
        if rr["a_lo"] != row["a_lo"] or rr["a_hi"] != row["a_hi"]:
            mismatches.append(f"seg {row['seg_id']}: range mismatch journal {row['a_lo']}-{row['a_hi']}")
        jm = [m["msg_id"] for m in row["members"]]
        rm = [m["msg_id"] for m in rr["members"]]
        if jm != rm:
            mismatches.append(f"seg {row['seg_id']}: member list mismatch {jm} vs {rm}")
    # Every recomputed AB row should have a done journal row.
    journal_seg_ids = {r["seg_id"] for r in rows.values() if r["done"]}
    for sid in recompute_by_seg:
        if sid not in journal_seg_ids:
            mismatches.append(f"recomputed seg {sid} has no done journal row")
    return {"ok": not mismatches, "checked_rows": checked, "mismatches": mismatches}


# ---------------------------------------------------------------------------
# Takeover gate
# ---------------------------------------------------------------------------

def takeover_conditions(root: Path | str, cut_a: int) -> dict[str, Any]:
    """Evaluate the formal AB -> BA takeover conditions.

    Returns ``{ok, cut_a, checks:[{name, ok, detail}]}``.  ``ok`` is true iff
    every condition holds; the caller may then atomically commit the flip.
    """
    root = Path(root)
    pm = recompute_mapping(root)
    control = pm["control"]
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: Any) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    # T1: control plane is in SWITCHING and the barrier is recorded.
    add(
        "T1_phase_switching_barrier",
        control.get("phase") == PHASE_SWITCHING and int(control.get("cut_a") or -1) == int(cut_a),
        {"phase": control.get("phase"), "control_cut_a": control.get("cut_a"), "requested_cut_a": cut_a},
    )

    # T2: the A log ends exactly at the barrier (native A writes are frozen
    #     by the gate once phase leaves AB).
    add(
        "T2_a_tail_at_cut",
        pm["a_tail"] == int(cut_a),
        {"a_tail": pm["a_tail"], "cut_a": cut_a},
    )

    # T3: recomputed AB segments cover A[1..cut_a] exactly once, contiguously.
    covered = {int(k) for k in pm["ab_coverage"].keys()}
    expected = set(range(1, int(cut_a) + 1))
    missing = sorted(expected - covered)
    extra = sorted(covered - expected)
    overlap_or_issue = [i for i in pm["issues"] if "coverage overlap" in i]
    add(
        "T3_coverage_exact",
        not missing and not extra and not overlap_or_issue and not any(
            "not contiguous" in i for i in pm["issues"]
        ),
        {"missing": missing[:10], "extra": extra[:10],
         "rows": len(pm["ab_rows"]), "overlap_issues": overlap_or_issue},
    )

    # T4: every covering segment exists in B with verified hash/payload.
    hash_issues = [
        i for i in pm["issues"]
        if ("sha mismatch" in i or "content_sha mismatch" in i or "payload differs" in i
            or "missing from A log" in i or "ref a_seq" in i)
    ]
    add(
        "T4_target_segments_confirmed",
        not hash_issues and len(pm["ab_rows"]) >= 1 if cut_a > 0 else not hash_issues,
        {"ab_segments": len(pm["ab_rows"]), "hash_issues": hash_issues[:10]},
    )

    # T5: source-side per-entry acks have converged to the barrier.
    add(
        "T5_source_pointwise_ack_frontier",
        pm["a_ab_frontier"] >= int(cut_a),
        {"a_ab_frontier": pm["a_ab_frontier"], "cut_a": cut_a},
    )

    # T6: bridge journal map equals the independently recomputed map.
    jm = journal_matches_recompute(root)
    add("T6_journal_recompute_agree", jm["ok"], jm)

    ok = all(c["ok"] for c in checks)
    return {"ok": ok, "cut_a": int(cut_a), "checks": checks, "map_issues": pm["issues"]}
