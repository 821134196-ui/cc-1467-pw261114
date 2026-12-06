"""Post-campaign invariant verification.

Checks the three failure modes the task asks about, using only durable logs
plus the workload manifest:

* swallowed message  -> every produced msg_id is present at its origin and at
                        the intended destination with matching payload;
* ring send (环发)   -> origin-pinned routing leaves every AB segment with
                        only A-origin members and every BA A-entry with
                        origin B + BA provenance; no message is re-published
                        to its origin service as a new record;
* unexplained duplicate -> each msg_id/seg_id has exactly one canonical
                        record; every service-side idempotent hit is backed
                        by an earlier accepted attempt in the audit trail.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .durable import read_jsonl
from .journal import BridgeJournal
from .mapping import recompute_mapping, journal_matches_recompute
from .model import ORIGIN_A, ORIGIN_B, ROUTE_AB, ROUTE_B_NATIVE
from .services import AB_GROUP, BA_GROUP


def verify_campaign(root: Path | str, manifest: dict[str, Any]) -> dict[str, Any]:
    root = Path(root)
    pm = recompute_mapping(root)
    checks: list[dict[str, Any]] = []

    def check(name: str, ok: bool, detail: Any = None) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    a_records = read_jsonl(root / "a" / "entries.jsonl")
    b_records = read_jsonl(root / "b" / "segments.jsonl")
    audit = read_jsonl(root / "audit.jsonl")

    a_by_msg: dict[str, dict[str, Any]] = {}
    a_dup: list[str] = []
    for r in a_records:
        mid = r["msg_id"]
        if mid in a_by_msg:
            a_dup.append(mid)
        a_by_msg[mid] = r

    b_member_hits: dict[str, list[dict[str, Any]]] = {}
    for seg in b_records:
        for m in seg.get("members", []):
            b_member_hits.setdefault(m["msg_id"], []).append(
                {"b_seg": seg["b_seg"], "seg_id": seg["seg_id"], "route": seg.get("route"),
                 "payload": m.get("payload", "")}
            )

    messages = manifest.get("messages", [])
    ab_msgs = [m for m in messages if m.get("phase") == "AB"]
    ba_msgs = [m for m in messages if m.get("phase") == "BA"]

    # -- loss / delivery ----------------------------------------------------
    missing_ab: list[str] = []
    wrong_ab: list[str] = []
    for m in ab_msgs:
        mid = m["msg_id"]
        arec = a_by_msg.get(mid)
        if arec is None:
            missing_ab.append(f"{mid}: absent from A")
            continue
        if arec.get("payload") != m.get("payload"):
            wrong_ab.append(f"{mid}: A payload mismatch")
        hits = b_member_hits.get(mid, [])
        if len(hits) != 1:
            missing_ab.append(f"{mid}: B member occurrences={len(hits)}")
        elif hits[0]["route"] != ROUTE_AB:
            wrong_ab.append(f"{mid}: B copy route={hits[0]['route']}")
        elif hits[0]["payload"] != m.get("payload"):
            wrong_ab.append(f"{mid}: B payload mismatch")
    check("loss_AB_messages_delivered_to_B", not missing_ab and not wrong_ab,
          {"ab_messages": len(ab_msgs), "missing": missing_ab[:20], "wrong": wrong_ab[:20]})

    missing_ba: list[str] = []
    wrong_ba: list[str] = []
    for m in ba_msgs:
        mid = m["msg_id"]
        hits = b_member_hits.get(mid, [])
        if len(hits) != 1 or hits[0]["route"] != ROUTE_B_NATIVE:
            missing_ba.append(f"{mid}: B native occurrence bad: {hits}")
        elif hits[0]["payload"] != m.get("payload"):
            wrong_ba.append(f"{mid}: B payload mismatch")
        arec = a_by_msg.get(mid)
        if arec is None:
            missing_ba.append(f"{mid}: absent from A")
        else:
            meta = arec.get("meta", {})
            if arec.get("origin") != ORIGIN_B or meta.get("route") != "BA":
                wrong_ba.append(f"{mid}: A record origin/meta wrong: origin={arec.get('origin')} meta={meta}")
            elif int(meta.get("b_seg", -1)) != int(m["b_seg"]) or int(meta.get("b_idx", -1)) != int(m["b_idx"]):
                wrong_ba.append(f"{mid}: BA provenance mismatch {meta} vs {m}")
            elif arec.get("payload") != m.get("payload"):
                wrong_ba.append(f"{mid}: A payload mismatch")
    check("loss_BA_messages_delivered_to_A", not missing_ba and not wrong_ba,
          {"ba_messages": len(ba_msgs), "missing": missing_ba[:20], "wrong": wrong_ba[:20]})

    # -- exact universe: no extra / unknown records -------------------------
    expected_a_ids = {m["msg_id"] for m in ab_msgs} | {m["msg_id"] for m in ba_msgs}
    actual_a_ids = set(a_by_msg)
    check("universe_A_exact", actual_a_ids == expected_a_ids and not a_dup,
          {"extra": sorted(actual_a_ids - expected_a_ids)[:20],
           "missing": sorted(expected_a_ids - actual_a_ids)[:20], "dup_msg_ids": a_dup[:20]})

    expected_b_member_ids = expected_a_ids  # AB msgs copied + BA native msgs
    actual_b_ids = set(b_member_hits)
    b_dup = {mid: hits for mid, hits in b_member_hits.items() if len(hits) > 1}
    check("universe_B_exact_and_unique_members",
          actual_b_ids == expected_b_member_ids and not b_dup,
          {"extra": sorted(actual_b_ids - expected_b_member_ids)[:20],
           "missing": sorted(expected_b_member_ids - actual_b_ids)[:20],
           "duplicate_members": {k: len(v) for k, v in list(b_dup.items())[:20]}})

    # -- loop / routing invariant -------------------------------------------
    route_leaks = [i for i in pm["issues"] if "route leak" in i or "origin !=" in i]
    check("no_route_leak_no_ring", not route_leaks and not pm["issues"],
          {"map_issues": pm["issues"][:30]})

    # All AB segments are exactly the grouped AB messages; all BA-native
    # segments group BA messages; no bridge created a segment with foreign
    # origin members.
    bad_seg_routing = []
    for seg in b_records:
        origins = {m.get("origin") for m in seg.get("members", [])}
        if seg.get("route") == ROUTE_AB and origins != {ORIGIN_A}:
            bad_seg_routing.append({"seg_id": seg["seg_id"], "origins": sorted(origins)})
        if seg.get("route") == ROUTE_B_NATIVE and origins != {ORIGIN_B}:
            bad_seg_routing.append({"seg_id": seg["seg_id"], "origins": sorted(origins)})
    check("origin_pinned_segment_routing", not bad_seg_routing, bad_seg_routing[:20])

    # -- progress convergence ----------------------------------------------
    check("AB_source_ack_frontier_at_tail",
          pm["a_ab_frontier"] >= len(ab_msgs),
          {"frontier": pm["a_ab_frontier"], "ab_messages": len(ab_msgs)})
    check("BA_segment_ack_frontier_at_tail",
          pm["b_ba_frontier"] >= pm["b_tail"],
          {"frontier": pm["b_ba_frontier"], "b_tail": pm["b_tail"]})

    jm = journal_matches_recompute(root)
    check("AB_journal_equals_recompute", jm["ok"], jm)

    ba_journal = BridgeJournal(root, "BA").replay_ba()
    ba_done_segs = {int(r["b_seg"]) for r in ba_journal.values() if r["done"]}
    check("BA_journal_all_segments_done",
          ba_done_segs == set(range(1, pm["b_tail"] + 1)),
          {"done_segs": sorted(ba_done_segs), "b_tail": pm["b_tail"],
           "rows": len(ba_journal)})

    # -- duplicate explainability via audit ---------------------------------
    # An idempotent hit is explained by EITHER an earlier accepted audit record
    # for the same key (ordinary retry after a lost response) OR a crash at the
    # durable-write hook of that operation (the record was fsynced but the
    # actor died before writing the "ok" audit / returning to the bridge).
    crash_points = {e.get("point") for e in manifest.get("crash_events", []) if isinstance(e, dict)}
    crash_points |= set(manifest.get("crash_points", []))
    crash_explains_op = {
        "A.append": {"a.append_fsync"},
        "B.put_segment": {"b.segment_fsync"},
        "A.ack_entry": {"a.ack_saved"},
        "B.ack_segment": {"b.ack_saved"},
    }
    audit_by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for rec in audit:
        key = (rec.get("op", ""), rec.get("msg_id") or rec.get("seg_id") or "")
        audit_by_key.setdefault(key, []).append(rec)
    unexplained_idem: list[str] = []
    idem_count = 0
    crash_explained = 0
    for (op, key), recs in audit_by_key.items():
        for r in recs:
            if r.get("result") in ("idempotent", "ack_idempotent"):
                idem_count += 1
                prior_ok = any(
                    x is not r and x.get("result") == "ok" and x.get("audit_seq", 0) < r.get("audit_seq", 0)
                    for x in recs
                )
                crash_ok = bool(crash_points & crash_explains_op.get(op, set()))
                if not prior_ok and crash_ok:
                    crash_explained += 1
                elif not prior_ok:
                    unexplained_idem.append(f"{op}:{key}@{r.get('audit_seq')}")
    check("all_idempotent_hits_explained_by_prior_attempt_or_crash",
          not unexplained_idem,
          {"idempotent_hits": idem_count, "crash_explained": crash_explained,
           "crash_points": sorted(crash_points), "unexplained": unexplained_idem[:20]})

    fenced = [r for r in audit if r.get("result") == "fenced" or "stale" in str(r.get("result", ""))]
    # Fenced errors are raised by the gate and recorded by the service audit
    # only when the service method writes an audit record; gate exceptions in
    # authorize_* happen BEFORE the service records, so the campaign also
    # tracks fence rejections itself.  Count audit records whose result field
    # is fenced if any implementation path records them.
    fence_events = manifest.get("fence_rejections", 0)
    check("stale_generation_fenced", fence_events > 0 or manifest.get("allow_no_zombie", False),
          {"fence_rejections_reported": fence_events,
           "audit_fenced_records": len(fenced)})

    counts = {
        "a_records": len(a_records),
        "b_segments": len(b_records),
        "ab_segments": len(pm["ab_rows"]),
        "ba_forward_entries": len(pm["ba_forward"]),
        "audit_records": len(audit),
        "idempotent_hits": idem_count,
        "fence_rejections": fence_events,
        "crashes": manifest.get("crashes", 0),
    }
    ok = all(c["ok"] for c in checks)
    return {"ok": ok, "checks": checks, "counts": counts, "map_issues": pm["issues"]}
