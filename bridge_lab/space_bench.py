"""Space measurement: low-latency (one entry per segment) vs segment batching.

Runs the REAL storage stack (fsynced JSONL + atomic state) for a controlled
workload and measures, per policy/K:

  * durable footprint by component (A log, A ack state, B segment log,
    bridge journal/map, audit, control);
  * per-message bytes (metadata amplification of tiny segments);
  * the crash-recovery working set: the largest unit that must be re-published
    after a crash (one segment = K entries in our sequential bridge) and the
    journal/mapping bytes that index it;
  * a backlog-recovery formula for R unconfirmed segments.

Run:  python -m bridge_lab.space_bench
Writes results/space_report.json and prints a markdown table.
"""
from __future__ import annotations

import json
import shutil
import tempfile
from pathlib import Path
from typing import Any

from .bridge import Bridge, SegmentPolicy
from .durable import AuditLog, Faults, read_jsonl
from .gate import Control, ProducerCred
from .model import ORIGIN_A
from .services import PointwiseService


def _dir_bytes(root: Path) -> dict[str, int]:
    buckets = {
        "a_entries_log": 0,
        "a_acks_state": 0,
        "b_segments_log": 0,
        "b_acks_state": 0,
        "bridge_journal": 0,
        "bridge_lease": 0,
        "control": 0,
        "audit": 0,
        "locks_and_other": 0,
    }
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        size = p.stat().st_size
        rel = p.relative_to(root).as_posix()
        if rel == "a/entries.jsonl":
            buckets["a_entries_log"] += size
        elif rel == "a/group_acks.json":
            buckets["a_acks_state"] += size
        elif rel == "b/segments.jsonl":
            buckets["b_segments_log"] += size
        elif rel == "b/group_acks.json":
            buckets["b_acks_state"] += size
        elif rel.startswith("bridge_ab/journal.jsonl") or rel.startswith("bridge_ba/journal.jsonl"):
            buckets["bridge_journal"] += size
        elif rel.startswith("bridge_") and rel.endswith("lease.json"):
            buckets["bridge_lease"] += size
        elif rel == "control.json":
            buckets["control"] += size
        elif rel == "audit.jsonl":
            buckets["audit"] += size
        else:
            buckets["locks_and_other"] += size
    buckets["total"] = sum(buckets.values())
    return buckets


def _line_stats(path: Path) -> dict[str, int]:
    lines = read_jsonl(path) if path.exists() else []
    sizes = [len(l) and len(json.dumps(l, separators=(",", ":"), ensure_ascii=False).encode())
             for l in lines]
    raw_sizes = [len(line.encode()) for line in path.read_text().splitlines() if line.strip()] if path.exists() else []
    return {
        "records": len(lines),
        "raw_bytes": sum(raw_sizes),
        "max_line_bytes": max(raw_sizes, default=0),
        "avg_line_bytes": int(sum(raw_sizes) / len(raw_sizes)) if raw_sizes else 0,
    }


def measure_config(k: int, n_messages: int, payload_len: int, keep: bool = False) -> dict[str, Any]:
    root = Path(tempfile.mkdtemp(prefix=f"bl-space-k{k}-n{n_messages}-"))
    try:
        audit = AuditLog(root)
        control = Control(root)
        control.init()
        quiet = Faults(prob=0.0)

        producer = ProducerCred(target="A", producer_id="space-producer")
        a = PointwiseService(root, audit=audit, faults=quiet)
        payloads = []
        for i in range(1, n_messages + 1):
            tag = f"space-{k}-{i}"
            base = f"PAYLOAD[{tag}] "
            payload = (base + "x" * payload_len)[: max(payload_len, len(base))]
            payload = payload[:payload_len] if len(payload) >= payload_len else payload + "x" * (payload_len - len(payload))
            payloads.append(payload)
            a.append(payload, producer, origin=ORIGIN_A)

        policy = SegmentPolicy.latency() if k == 1 else SegmentPolicy.batch(k)
        token = control.mint_token("space-ab", "AB", instance_id="space")
        bridge = Bridge(root, "AB", token, audit=audit, faults=quiet, policy=policy)
        steps = 0
        while steps < n_messages * 4 + 100:
            res = bridge.step_ab()
            steps += 1
            if not res.get("progress"):
                break

        buckets = _dir_bytes(root)
        seg_stats = _line_stats(root / "b" / "segments.jsonl")
        journal_stats = _line_stats(root / "bridge_ab" / "journal.jsonl")
        a_log_stats = _line_stats(root / "a" / "entries.jsonl")

        seg_records = read_jsonl(root / "b" / "segments.jsonl")
        seg_line_bytes = []
        member_payload_total = 0
        max_seg_payload_bytes = 0
        for rec in seg_records:
            member_payload_total += sum(len(m.get("payload", "").encode()) for m in rec["members"])
            max_seg_payload_bytes = max(
                max_seg_payload_bytes,
                sum(len(m.get("payload", "").encode()) for m in rec["members"]),
            )
        raw_seg_lines = [len(x.encode()) for x in (root / "b" / "segments.jsonl").read_text().splitlines() if x.strip()]

        n_segments = len(seg_records)
        seal_events = [e for e in read_jsonl(root / "bridge_ab" / "journal.jsonl") if e.get("ev") == "seg_sealed"]
        seal_line_sizes = [
            len(json.dumps(e, separators=(",", ":"), ensure_ascii=False).encode()) for e in seal_events
        ]
        report = {
            "policy": "latency" if k == 1 else "batch",
            "k_max_entries": k,
            "n_messages": n_messages,
            "payload_bytes_each": payload_len,
            "n_segments": n_segments,
            "actual_max_segment_members": max((len(s["members"]) for s in seg_records), default=0),
            "footprint_bytes": buckets,
            "bytes_per_message_total": round(buckets["total"] / n_messages, 2),
            "bytes_per_message_excl_audit": round(
                (buckets["total"] - buckets["audit"]) / n_messages, 2
            ),
            "a_log_avg_record_bytes": a_log_stats["avg_line_bytes"],
            "b_segment_avg_record_bytes": seg_stats["avg_line_bytes"],
            "b_segment_max_record_bytes": seg_stats["max_line_bytes"],
            "journal_avg_event_bytes": journal_stats["avg_line_bytes"],
            "journal_seal_event_avg_bytes": int(sum(seal_line_sizes) / len(seal_line_sizes)) if seal_line_sizes else 0,
            "journal_seal_event_max_bytes": max(seal_line_sizes, default=0),
            "payload_duplicated_bytes_in_B": member_payload_total,
            "recovery_unit": {
                "max_segment_payload_bytes": max_seg_payload_bytes,
                "max_segment_record_line_bytes": max(raw_seg_lines, default=0),
                "seal_row_max_bytes": max(seal_line_sizes, default=0),
                "note": (
                    "The sequential bridge has at most ONE sealed-but-unconfirmed segment "
                    "at a crash; recovery re-publishes that whole segment idempotently."
                ),
            },
            "recovery_backlog_formula": {
                "R_unconfirmed_segments": "R",
                "bytes_to_replay": "R * (K*P + seg_record_frame + seal_row_bytes)",
                "peak_accumulation_buffer_bytes": f"K*P = {k * payload_len}",
            },
            "steps": steps,
            "root": str(root) if keep else None,
        }
        if not keep:
            shutil.rmtree(root, ignore_errors=True)
        return report
    except Exception:
        if not keep:
            shutil.rmtree(root, ignore_errors=True)
        raise


def run_sweep() -> dict[str, Any]:
    results: dict[str, Any] = {"configs": []}
    for k in [1, 2, 8, 32, 128]:
        results["configs"].append(measure_config(k=k, n_messages=800, payload_len=128))
    # Payload-size sensitivity at a representative batch K=16.
    for p in [64, 1024]:
        results["configs"].append(measure_config(k=16, n_messages=400, payload_len=p))
    out = Path("/workspace/results")
    out.mkdir(parents=True, exist_ok=True)
    (out / "space_report.json").write_text(json.dumps(results, indent=2, ensure_ascii=False))
    return results


def markdown_table(results: dict[str, Any]) -> str:
    rows = results["configs"]
    lines = [
        "| policy | K | N | P (B) | segments | total KB | B/msg (incl audit) | B/msg (excl audit) | B seg avg rec | seal-row avg | recovery unit KB |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        f = r["footprint_bytes"]
        lines.append(
            f"| {r['policy']} | {r['k_max_entries']} | {r['n_messages']} | "
            f"{r['payload_bytes_each']} | {r['n_segments']} | {f['total']/1024:.1f} | "
            f"{r['bytes_per_message_total']:.1f} | {r['bytes_per_message_excl_audit']:.1f} | "
            f"{r['b_segment_avg_record_bytes']} | {r['journal_seal_event_avg_bytes']} | "
            f"{r['recovery_unit']['max_segment_record_line_bytes']/1024:.2f} |"
        )
    return "\n".join(lines)


if __name__ == "__main__":
    res = run_sweep()
    print(markdown_table(res))
    print("\nwrote /workspace/results/space_report.json")
