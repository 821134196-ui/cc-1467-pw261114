#!/usr/bin/env python3
"""Chaos test runner: hook-by-hook crash matrix + randomized campaign seeds.

Usage:
    python3 tests/run_chaos.py [N_SEEDS] [--matrix-only] [--seeds-only]

Writes results/chaos_report.json and exits non-zero if any scenario fails.
All storage is real fsynced files under /tmp; failed campaign roots are
preserved under results/failed-runs/.
"""
from __future__ import annotations

import json
import sys
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from bridge_lab.chaos import run_campaign  # noqa: E402

# Every durable window where a crash can leave a retryable ambiguity.
HOOK_POINTS = [
    "a.append_fsync",        # A entry fsynced, response/audit lost
    "a.ack_saved",           # A per-entry ack state fsynced, bridge not notified
    "b.segment_fsync",       # B segment fsynced, segment ack response lost
    "b.ack_saved",           # B segment group-ack fsynced
    "ab.after_seal",         # AB map row durable, segment not yet published
    "ab.b_after_put",        # B accepted segment, bridge crashed before journal
    "ab.journal_published",   # published event durable, A acks not started
    "ab.a_ack",              # mid batch of per-entry A acks
    "ab.done",               # row completed (crash after done event)
    "ba.after_start",        # BA map row durable, entries not published
    "ba.a_append",           # one B-origin entry published to A
    "ba.journal_published",  # all A entries durable, B segment ack pending
    "ba.b_after_ack",        # B segment ack durable, done event pending
    "ba.done",               # BA row completed
]


def _run_one(seed: int, *, prob: float | None = None, force_points=(),
             n_ab: int | None = None, n_ba_seg: int | None = None) -> dict:
    t0 = time.time()
    try:
        rep = run_campaign(
            seed, prob=prob, force_points=tuple(force_points),
            n_ab=n_ab, n_ba_seg=n_ba_seg, keep_root=False,
        )
        return {
            "seed": seed, "ok": bool(rep.get("ok")), "elapsed_s": round(time.time() - t0, 2),
            "counts": rep.get("counts"),
            "crash_points": rep.get("manifest_summary", {}).get("crash_points"),
            "failed_checks": [
                {"name": c["name"], "detail": c.get("detail")}
                for c in rep.get("checks", []) if not c["ok"]
            ],
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "seed": seed, "ok": False, "elapsed_s": round(time.time() - t0, 2),
            "exception": f"{type(exc).__name__}: {exc}",
            "traceback": traceback.format_exc()[-4000:],
        }


def main(argv: list[str]) -> int:
    n_seeds = 60
    matrix_only = False
    seeds_only = False
    for a in argv[1:]:
        if a == "--matrix-only":
            matrix_only = True
        elif a == "--seeds-only":
            seeds_only = True
        elif a.isdigit():
            n_seeds = int(a)

    results: dict = {"matrix": [], "seeds": [], "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S")}
    failures: list[dict] = []

    if not seeds_only:
        print(f"=== crash-point matrix: {len(HOOK_POINTS)} forced windows (prob=0) ===")
        for i, point in enumerate(HOOK_POINTS):
            r = _run_one(1000 + i, prob=0.0, force_points=(point,), n_ab=16, n_ba_seg=8)
            r["forced_point"] = point
            results["matrix"].append(r)
            status = "PASS" if r["ok"] else "FAIL"
            print(f"  [{status}] {point:24s} crashes={r.get('counts', {}).get('crashes')} "
                  f"fence={r.get('counts', {}).get('fence_rejections')} {r['elapsed_s']}s"
                  + (f"  -> {r.get('failed_checks') or r.get('exception')}" if not r["ok"] else ""))
            if not r["ok"]:
                failures.append({"suite": "matrix", **r})

    if not matrix_only:
        print(f"=== randomized seeded campaigns: {n_seeds} seeds ===")
        total_crashes = 0
        min_crashes = 10**9
        for seed in range(n_seeds):
            r = _run_one(seed)
            results["seeds"].append(r)
            c = (r.get("counts") or {}).get("crashes", 0)
            total_crashes += c
            min_crashes = min(min_crashes, c)
            if not r["ok"]:
                failures.append({"suite": "seeds", **r})
                print(f"  [FAIL] seed {seed} crashes={c} "
                      f"{r.get('failed_checks') or r.get('exception')}")
            elif seed % 10 == 0 or seed < 5:
                print(f"  [PASS] seed {seed:3d} crashes={c:2d} fence="
                      f"{(r.get('counts') or {}).get('fence_rejections'):2d} "
                      f"msgs={(r.get('counts') or {}).get('a_records')} {r['elapsed_s']}s")
        results["seed_totals"] = {"n_seeds": n_seeds, "total_crashes": total_crashes,
                                  "min_crashes_per_seed": min_crashes}
        print(f"  total injected crashes across seeds: {total_crashes}; min per seed: {min_crashes}")

    out = ROOT / "results" / "chaos_report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, indent=2, ensure_ascii=False, default=str))
    print(f"\nwrote {out}")
    print(f"scenarios: matrix={len(results['matrix'])} seeds={len(results['seeds'])}; "
          f"failures={len(failures)}")
    if failures:
        (ROOT / "results" / "chaos_failures.json").write_text(
            json.dumps(failures, indent=2, ensure_ascii=False, default=str))
        print("FAILED SCENARIOS PRESERVED under /workspace/results/failed-runs/")
        return 1
    print("ALL CHAOS SCENARIOS PASS: no ring loops, no loss, no unexplained duplicates")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
