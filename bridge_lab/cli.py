"""Command line entry point for the bridge lab.

Examples
--------
  python -m bridge_lab.cli init --dir /tmp/lab
  python -m bridge_lab.cli bridge --dir /tmp/lab --role AB --policy batch --k 8
  python -m bridge_lab.cli switch-begin --dir /tmp/lab --cut-a 40
  python -m bridge_lab.cli gate --dir /tmp/lab --cut-a 40
  python -m bridge_lab.cli switch-commit --dir /tmp/lab
  python -m bridge_lab.cli bridge --dir /tmp/lab --role BA
  python -m bridge_lab.cli verify --dir /tmp/lab --manifest manifest.json
  python -m bridge_lab.cli campaign --seed 7 --verbose
  python -m bridge_lab.cli space
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from pathlib import Path
from typing import Any

from .bridge import Bridge, SegmentPolicy
from .chaos import run_campaign
from .durable import AuditLog, Faults, FencedError
from .gate import Control
from .mapping import takeover_conditions
from .verify import verify_campaign
from .space_bench import run_sweep, markdown_table


def _print(obj: Any) -> None:
    print(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def cmd_init(args: argparse.Namespace) -> int:
    c = Control(args.dir)
    state = c.init()
    AuditLog(args.dir)
    _print({"initialized": str(Path(args.dir).resolve()), "control": state})
    return 0


def cmd_bridge(args: argparse.Namespace) -> int:
    root = Path(args.dir)
    control = Control(root)
    control.init()
    token = control.mint_token(args.bridge_id or f"cli-{args.role.lower()}", args.role,
                               instance_id=f"cli-{int(time.time()*1000)%100000}-{args.pid}")
    if args.policy == "latency":
        policy = SegmentPolicy.latency()
    else:
        policy = SegmentPolicy.batch(args.k)
    # No injected crashes in the real-process path: the test harness kills -9.
    bridge = Bridge(root, args.role, token, audit=AuditLog(root),
                    faults=Faults(prob=0.0), policy=policy)
    step_delay = max(0.0, args.step_delay_ms / 1000.0)
    steps = 0
    forwarded = 0
    try:
        for _ in range(args.max_steps):
            res = bridge.step_ab() if args.role == "AB" else bridge.step_ba()
            steps += 1
            if res.get("progress"):
                forwarded += 1
            if step_delay:
                time.sleep(step_delay)
            if args.self_sigkill_after_steps and forwarded >= args.self_sigkill_after_steps:
                # Deterministic REAL hard crash of this bridge process at a
                # segment boundary (all prior transitions fsynced).  The
                # parent test observes returncode -9 and restarts a generation.
                os.kill(os.getpid(), signal.SIGKILL)
            if not res.get("progress"):
                break
    except FencedError as exc:
        _print({"fenced": True, "error": str(exc), "steps": steps, "segments": forwarded})
        return 3
    _print({"ok": True, "role": args.role, "steps": steps,
            "segments_processed": forwarded, "token_epoch": token.epoch,
            "instance": token.instance_id})
    return 0


def cmd_switch_begin(args: argparse.Namespace) -> int:
    state = Control(args.dir).begin_switch(args.cut_a)
    _print({"switched_to": state["phase"], "epoch": state["fence_epoch"],
            "switch_id": state["switch_id"], "cut_a": state["cut_a"]})
    return 0


def cmd_gate(args: argparse.Namespace) -> int:
    report = takeover_conditions(args.dir, args.cut_a)
    _print(report)
    return 0 if report["ok"] else 2


def cmd_switch_commit(args: argparse.Namespace) -> int:
    state = Control(args.dir).commit_switch(args.cut_b_seg)
    _print({"switched_to": state["phase"], "epoch": state["fence_epoch"],
            "primary": state["primary"]})
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    report = verify_campaign(args.dir, manifest)
    _print(report)
    return 0 if report["ok"] else 1


def cmd_campaign(args: argparse.Namespace) -> int:
    report = run_campaign(args.seed, keep_root=args.keep, verbose=args.verbose,
                          prob=args.prob)
    summary = {k: report.get(k) for k in ("ok", "seed", "counts", "manifest_summary")}
    failed = [c for c in report["checks"] if not c["ok"]]
    summary["failed_checks"] = failed
    _print(summary)
    return 0 if report["ok"] else 1


def cmd_space(args: argparse.Namespace) -> int:
    res = run_sweep()
    print(markdown_table(res))
    print("\nwrote /workspace/results/space_report.json")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="bridge_lab.cli", description="Granularity bridge lab")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("init"); sp.add_argument("--dir", required=True); sp.set_defaults(fn=cmd_init)

    sp = sub.add_parser("bridge")
    sp.add_argument("--dir", required=True)
    sp.add_argument("--role", choices=["AB", "BA"], required=True)
    sp.add_argument("--bridge-id", default=None)
    sp.add_argument("--policy", choices=["latency", "batch"], default="batch")
    sp.add_argument("--k", type=int, default=8)
    sp.add_argument("--step-delay-ms", type=int, default=0,
                     help="sleep after each bridge step (test pacing for SIGKILL windows)")
    sp.add_argument("--self-sigkill-after-steps", type=int, default=0,
                     help="if >0, SIGKILL this process after that many forwarded segments")
    sp.add_argument("--max-steps", type=int, default=100000)
    sp.add_argument("--pid", type=int, default=0)
    sp.set_defaults(fn=cmd_bridge)

    sp = sub.add_parser("switch-begin")
    sp.add_argument("--dir", required=True); sp.add_argument("--cut-a", type=int, required=True)
    sp.set_defaults(fn=cmd_switch_begin)

    sp = sub.add_parser("gate")
    sp.add_argument("--dir", required=True); sp.add_argument("--cut-a", type=int, required=True)
    sp.set_defaults(fn=cmd_gate)

    sp = sub.add_parser("switch-commit")
    sp.add_argument("--dir", required=True); sp.add_argument("--cut-b-seg", type=int, default=None)
    sp.set_defaults(fn=cmd_switch_commit)

    sp = sub.add_parser("verify")
    sp.add_argument("--dir", required=True); sp.add_argument("--manifest", required=True)
    sp.set_defaults(fn=cmd_verify)

    sp = sub.add_parser("campaign")
    sp.add_argument("--seed", type=int, required=True)
    sp.add_argument("--prob", type=float, default=None)
    sp.add_argument("--keep", action="store_true")
    sp.add_argument("--verbose", action="store_true")
    sp.set_defaults(fn=cmd_campaign)

    sp = sub.add_parser("space"); sp.set_defaults(fn=cmd_space)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
