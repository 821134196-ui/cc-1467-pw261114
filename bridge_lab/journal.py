"""Append-only bridge journal: the bridge-side progress map ledger.

The journal records segment lifecycle intents/events.  It is NOT the authority
for correctness -- ``mapping.recompute_mapping`` rebuilds the same map
independently from the A/B service logs -- but it lets a restarted bridge
resume without re-reading everything and gives a second artifact to cross
check.

AB row events
------------
``seg_sealed``   {map_id, seg_id, a_lo, a_hi, epoch, policy,
                  members: [{msg_id, a_seq, sha}]}
``seg_published`` {map_id, b_seg, content_sha, idempotent}
``a_acked``      {map_id, seqs: [...]}
``row_done``     {map_id}

BA row events
-------------
``ba_seg_start``      {map_id, b_seg, seg_id, route,
                       members: [{msg_id, origin, b_seg, b_idx, sha,
                                  a_origin_ref?}]}
``ba_entries_published`` {map_id, a_seqs: {msg_id: a_seq}}
``ba_b_acked``        {map_id}
``row_done``          {map_id}
"""
from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from .durable import Faults, append_jsonl, ensure_dir, read_jsonl


class BridgeJournal:
    def __init__(self, root: Path | str, role: str, faults: Faults | None = None):
        self.root = Path(root)
        self.role = role  # "AB" or "BA"
        self.dir = ensure_dir(self.root / f"bridge_{role.lower()}")
        self.path = self.dir / "journal.jsonl"
        self.lease_path = self.dir / "lease.json"
        self.faults = faults or Faults(prob=0.0)
        self.events: list[dict[str, Any]] = read_jsonl(self.path)

    def append(self, event: dict[str, Any], hook: str | None = None) -> dict[str, Any]:
        event = dict(event)
        event["ev_seq"] = len(self.events) + 1
        event["ts"] = time.time()
        append_jsonl(self.path, event)
        self.events.append(event)
        if hook:
            self.faults.hit(hook, component=f"bridge-{self.role}")
        return event

    # -- replay -------------------------------------------------------------

    def replay_ab(self) -> dict[str, dict[str, Any]]:
        rows: dict[str, dict[str, Any]] = {}
        for ev in self.events:
            kind = ev["ev"]
            mid = ev.get("map_id")
            if kind == "seg_sealed":
                rows[mid] = {
                    "map_id": mid,
                    "dir": "AB",
                    "seg_id": ev["seg_id"],
                    "a_lo": ev["a_lo"],
                    "a_hi": ev["a_hi"],
                    "epoch": ev.get("epoch"),
                    "policy": ev.get("policy"),
                    "members": list(ev["members"]),
                    "state": "sealed",
                    "b_seg": None,
                    "content_sha": None,
                    "acked_seqs": [],
                    "done": False,
                }
            elif kind == "seg_published" and mid in rows:
                rows[mid]["state"] = "published"
                rows[mid]["b_seg"] = ev["b_seg"]
                rows[mid]["content_sha"] = ev.get("content_sha")
            elif kind == "a_acked" and mid in rows:
                rows[mid]["acked_seqs"] = sorted(set(rows[mid]["acked_seqs"] + list(ev["seqs"])))
            elif kind == "row_done" and mid in rows:
                rows[mid]["state"] = "done"
                rows[mid]["done"] = True
        return rows

    def replay_ba(self) -> dict[str, dict[str, Any]]:
        rows: dict[str, dict[str, Any]] = {}
        for ev in self.events:
            kind = ev["ev"]
            mid = ev.get("map_id")
            if kind == "ba_seg_start":
                rows[mid] = {
                    "map_id": mid,
                    "dir": "BA",
                    "b_seg": ev["b_seg"],
                    "seg_id": ev["seg_id"],
                    "route": ev.get("route"),
                    "members": list(ev["members"]),
                    "state": "started",
                    "a_seqs": {},
                    "b_acked": False,
                    "done": False,
                }
            elif kind == "ba_entries_published" and mid in rows:
                rows[mid]["a_seqs"].update(dict(ev["a_seqs"]))
                rows[mid]["state"] = "entries_published"
            elif kind == "ba_b_acked" and mid in rows:
                rows[mid]["b_acked"] = True
                rows[mid]["state"] = "b_acked"
            elif kind == "row_done" and mid in rows:
                rows[mid]["done"] = True
                rows[mid]["state"] = "done"
        return rows

    def ab_rows(self) -> dict[str, dict[str, Any]]:
        return self.replay_ab() if self.role == "AB" else {}

    def ba_rows(self) -> dict[str, dict[str, Any]]:
        return self.replay_ba() if self.role == "BA" else {}

    def last_map_seq(self) -> int:
        return sum(1 for e in self.events if e["ev"] in ("seg_sealed", "ba_seg_start"))
