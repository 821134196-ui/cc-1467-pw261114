"""The mapping bridge: translates between per-entry (A) and per-segment (B).

AB direction (A -> B)
---------------------
* Consume A entries after the cg-ab contiguous ack frontier.
* Accumulate into a segment under the chosen policy (``latency`` => 1 entry
  per segment for minimal delay; ``batch`` => up to K entries / bytes).
* Seal a deterministic ``seg_id = AB-<lo>-<hi>`` and durably record the map
  row in the bridge journal BEFORE publishing.
* Publish the segment to B: B's single segment acknowledgment confirms the
  whole batch.  Then ack every A entry individually (A's pointwise
  confirmation).  Any crash window is recovered by replaying the journal and
  reconciling against the services; every operation is idempotent.

BA direction (B -> A)
---------------------
* Consume B segments in b_seg order via cg-ba (per-segment ack).
* Origin-pinned routing: members with origin=B are published to A as
  entries keeping their global ``msg_id`` (A's per-entry publish ack is the
  pointwise confirmation); members with origin=A are the original AB copies
  and are verified to already exist in A (no re-forward).
* Only after every member is durable in A does the bridge ack the whole B
  segment.  This is the inverse translation: K pointwise A acks collapse into
  one segment B ack.
"""
from __future__ import annotations

import time
import uuid
from pathlib import Path
from typing import Any

from .durable import AuditLog, Faults, atomic_write_json
from .gate import BridgeToken, Control
from .journal import BridgeJournal
from .model import (
    ORIGIN_A,
    ORIGIN_B,
    ROUTE_AB,
    member_sha,
)
from .services import AB_GROUP, BA_GROUP, PointwiseService, SegmentService


class SegmentPolicy:
    def __init__(self, name: str = "batch", max_entries: int = 32, max_bytes: int | None = None):
        self.name = name
        self.max_entries = max(1, int(max_entries))
        self.max_bytes = max_bytes

    @staticmethod
    def latency() -> "SegmentPolicy":
        return SegmentPolicy("latency", max_entries=1)

    @staticmethod
    def batch(k: int = 32, max_bytes: int | None = None) -> "SegmentPolicy":
        return SegmentPolicy("batch", max_entries=k, max_bytes=max_bytes)

    def as_dict(self) -> dict[str, Any]:
        return {"name": self.name, "max_entries": self.max_entries, "max_bytes": self.max_bytes}


class Bridge:
    def __init__(
        self,
        root: Path | str,
        role: str,
        token: BridgeToken,
        audit: AuditLog | None = None,
        faults: Faults | None = None,
        policy: SegmentPolicy | None = None,
    ):
        if role not in ("AB", "BA"):
            raise ValueError(f"role must be AB or BA, got {role!r}")
        self.root = Path(root)
        self.role = role
        self.token = token
        self.audit = audit or AuditLog(self.root)
        self.faults = faults or Faults(prob=0.0)
        self.policy = policy or (SegmentPolicy.latency() if role == "AB" else SegmentPolicy.batch(32))
        self.control = Control(self.root)
        self.a = PointwiseService(self.root, audit=self.audit, faults=self.faults)
        self.b = SegmentService(self.root, audit=self.audit, faults=self.faults)
        self.journal = BridgeJournal(self.root, role, faults=self.faults)
        self._map_seq = len(self.journal.replay_ab() if role == "AB" else self.journal.replay_ba())
        self._lease()

    # -- lease / takeover evidence ------------------------------------------

    def _lease(self) -> None:
        prev = None
        if self.journal.lease_path.exists():
            import json

            try:
                prev = json.loads(self.journal.lease_path.read_text())
            except Exception:
                prev = None
        term = int((prev or {}).get("term", 0)) + 1
        atomic_write_json(
            self.journal.lease_path,
            {
                "bridge_id": self.token.bridge_id,
                "instance_id": self.token.instance_id,
                "role": self.role,
                "epoch": self.token.epoch,
                "term": term,
                "pid": self.token.pid,
                "leased_at": time.time(),
            },
        )

    # =======================================================================
    # AB direction
    # =======================================================================

    def step_ab(self) -> dict[str, Any]:
        """One AB cycle: recover incomplete rows, then seal+forward one batch."""
        rows = self.journal.replay_ab()
        for row in sorted(rows.values(), key=lambda r: (r["a_lo"] is None, r["a_lo"] or 0)):
            if not row["done"]:
                self._complete_ab_row(row)

        frontier = self.a.contiguous_frontier(AB_GROUP)
        fetched = self.a.fetch(frontier, self.policy.max_entries)
        routed = [e for e in fetched if e.origin == ORIGIN_A]
        if not routed:
            return {"progress": False, "role": "AB", "frontier": frontier}

        lo, hi = routed[0].seq, routed[-1].seq
        seg_id = f"AB-{lo:06d}-{hi:06d}"
        self._map_seq += 1
        map_id = f"MAB-{self._map_seq:05d}"
        members_ref = [
            {"msg_id": e.msg_id, "a_seq": e.seq, "sha": member_sha(e.msg_id, e.payload)}
            for e in routed
        ]
        self.journal.append(
            {
                "ev": "seg_sealed",
                "map_id": map_id,
                "seg_id": seg_id,
                "a_lo": lo,
                "a_hi": hi,
                "epoch": self.token.epoch,
                "policy": self.policy.as_dict(),
                "members": members_ref,
            },
            hook="ab.after_seal",
        )
        row = {
            "map_id": map_id,
            "dir": "AB",
            "seg_id": seg_id,
            "a_lo": lo,
            "a_hi": hi,
            "members": members_ref,
            "state": "sealed",
            "b_seg": None,
            "done": False,
        }
        self._complete_ab_row(row)
        return {
            "progress": True,
            "role": "AB",
            "map_id": map_id,
            "seg_id": seg_id,
            "b_seg": row["b_seg"],
            "entries": len(routed),
        }

    def _complete_ab_row(self, row: dict[str, Any]) -> None:
        seg_id = row["seg_id"]
        # Payload is re-read from the A log: the journal stores only refs+hash.
        members: list[dict[str, Any]] = []
        for ref in row["members"]:
            entry = self.a.get(int(ref["a_seq"]))
            if entry is None or entry.msg_id != ref["msg_id"]:
                raise RuntimeError(
                    f"AB row {row['map_id']}: cannot resolve {ref} in A log"
                )
            members.append(
                {
                    "msg_id": entry.msg_id,
                    "origin": entry.origin,
                    "payload": entry.payload,
                    "a_seq": entry.seq,
                    "sha": member_sha(entry.msg_id, entry.payload),
                }
            )

        ack = self.b.put_segment(seg_id, members, self.token, route=ROUTE_AB)
        self.faults.hit("ab.b_after_put", component="bridge-AB")
        if row.get("b_seg") is None:
            self.journal.append(
                {
                    "ev": "seg_published",
                    "map_id": row["map_id"],
                    "b_seg": ack["b_seg"],
                    "content_sha": ack["content_sha"],
                    "idempotent": ack["idempotent"],
                },
                hook="ab.journal_published",
            )
            row["b_seg"] = ack["b_seg"]
            row["state"] = "published"

        seqs = [int(m["a_seq"]) for m in row["members"]]
        for seq in seqs:
            self.a.ack_entry(seq, self.token, group=AB_GROUP)
            self.faults.hit("ab.a_ack", component="bridge-AB")
        self.journal.append({"ev": "a_acked", "map_id": row["map_id"], "seqs": seqs})
        self.journal.append({"ev": "row_done", "map_id": row["map_id"]}, hook="ab.done")
        row["done"] = True
        row["state"] = "done"

    # =======================================================================
    # BA direction
    # =======================================================================

    def step_ba(self) -> dict[str, Any]:
        rows = self.journal.replay_ba()
        for row in sorted(rows.values(), key=lambda r: r["b_seg"]):
            if not row["done"]:
                self._complete_ba_row(row)

        seg = self.b.next_unacked(BA_GROUP)
        if seg is None:
            return {"progress": False, "role": "BA"}

        bseg = int(seg["b_seg"])
        sid = seg["seg_id"]
        self._map_seq += 1
        map_id = f"MBA-{self._map_seq:05d}"
        members_ref = [
            {
                "msg_id": m["msg_id"],
                "origin": m.get("origin", ORIGIN_B),
                "b_seg": bseg,
                "b_idx": int(m.get("b_idx", i)),
                "sha": m.get("sha", ""),
            }
            for i, m in enumerate(seg["members"])
        ]
        self.journal.append(
            {
                "ev": "ba_seg_start",
                "map_id": map_id,
                "b_seg": bseg,
                "seg_id": sid,
                "route": seg.get("route"),
                "epoch": self.token.epoch,
                "members": members_ref,
            },
            hook="ba.after_start",
        )
        row = {
            "map_id": map_id,
            "dir": "BA",
            "b_seg": bseg,
            "seg_id": sid,
            "members": members_ref,
            "state": "started",
            "a_seqs": {},
            "done": False,
        }
        self._complete_ba_row(row, seg)
        return {
            "progress": True,
            "role": "BA",
            "map_id": map_id,
            "seg_id": sid,
            "b_seg": bseg,
            "entries": len(seg["members"]),
        }

    def _complete_ba_row(self, row: dict[str, Any], seg: dict[str, Any] | None = None) -> None:
        bseg = int(row["b_seg"])
        seg = seg or self.b.get_by_bseg(bseg)
        if seg is None:
            raise RuntimeError(f"BA row {row['map_id']}: B segment b_seg={bseg} missing")

        a_seqs: dict[str, int] = dict(row.get("a_seqs", {}))
        for i, m in enumerate(seg["members"]):
            mid = m["msg_id"]
            origin = m.get("origin", ORIGIN_B)
            bidx = int(m.get("b_idx", i))
            if origin == ORIGIN_A:
                # This segment is an AB-derived copy: its A-native entries
                # already exist at A.  Verify identity instead of republishing.
                existing = self.a.find_by_msg_id(mid)
                if existing is None:
                    raise RuntimeError(
                        f"BA row {row['map_id']}: A-origin member {mid} missing from A "
                        f"(would be loss; refusing to fabricate)"
                    )
                if existing.payload != m.get("payload", ""):
                    raise RuntimeError(f"BA row {row['map_id']}: payload mismatch for {mid}")
                a_seqs[mid] = existing.seq
                continue

            if mid in a_seqs:
                continue
            entry = self.a.append(
                payload=m.get("payload", ""),
                auth=self.token,
                msg_id=mid,
                origin=ORIGIN_B,
                meta={
                    "route": "BA",
                    "b_seg": bseg,
                    "seg_id": row["seg_id"],
                    "b_idx": bidx,
                },
            )
            a_seqs[mid] = entry.seq
            self.faults.hit("ba.a_append", component="bridge-BA")

        self.journal.append(
            {"ev": "ba_entries_published", "map_id": row["map_id"], "a_seqs": a_seqs},
            hook="ba.journal_published",
        )
        # Segment ack is the final step: all pointwise A acks (appends) done.
        self.b.ack_segment(bseg, self.token, group=BA_GROUP)
        self.faults.hit("ba.b_after_ack", component="bridge-BA")
        self.journal.append({"ev": "ba_b_acked", "map_id": row["map_id"]})
        self.journal.append({"ev": "row_done", "map_id": row["map_id"]}, hook="ba.done")
        row["a_seqs"] = a_seqs
        row["b_acked"] = True
        row["done"] = True
        row["state"] = "done"


class StaleBridgePublisher:
    """Models an old-generation bridge zombie retrying one sealed segment.

    It issues the exact same ``B.put_segment`` RPC the old bridge would retry,
    carrying its superseded token.  The durable fence must reject it before
    any log mutation.  ``restart()`` models the zombie being killed and
    revived with the same stale epoch credential.
    """

    def __init__(self, root: Path | str, token: BridgeToken, audit: AuditLog | None = None,
                 faults: Faults | None = None):
        self.root = Path(root)
        self.token = token
        self.audit = audit or AuditLog(self.root)
        self.faults = faults or Faults(prob=0.0)
        self.b = SegmentService(self.root, audit=self.audit, faults=self.faults)
        self.attempts = 0
        self.fenced = 0
        self.errors: list[str] = []

    def retry_publish(self, seg_id: str, members: list[dict[str, Any]]) -> dict[str, Any]:
        self.attempts += 1
        try:
            ack = self.b.put_segment(seg_id, members, self.token, route=ROUTE_AB)
            return {"outcome": "accepted", "ack": ack}
        except Exception as exc:  # FencedError / Conflict / Crash
            self.errors.append(f"{type(exc).__name__}: {exc}")
            if type(exc).__name__ == "FencedError":
                self.fenced += 1
                return {"outcome": "fenced", "error": str(exc)}
            raise
