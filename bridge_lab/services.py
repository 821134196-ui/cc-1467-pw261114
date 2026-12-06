"""The two message services.

PointwiseService (A)
--------------------
* Append is per-entry: each ``append`` returns the durable entry (the
  per-entry publish acknowledgment).  Entries have dense ``seq`` and a unique
  global ``msg_id``; re-publishing the same ``msg_id`` is an idempotent no-op
  returning the original seq (this is what makes crash retries safe).
* Consumption confirmation is per-entry via ``ack_entry(group, seq)``.  Each
  consumer group keeps its own ack set; the contiguous frontier is the
  pointwise progress offset.

SegmentService (B)
------------------
* Writes are segment-granular: ``put_segment`` (used by the AB bridge)
  atomically persists an immutable, sealed segment and returns ONE segment
  acknowledgment for the whole batch.  ``seg_id`` is an idempotency key with
  content-hash conflict detection.
* Native B producers write whole segments via ``append_native_segment``.
* Consumption confirmation is per-segment via ``ack_segment(group, b_seg)``;
  the group frontier is the segment offset.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from .durable import (
    AuditLog,
    Faults,
    FileLock,
    ConflictError,
    append_jsonl,
    ensure_dir,
    read_json,
    read_jsonl,
    atomic_write_json,
)
from .gate import BridgeToken, ProducerCred, Control
from .model import (
    Entry,
    ORIGIN_A,
    ORIGIN_B,
    ROUTE_AB,
    ROUTE_B_NATIVE,
    b_msg_id,
    b_native_seg_id,
    member_sha,
    segment_content_sha,
)

A_DIR = "a"
B_DIR = "b"
AB_GROUP = "cg-ab"
BA_GROUP = "cg-ba"


class PointwiseService:
    """Service A: dense per-entry log with per-entry acks."""

    def __init__(self, root: Path | str, audit: AuditLog | None = None, faults: Faults | None = None):
        self.root = Path(root)
        self.dir = ensure_dir(self.root / A_DIR)
        self.entries_path = self.dir / "entries.jsonl"
        self.acks_path = self.dir / "group_acks.json"
        self.lock_path = self.dir / "append.lock"
        self.audit = audit or AuditLog(self.root)
        self.faults = faults or Faults(prob=0.0)
        self.control = Control(self.root)

        self.entries: list[Entry] = [Entry.from_dict(d) for d in read_jsonl(self.entries_path)]
        self._by_msg_id: dict[str, int] = {e.msg_id: e.seq for e in self.entries}
        state = read_json(self.acks_path, default={}) or {}
        self.group_acks: dict[str, set[int]] = {
            g: set(int(s) for s in seqs) for g, seqs in state.items()
        }

    # -- reads -------------------------------------------------------------

    @property
    def tail_seq(self) -> int:
        return len(self.entries)

    def get(self, seq: int) -> Entry | None:
        if 1 <= seq <= len(self.entries):
            return self.entries[seq - 1]
        return None

    def find_by_msg_id(self, msg_id: str) -> Entry | None:
        seq = self._by_msg_id.get(msg_id)
        return self.get(seq) if seq else None

    def fetch(self, after_seq: int, limit: int) -> list[Entry]:
        return self.entries[after_seq : after_seq + limit]

    def acked(self, group: str = AB_GROUP) -> set[int]:
        return self.group_acks.setdefault(group, set())

    def contiguous_frontier(self, group: str = AB_GROUP) -> int:
        acked = self.acked(group)
        f = 0
        while f + 1 in acked:
            f += 1
        return f

    # -- writes ------------------------------------------------------------

    def append(
        self,
        payload: str,
        auth: BridgeToken | ProducerCred,
        msg_id: str | None = None,
        origin: str = ORIGIN_A,
        meta: dict[str, Any] | None = None,
        producer_id: str = "native-producer",
    ) -> Entry:
        """Durably append one entry.

        With a BridgeToken(role=BA) this is the reverse bridge publishing a
        B-origin entry (the per-entry target acknowledgment).  With a
        ProducerCred(target=A) this is a native A producer.
        """
        if isinstance(auth, BridgeToken):
            self.control.authorize_bridge(auth, "A.append_ba")
            actor = f"bridge:{auth.bridge_id}#{auth.instance_id}"
            epoch = auth.epoch
        elif isinstance(auth, ProducerCred):
            self.control.authorize_producer(auth)
            actor = f"producer:{auth.producer_id}"
            epoch = None
        else:  # pragma: no cover - defensive
            raise TypeError(f"unsupported auth: {auth!r}")

        # Idempotent publish by global msg_id.
        if msg_id is not None and msg_id in self._by_msg_id:
            existing = self.get(self._by_msg_id[msg_id])
            self.audit.record(
                "A.append",
                "idempotent",
                msg_id=msg_id,
                seq=existing.seq if existing else None,
                actor=actor,
                epoch=epoch,
            )
            return existing  # type: ignore[return-value]

        with FileLock(self.lock_path):
            seq = len(self.entries) + 1
            final_msg_id = msg_id or f"A:{seq}"
            if final_msg_id in self._by_msg_id:
                existing = self.get(self._by_msg_id[final_msg_id])
                self.audit.record(
                    "A.append", "idempotent", msg_id=final_msg_id,
                    seq=existing.seq if existing else None, actor=actor, epoch=epoch,
                )
                return existing  # type: ignore[return-value]
            entry = Entry(
                seq=seq,
                msg_id=final_msg_id,
                origin=origin,
                payload=payload,
                meta=dict(meta or {}),
            )
            append_jsonl(self.entries_path, entry.to_dict())
            self.faults.hit("a.append_fsync", component="A")
            self.entries.append(entry)
            self._by_msg_id[entry.msg_id] = entry.seq

        self.audit.record(
            "A.append", "ok", msg_id=entry.msg_id, seq=entry.seq,
            origin=entry.origin, bytes=len(payload.encode("utf-8")),
            actor=actor, epoch=epoch,
        )
        return entry

    def ack_entry(self, seq: int, token: BridgeToken, group: str = AB_GROUP) -> dict[str, Any]:
        """Per-entry consumer acknowledgment (source granularity for AB)."""
        self.control.authorize_bridge(token, "A.ack_ab")
        actor = f"bridge:{token.bridge_id}#{token.instance_id}"
        if seq < 1 or seq > len(self.entries):
            raise ValueError(f"ack for unknown A seq {seq} (tail={len(self.entries)})")
        already = seq in self.acked(group)
        self.acked(group).add(seq)
        atomic_write_json(self.acks_path, {g: sorted(s) for g, s in self.group_acks.items()})
        self.faults.hit("a.ack_saved", component="A")
        self.audit.record(
            "A.ack_entry",
            "ack_idempotent" if already else "ok",
            group=group, seq=seq, actor=actor, epoch=token.epoch,
            frontier=self.contiguous_frontier(group),
        )
        return {"seq": seq, "already": already, "frontier": self.contiguous_frontier(group)}


class SegmentService:
    """Service B: immutable segments, segment-granular ack."""

    def __init__(self, root: Path | str, audit: AuditLog | None = None, faults: Faults | None = None):
        self.root = Path(root)
        self.dir = ensure_dir(self.root / B_DIR)
        self.segments_path = self.dir / "segments.jsonl"
        self.acks_path = self.dir / "group_acks.json"
        self.lock_path = self.dir / "segment.lock"
        self.audit = audit or AuditLog(self.root)
        self.faults = faults or Faults(prob=0.0)
        self.control = Control(self.root)

        self.segments: list[dict[str, Any]] = read_jsonl(self.segments_path)
        self._by_seg_id: dict[str, dict[str, Any]] = {s["seg_id"]: s for s in self.segments}
        state = read_json(self.acks_path, default={}) or {}
        self.group_acks: dict[str, set[int]] = {
            g: set(int(s) for s in seqs) for g, seqs in state.items()
        }

    # -- reads -------------------------------------------------------------

    @property
    def tail_seg(self) -> int:
        return len(self.segments)

    def get_segment(self, seg_id: str) -> dict[str, Any] | None:
        return self._by_seg_id.get(seg_id)

    def get_by_bseg(self, b_seg: int) -> dict[str, Any] | None:
        if 1 <= b_seg <= len(self.segments):
            return self.segments[b_seg - 1]
        return None

    def all_segments(self) -> list[dict[str, Any]]:
        return list(self.segments)

    def acked(self, group: str = BA_GROUP) -> set[int]:
        return self.group_acks.setdefault(group, set())

    def contiguous_seg_frontier(self, group: str = BA_GROUP) -> int:
        acked = self.acked(group)
        f = 0
        while f + 1 in acked:
            f += 1
        return f

    def next_unacked(self, group: str = BA_GROUP) -> dict[str, Any] | None:
        nxt = self.contiguous_seg_frontier(group) + 1
        return self.get_by_bseg(nxt)

    # -- writes -------------------------------------------------------------

    def put_segment(
        self,
        seg_id: str,
        members: list[dict[str, Any]],
        token: BridgeToken,
        route: str = ROUTE_AB,
    ) -> dict[str, Any]:
        """Publish a sealed segment as the AB bridge; returns segment ack.

        The call is the target's single per-segment confirmation: once the
        segment line is fsynced the whole segment is acknowledged.  Retries
        with the same ``seg_id`` are idempotent and return the original ack.
        """
        self.control.authorize_bridge(token, "B.put_ab")
        actor = f"bridge:{token.bridge_id}#{token.instance_id}"

        content_sha = segment_content_sha(seg_id, members)
        existing = self._by_seg_id.get(seg_id)
        if existing is not None:
            if existing.get("content_sha") != content_sha:
                self.audit.record(
                    "B.put_segment", "conflict", seg_id=seg_id,
                    actor=actor, epoch=token.epoch,
                    existing_sha=existing.get("content_sha"), new_sha=content_sha,
                )
                raise ConflictError(
                    f"seg_id {seg_id} reused with different content "
                    f"(existing {existing.get('content_sha')} vs {content_sha})"
                )
            self.audit.record(
                "B.put_segment", "idempotent", seg_id=seg_id,
                b_seg=existing["b_seg"], actor=actor, epoch=token.epoch,
                members=len(members),
            )
            return self._segment_ack(existing, idempotent=True)

        with FileLock(self.lock_path):
            # Re-check under lock in case another process published first.
            existing = self._by_seg_id.get(seg_id)
            if existing is not None:
                if existing.get("content_sha") != content_sha:
                    raise ConflictError(f"seg_id {seg_id} content conflict under lock")
                self.audit.record(
                    "B.put_segment", "idempotent", seg_id=seg_id,
                    b_seg=existing["b_seg"], actor=actor, epoch=token.epoch,
                )
                return self._segment_ack(existing, idempotent=True)

            b_seg = len(self.segments) + 1
            record = {
                "b_seg": b_seg,
                "seg_id": seg_id,
                "route": route,
                "publish_epoch": token.epoch,
                "kind": "bridge",
                "members": members,
                "content_sha": content_sha,
                "durable": True,
            }
            append_jsonl(self.segments_path, record)
            self.faults.hit("b.segment_fsync", component="B")
            self.segments.append(record)
            self._by_seg_id[seg_id] = record

        self.audit.record(
            "B.put_segment", "ok", seg_id=seg_id, b_seg=b_seg,
            actor=actor, epoch=token.epoch, members=len(members),
            bytes=sum(len(m.get("payload", "").encode("utf-8")) for m in members),
        )
        return self._segment_ack(record, idempotent=False)

    def append_native_segment(
        self,
        payloads: list[str],
        cred: ProducerCred,
        producer_id: str = "native-b-producer",
        extra_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Native B producer writes one segment of B-origin entries."""
        self.control.authorize_producer(cred)
        actor = f"producer:{producer_id}"
        with FileLock(self.lock_path):
            b_seg = len(self.segments) + 1
            seg_id = b_native_seg_id(b_seg)
            members: list[dict[str, Any]] = []
            for i, payload in enumerate(payloads):
                mid = b_msg_id(b_seg, i)
                members.append(
                    {
                        "msg_id": mid,
                        "origin": ORIGIN_B,
                        "payload": payload,
                        "b_seg": b_seg,
                        "b_idx": i,
                        "sha": member_sha(mid, payload),
                        **(extra_meta or {}),
                    }
                )
            record = {
                "b_seg": b_seg,
                "seg_id": seg_id,
                "route": ROUTE_B_NATIVE,
                "publish_epoch": None,
                "kind": "native",
                "members": members,
                "content_sha": segment_content_sha(seg_id, members),
                "durable": True,
            }
            append_jsonl(self.segments_path, record)
            self.faults.hit("b.segment_fsync", component="B")
            self.segments.append(record)
            self._by_seg_id[seg_id] = record
        self.audit.record(
            "B.append_native_segment", "ok", seg_id=seg_id, b_seg=b_seg,
            actor=actor, members=len(members),
            bytes=sum(len(p.encode("utf-8")) for p in payloads),
        )
        return record

    def ack_segment(self, b_seg: int, token: BridgeToken, group: str = BA_GROUP) -> dict[str, Any]:
        """Per-segment consumer acknowledgment (source granularity for BA)."""
        self.control.authorize_bridge(token, "B.ack_ba")
        actor = f"bridge:{token.bridge_id}#{token.instance_id}"
        if b_seg < 1 or b_seg > len(self.segments):
            raise ValueError(f"ack for unknown B segment {b_seg} (tail={len(self.segments)})")
        already = b_seg in self.acked(group)
        self.acked(group).add(b_seg)
        atomic_write_json(self.acks_path, {g: sorted(s) for g, s in self.group_acks.items()})
        self.faults.hit("b.ack_saved", component="B")
        self.audit.record(
            "B.ack_segment",
            "ack_idempotent" if already else "ok",
            group=group, b_seg=b_seg, actor=actor, epoch=token.epoch,
            frontier=self.contiguous_seg_frontier(group),
        )
        return {"b_seg": b_seg, "already": already, "frontier": self.contiguous_seg_frontier(group)}

    @staticmethod
    def _segment_ack(record: dict[str, Any], idempotent: bool) -> dict[str, Any]:
        return {
            "ack": "segment",
            "seg_id": record["seg_id"],
            "b_seg": record["b_seg"],
            "content_sha": record["content_sha"],
            "idempotent": idempotent,
        }
