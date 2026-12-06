"""Domain model and deterministic identity helpers.

Identity rules (the heart of loop prevention):

* Every message has a global ``msg_id`` whose prefix is its *origin service*:
  ``A:<a_seq>`` for messages native to A, ``B:<b_seg>:<b_idx>`` for messages
  native to B.  Bridged copies keep the original ``msg_id`` and ``origin``.
* Every AB segment has a deterministic ``seg_id`` derived from its inclusive
  A-sequence range: ``AB-<a_lo:06d>-<a_hi:06d>``.  Republishing the same
  sealed segment therefore hits the same idempotency key.
* B-native segments get ``BN-<b_seg:06d>``.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

ORIGIN_A = "A"
ORIGIN_B = "B"

PHASE_AB = "AB"
PHASE_SWITCHING = "SWITCHING"
PHASE_BA = "BA"

ROUTE_AB = "AB"          # segment produced by the A->B bridge
ROUTE_B_NATIVE = "B-NATIVE"
ROUTE_BA = "BA"          # A entry produced by the B->A bridge


def short_sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def canon_hash(obj: Any) -> str:
    blob = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def a_msg_id(a_seq: int) -> str:
    return f"A:{a_seq}"


def b_msg_id(b_seg: int, b_idx: int) -> str:
    return f"B:{b_seg}:{b_idx}"


def ab_seg_id(a_lo: int, a_hi: int) -> str:
    return f"AB-{a_lo:06d}-{a_hi:06d}"


def b_native_seg_id(b_seg: int) -> str:
    return f"BN-{b_seg:06d}"


@dataclass
class Entry:
    """One pointwise-addressed record in service A's log."""

    seq: int
    msg_id: str
    origin: str
    payload: str
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "msg_id": self.msg_id,
            "origin": self.origin,
            "payload": self.payload,
            "meta": self.meta,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Entry":
        return cls(
            seq=int(d["seq"]),
            msg_id=str(d["msg_id"]),
            origin=str(d.get("origin", "A")),
            payload=str(d.get("payload", "")),
            meta=dict(d.get("meta", {})),
        )


def member_sha(msg_id: str, payload: str) -> str:
    return short_sha(f"{msg_id}\n{payload}")


def segment_content_sha(seg_id: str, members: list[dict[str, Any]]) -> str:
    """Hash over the segment identity and ordered member identities/payloads."""
    basis = [
        {"msg_id": m["msg_id"], "origin": m.get("origin"), "payload": m.get("payload", "")}
        for m in members
    ]
    return canon_hash({"seg_id": seg_id, "members": basis})
