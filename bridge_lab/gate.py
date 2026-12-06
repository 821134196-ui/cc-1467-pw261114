"""Durable direction/epoch control plane and fencing tokens.

``control.json`` is the linearization point for a direction switch.  Every
bridge RPC carries a ``BridgeToken`` minted from the *current* fence epoch at
process start; services reject tokens whose epoch/role does not match the
durable state.  A stale bridge generation (old epoch, or a zombie retrying a
segment after takeover) is therefore fenced at the service boundary and cannot
mutate either log.

State machine::

    AB  --begin_switch(cut_a)-->  SWITCHING (epoch+1, old AB tokens fenced)
    SWITCHING --check takeover conditions--> commit_switch --> BA (epoch+1)
    BA  --(optional future switch)--> SWITCHING ...

The epoch is monotonic across every transition, so an old token can never
become valid again.
"""
from __future__ import annotations

import os
import time
import uuid
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

from .durable import atomic_write_json, read_json, FencedError
from .model import PHASE_AB, PHASE_SWITCHING, PHASE_BA


DEFAULT_CONTROL: dict[str, Any] = {
    "phase": PHASE_AB,
    "fence_epoch": 1,
    "primary": "A",          # which service native producers may write
    "switch_id": None,
    "cut_a": None,          # inclusive A sequence barrier for the AB->BA cut
    "cut_b_seg": None,
    "history": [],
}


@dataclass(frozen=True)
class BridgeToken:
    bridge_id: str
    role: str               # "AB" or "BA"
    epoch: int
    instance_id: str
    pid: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "BridgeToken":
        return cls(
            bridge_id=d["bridge_id"],
            role=d["role"],
            epoch=int(d["epoch"]),
            instance_id=d.get("instance_id", "?"),
            pid=int(d.get("pid", 0)),
        )


@dataclass(frozen=True)
class ProducerCred:
    """Credential for a native producer writing to the active primary."""

    target: str             # "A" or "B"
    producer_id: str = "native-producer"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class Control:
    def __init__(self, root: Path | str):
        self.root = Path(root)
        self.path = self.root / "control.json"

    def init(self) -> dict[str, Any]:
        if not self.path.exists():
            state = dict(DEFAULT_CONTROL)
            state["history"] = [
                {"at": _now(), "event": "init", "phase": PHASE_AB, "epoch": 1}
            ]
            atomic_write_json(self.path, state)
        return self.load()

    def load(self) -> dict[str, Any]:
        state = read_json(self.path, None)
        if state is None:
            return self.init()
        return state

    def _save(self, state: dict[str, Any], event: str) -> dict[str, Any]:
        state.setdefault("history", []).append(
            {"at": _now(), "event": event, "phase": state["phase"], "epoch": state["fence_epoch"]}
        )
        atomic_write_json(self.path, state)
        return state

    def mint_token(self, bridge_id: str, role: str, instance_id: str | None = None) -> BridgeToken:
        state = self.load()
        return BridgeToken(
            bridge_id=bridge_id,
            role=role,
            epoch=int(state["fence_epoch"]),
            instance_id=instance_id or uuid.uuid4().hex[:8],
            pid=os.getpid(),
        )

    # -- transitions -------------------------------------------------------

    def begin_switch(self, cut_a: int) -> dict[str, Any]:
        """AB -> SWITCHING; bump epoch so every epoch-1 AB bridge is fenced."""
        state = self.load()
        if state["phase"] != PHASE_AB:
            raise RuntimeError(f"begin_switch only from AB, current={state['phase']}")
        state["phase"] = PHASE_SWITCHING
        state["fence_epoch"] = int(state["fence_epoch"]) + 1
        state["primary"] = "A"
        state["switch_id"] = f"sw-{uuid.uuid4().hex[:10]}"
        state["cut_a"] = int(cut_a)
        state["cut_b_seg"] = None
        return self._save(state, "begin_switch")

    def commit_switch(self, cut_b_seg: int | None = None) -> dict[str, Any]:
        """SWITCHING -> BA; bump epoch again so drain tokens are stale too."""
        state = self.load()
        if state["phase"] != PHASE_SWITCHING:
            raise RuntimeError(f"commit_switch only from SWITCHING, current={state['phase']}")
        state["phase"] = PHASE_BA
        state["fence_epoch"] = int(state["fence_epoch"]) + 1
        state["primary"] = "B"
        state["cut_b_seg"] = cut_b_seg
        return self._save(state, "commit_switch")

    # -- authorization -----------------------------------------------------

    def authorize_bridge(self, token: BridgeToken, op: str) -> None:
        """Raise FencedError unless token is the current generation for ``op``.

        op is one of:
          A.append_ba   - BA bridge publishing entries into A
          A.ack_ab      - AB bridge acking consumed A entries
          B.put_ab      - AB bridge publishing a segment into B
          B.ack_ba      - BA bridge acking a consumed B segment
        """
        state = self.load()
        phase = state["phase"]
        cur_epoch = int(state["fence_epoch"])
        if token.epoch != cur_epoch:
            raise FencedError(
                f"token epoch {token.epoch} stale (current {cur_epoch}) for {op}; "
                f"bridge={token.bridge_id} instance={token.instance_id} phase={phase}"
            )
        expected_role, allowed_phases = {
            "A.append_ba": ("BA", {PHASE_BA}),
            "A.ack_ab": ("AB", {PHASE_AB, PHASE_SWITCHING}),
            "B.put_ab": ("AB", {PHASE_AB, PHASE_SWITCHING}),
            "B.ack_ba": ("BA", {PHASE_BA}),
        }[op]
        if token.role != expected_role:
            raise FencedError(
                f"token role {token.role!r} != {expected_role!r} for {op} (phase={phase})"
            )
        if phase not in allowed_phases:
            raise FencedError(
                f"phase {phase} does not allow {op} (allowed {sorted(allowed_phases)})"
            )

    def authorize_producer(self, cred: ProducerCred) -> None:
        state = self.load()
        phase = state["phase"]
        # Native producers may only write the service that is currently the
        # active primary AND in the phase where that primary is accepting
        # native traffic.  Leaving AB freezes A writes at the switch barrier;
        # entering BA opens B native writes.  This makes cut_a an exact
        # durable barrier instead of a best-effort quiescence promise.
        allowed = (
            (cred.target == "A" and phase == PHASE_AB)
            or (cred.target == "B" and phase == PHASE_BA)
        )
        if not allowed or state["primary"] != cred.target:
            raise FencedError(
                f"native producer target {cred.target} rejected: primary={state['primary']} "
                f"phase={phase} (native writes only to the active primary in its phase)"
            )


def _now() -> float:
    return time.time()
