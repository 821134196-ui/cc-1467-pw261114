"""Durable storage primitives: fsynced append-only JSONL, atomic JSON, locks.

Every state transition that must survive a "process kill" is persisted with
fsync before the actor proceeds.  The chaos harness simulates an independent
crash by discarding the in-memory actor and reopening these files; the
subprocess test uses real SIGKILL.
"""
from __future__ import annotations

import fcntl
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Iterable


class Crash(Exception):
    """Raised by a Faults injector to simulate a hard process crash."""

    def __init__(self, point: str):
        self.point = point
        super().__init__(f"simulated crash at {point}")


class FencedError(RuntimeError):
    """A bridge/producer token was rejected by the durable fence."""


class ConflictError(RuntimeError):
    """An idempotent key was reused with different content."""


def ensure_dir(path: Path | str) -> Path:
    p = Path(path)
    p.mkdir(parents=True, exist_ok=True)
    return p


def fsync_dir(path: Path | str) -> None:
    """fsync a directory so that renames/creates are durable."""
    flags = os.O_RDONLY
    try:
        fd = os.open(str(path), flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # Some filesystems (and WSL drvfs) do not support dir fsync.
        pass
    finally:
        os.close(fd)


def atomic_write_json(path: Path | str, obj: Any) -> None:
    """Write JSON atomically via temp file + fsync + rename + dir fsync."""
    path = Path(path)
    ensure_dir(path.parent)
    data = json.dumps(obj, indent=2, sort_keys=False, ensure_ascii=False).encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, path)
        fsync_dir(path.parent)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def read_json(path: Path | str, default: Any = None) -> Any:
    p = Path(path)
    if not p.exists():
        return default
    with open(p, "r", encoding="utf-8") as f:
        return json.load(f)


def append_jsonl(path: Path | str, record: dict[str, Any]) -> int:
    """Append one JSON line with fsync. Returns the 1-based line number."""
    p = Path(path)
    ensure_dir(p.parent)
    line = json.dumps(record, separators=(",", ":"), ensure_ascii=False).encode("utf-8") + b"\n"
    fd = os.open(str(p), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)
    return count_jsonl(p)


def count_jsonl(path: Path | str) -> int:
    p = Path(path)
    if not p.exists():
        return 0
    n = 0
    with open(p, "rb") as f:
        for _ in f:
            n += 1
    return n


def read_jsonl(path: Path | str) -> list[dict[str, Any]]:
    p = Path(path)
    if not p.exists():
        return []
    out: list[dict[str, Any]] = []
    with open(p, "r", encoding="utf-8") as f:
        for lineno, raw in enumerate(f, 1):
            raw = raw.strip()
            if not raw:
                continue
            try:
                out.append(json.loads(raw))
            except json.JSONDecodeError as exc:
                raise RuntimeError(f"corrupt JSONL {p}:{lineno}: {exc}") from exc
    return out


class FileLock:
    """Advisory exclusive lock on ``<name>.lock`` (real multi-process safety)."""

    def __init__(self, path: Path | str):
        self.path = Path(path)
        ensure_dir(self.path.parent)
        self._fd: int | None = None

    def __enter__(self) -> "FileLock":
        self._fd = os.open(str(self.path), os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(self._fd, fcntl.LOCK_EX)
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None


class AuditLog:
    """Append-only RPC audit: every service call attempt, accepted or fenced."""

    def __init__(self, root: Path | str):
        self.path = Path(root) / "audit.jsonl"
        ensure_dir(self.path.parent)
        self._n = count_jsonl(self.path)

    def record(self, op: str, result: str, **detail: Any) -> dict[str, Any]:
        self._n += 1
        rec = {"audit_seq": self._n, "op": op, "result": result}
        rec.update(detail)
        append_jsonl(self.path, rec)
        return rec

    def all(self) -> list[dict[str, Any]]:
        return read_jsonl(self.path)


class Faults:
    """Deterministic crash scheduler.

    ``prob`` makes random hook points crash; ``force_points`` fires once at a
    named hook regardless of probability (used to script a specific window).
    """

    def __init__(self, rng=None, prob: float = 0.0, force_points: Iterable[str] = ()):
        import random

        self.rng = rng or random.Random(0)
        self.prob = prob
        self.force_points: set[str] = set(force_points)
        self.events: list[dict[str, Any]] = []

    def arm_once(self, point: str) -> None:
        self.force_points.add(point)

    def hit(self, point: str, component: str = "bridge") -> None:
        forced = point in self.force_points
        if forced:
            self.force_points.discard(point)
            why = "forced"
        elif self.prob > 0 and self.rng.random() < self.prob:
            why = "random"
        else:
            return
        self.events.append({"component": component, "point": point, "reason": why})
        raise Crash(point)

    def count(self, point: str | None = None) -> int:
        if point is None:
            return len(self.events)
        return sum(1 for e in self.events if e["point"] == point)
