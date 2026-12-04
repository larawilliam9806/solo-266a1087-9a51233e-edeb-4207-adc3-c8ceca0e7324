"""Domain model: jobs, worker records and status enumerations."""

from __future__ import annotations

import itertools
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


class JobStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL_JOB_STATUSES = frozenset(
    {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED}
)


class WorkerState(str, Enum):
    STARTING = "starting"  # spawned, not yet announced ready
    IDLE = "idle"          # running, waiting for the next task
    BUSY = "busy"          # running a task
    EXITING = "exiting"    # will claim no more tasks, not yet confirmed dead
    FAILED = "failed"      # could not start (transient, slot not held)


# Recovery-verification fault injections, attached to a single job attempt.
# They simulate a CI subprocess dying at the three points the reclamation
# contract must handle.  The directive is consumed by the dying attempt and
# cleared when a job is requeued, so the replacement run executes normally.
FAULT_EXIT_BEFORE_CLAIM = "exit_before_claim"
FAULT_EXIT_AFTER_CLAIM = "exit_after_claim"
FAULT_EXIT_AFTER_COMPLETE = "exit_after_complete"

VALID_JOB_FAULTS = frozenset(
    {
        FAULT_EXIT_BEFORE_CLAIM,
        FAULT_EXIT_AFTER_CLAIM,
        FAULT_EXIT_AFTER_COMPLETE,
    }
)

# Distinct non-zero exit codes make the death point visible in reap events.
FAULT_EXIT_CODES = {
    FAULT_EXIT_BEFORE_CLAIM: 21,
    FAULT_EXIT_AFTER_CLAIM: 22,
    FAULT_EXIT_AFTER_COMPLETE: 23,
}


@dataclass
class Job:
    id: str
    kind: str
    payload: dict
    status: JobStatus
    created_at: float
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    claimed_by: Optional[str] = None
    attempts: int = 0
    error: Optional[str] = None
    duration_ms: Optional[int] = None
    # Recovery-testing fault injected into the current (first) attempt.
    # Cleared when the job is requeued after a pre-confirmation exit.
    fault: Optional[str] = None

    @property
    def wait_seconds(self) -> Optional[float]:
        """Seconds between enqueue and start."""
        if self.started_at is None:
            return None
        return round(max(0.0, self.started_at - self.created_at), 3)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "kind": self.kind,
            "status": self.status.value,
            "payload": self.payload,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "claimed_by": self.claimed_by,
            "attempts": self.attempts,
            "wait_seconds": self.wait_seconds,
            "duration_ms": self.duration_ms,
            "error": self.error,
            "fault": self.fault,
        }


@dataclass
class WorkerRecord:
    worker_id: str
    pid: int
    state: WorkerState
    spawned_at: float
    ready_at: Optional[float] = None
    current_job_id: Optional[str] = None
    assigned_job_id: Optional[str] = None
    last_job_at: Optional[float] = None
    exiting_at: Optional[float] = None
    exit_reason: Optional[str] = None
    start_failures: int = 0
    # Runtime handles, deliberately excluded from snapshots.
    proc: Any = field(default=None, repr=False, compare=False)
    task_conn: Any = field(default=None, repr=False, compare=False)
    event_conn: Any = field(default=None, repr=False, compare=False)
    settings: Any = field(default=None, repr=False, compare=False)

    def to_dict(self) -> dict:
        return {
            "worker_id": self.worker_id,
            "pid": self.pid,
            "state": self.state.value,
            "spawned_at": self.spawned_at,
            "ready_at": self.ready_at,
            "current_job_id": self.current_job_id,
            "assigned_job_id": self.assigned_job_id,
            "last_job_at": self.last_job_at,
            "exiting_at": self.exiting_at,
            "exit_reason": self.exit_reason,
            "start_failures": self.start_failures,
        }


_counter = itertools.count(1)


def new_job_id() -> str:
    return f"job-{next(_counter):04d}-{uuid.uuid4().hex[:6]}"


class EventLog:
    """Bounded ring buffer of pool events for the demo / debugging endpoint."""

    def __init__(self, capacity: int = 200) -> None:
        self._events: list[dict] = []
        self._capacity = max(20, capacity)
        self._seq = 0

    def add(self, kind: str, **detail) -> None:
        self._seq += 1
        self._events.append(
            {"seq": self._seq, "at": round(time.time(), 4), "event": kind, **detail}
        )
        if len(self._events) > self._capacity:
            del self._events[: len(self._events) - self._capacity]

    def snapshot(self, limit: int = 50) -> list[dict]:
        return self._events[-limit:]

    @property
    def size(self) -> int:
        return len(self._events)


__all__ = [
    "EventLog",
    "Job",
    "JobStatus",
    "WorkerRecord",
    "WorkerState",
    "TERMINAL_JOB_STATUSES",
    "new_job_id",
    "VALID_JOB_FAULTS",
    "FAULT_EXIT_BEFORE_CLAIM",
    "FAULT_EXIT_AFTER_CLAIM",
    "FAULT_EXIT_AFTER_COMPLETE",
    "FAULT_EXIT_CODES",
]
