"""Child-process worker loop.

A worker is a separate OS process.  It announces readiness, then pulls one
task at a time from its own pipe.  Each task is executed exactly once in this
process.  When it has been idle up to the configured idle timeout it announces
its exit, waits out the simulated exit delay and terminates; the parent frees
the slot only once the process is confirmed dead.

A ``None`` message tells the worker to stop claiming tasks.  The pipe is
FIFO, so a stop message sent behind an in-flight task still lets that task
finish first.

Pipes are used instead of ``multiprocessing.Queue`` on purpose: queues register
named semaphores with the resource tracker, and a queue closed during an
interpreter shutdown can leave those semaphores reported as leaked.  A pipe
only uses file descriptors.
"""

from __future__ import annotations

import os
import sys
import time
from dataclasses import dataclass
from typing import Any

from .models import (
    FAULT_EXIT_AFTER_CLAIM,
    FAULT_EXIT_AFTER_COMPLETE,
    FAULT_EXIT_BEFORE_CLAIM,
    FAULT_EXIT_CODES,
)


@dataclass(frozen=True)
class WorkerSettings:
    worker_id: str
    fast_job_seconds: float
    slow_job_seconds: float
    start_delay_seconds: float
    exit_delay_seconds: float
    idle_timeout_seconds: float
    fail_on_start: bool = False


def _send(event_conn: Any, event: str, payload: dict[str, Any]) -> None:
    """Best-effort event delivery; a broken pipe must not kill the worker."""
    try:
        event_conn.send((event, dict(payload)))
    except (BrokenPipeError, OSError, ValueError):
        pass


def worker_main(
    worker_id: str,
    task_conn: Any,
    event_conn: Any,
    settings: WorkerSettings,
) -> None:
    """Entry point executed inside the child process."""
    if settings.fail_on_start:
        _send(
            event_conn,
            "start_failed",
            {"worker_id": worker_id, "error": "simulated startup failure"},
        )
        # A target's return value is ignored by multiprocessing; sys.exit
        # makes the failure visible as a non-zero exit code.
        sys.exit(1)

    if settings.start_delay_seconds > 0:
        time.sleep(settings.start_delay_seconds)

    _send(event_conn, "ready", {"worker_id": worker_id, "pid": os.getpid()})

    exit_reason = "idle_timeout"
    idle_deadline = time.monotonic() + settings.idle_timeout_seconds

    while True:
        remaining = idle_deadline - time.monotonic()
        if remaining <= 0:
            _send(event_conn, "idle_exit", {"worker_id": worker_id, "reason": "idle_timeout"})
            break

        try:
            ready = task_conn.poll(remaining)
        except (OSError, EOFError):
            exit_reason = "queue_closed"
            break
        if not ready:
            _send(event_conn, "idle_exit", {"worker_id": worker_id, "reason": "idle_timeout"})
            break

        try:
            task = task_conn.recv()
        except (OSError, EOFError):
            exit_reason = "queue_closed"
            break

        if task is None:
            # Parent-initiated shutdown: claim nothing further.
            exit_reason = "pool_shutdown"
            _send(event_conn, "stopping", {"worker_id": worker_id, "reason": exit_reason})
            break

        job_id = task["job_id"]
        kind = task["kind"]
        fault = task.get("fault") or None

        # Recovery-verification hook: the subprocess dies at a controlled
        # point, mimicking a CI worker that exits after taking a test job.
        # os._exit skips cleanup so the death is unmistakable; any event
        # already written to the pipe stays buffered for the supervisor.
        if fault == FAULT_EXIT_BEFORE_CLAIM:
            os._exit(FAULT_EXIT_CODES[FAULT_EXIT_BEFORE_CLAIM])

        _send(event_conn, "claimed", {"worker_id": worker_id, "job_id": job_id})

        if fault == FAULT_EXIT_AFTER_CLAIM:
            os._exit(FAULT_EXIT_CODES[FAULT_EXIT_AFTER_CLAIM])

        started = time.monotonic()
        status = "succeeded"
        error = None
        try:
            duration = (
                settings.fast_job_seconds
                if kind == "fast"
                else settings.slow_job_seconds
            )
            time.sleep(max(0.0, duration))
        except Exception as exc:  # pragma: no cover - defensive
            status = "failed"
            error = f"{type(exc).__name__}: {exc}"

        _send(
            event_conn,
            "completed",
            {
                "worker_id": worker_id,
                "job_id": job_id,
                "status": status,
                "error": error,
                "duration_ms": int((time.monotonic() - started) * 1000),
            },
        )

        if fault == FAULT_EXIT_AFTER_COMPLETE:
            # The completion report was handed to the pipe before this exit;
            # the supervisor may only read it during reclamation.
            os._exit(FAULT_EXIT_CODES[FAULT_EXIT_AFTER_COMPLETE])

        # Fresh idle window for a possible next batch.  If a stop message is
        # already queued, the next poll returns immediately.
        idle_deadline = time.monotonic() + settings.idle_timeout_seconds

    # Simulated graceful exit: the slot stays occupied until the parent has
    # reaped the process.
    if settings.exit_delay_seconds > 0:
        time.sleep(settings.exit_delay_seconds)

    _send(event_conn, "exited", {"worker_id": worker_id, "reason": exit_reason})
    try:
        task_conn.close()
        event_conn.close()
    except Exception:  # pragma: no cover - defensive
        pass
