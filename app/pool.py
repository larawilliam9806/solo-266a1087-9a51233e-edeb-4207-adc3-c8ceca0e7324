"""Elastic execution pool.

The pool owns at most ``max_workers`` child processes.  A slot is occupied
from the moment a process is spawned (``starting``) until the parent has
confirmed the process is dead and reaped it (``exiting`` -> released).
Workers are spawned on demand when jobs queue up and retire after an idle
timeout, so an idle pool shrinks back to zero.

Task claiming is push-based: the parent hands a job to exactly one ready
worker's private queue.  A worker executes each task once and reports the
result on a shared event queue.  A worker told to exit stops claiming tasks
immediately; its slot is only returned after the process is confirmed dead.
"""

from __future__ import annotations

import asyncio
import multiprocessing as mp
import time
from collections import Counter, deque
from typing import Any, Iterable, Optional

from .config import PoolConfig
from .models import (
    EventLog,
    Job,
    JobStatus,
    TERMINAL_JOB_STATUSES,
    VALID_JOB_FAULTS,
    WorkerRecord,
    WorkerState,
    new_job_id,
)
from .worker import WorkerSettings, worker_main

_VALID_KINDS = {"fast", "slow"}


def _normalize_fault(fault: Optional[str]) -> Optional[str]:
    if fault is None or fault == "none":
        return None
    if fault not in VALID_JOB_FAULTS:
        raise ValueError(
            f"unknown fault {fault!r}; expected one of {sorted(VALID_JOB_FAULTS)}"
        )
    return fault


class PoolManager:
    """Async supervisor around a set of OS child processes."""

    def __init__(self, config: PoolConfig) -> None:
        self.config = config
        self._ctx = mp.get_context("spawn")
        self._events = EventLog(config.event_buffer_size)

        self.jobs: dict[str, Job] = {}
        self._pending: deque[str] = deque()
        self.workers: dict[str, WorkerRecord] = {}
        self._worker_seq = 0

        self._runtime = {
            "start_delay_seconds": config.start_delay_seconds,
            "exit_delay_seconds": config.exit_delay_seconds,
            "idle_timeout_seconds": config.idle_timeout_seconds,
            "fail_next_start": config.fail_next_start,
        }

        self._counters: Counter[str] = Counter(
            {
                "spawned_total": 0,
                "start_failures_total": 0,
                "jobs_completed": 0,
                "jobs_failed": 0,
                "peak_slots": 0,
                "jobs_delivered": 0,
            }
        )
        self._supervisor_task: Optional[asyncio.Task] = None
        self._stopping = False
        self._started = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._events.add("pool_started", max_workers=self.config.max_workers)
        self._supervisor_task = asyncio.create_task(
            self._supervise(), name="pool-supervisor"
        )

    async def shutdown(self) -> None:
        if not self._started:
            return
        self._stopping = True
        self._events.add("pool_shutdown_requested", workers=len(self.workers))
        # Every running worker is told to stop claiming new tasks.
        for worker in list(self.workers.values()):
            if worker.state is not WorkerState.EXITING:
                self._request_exit(worker, reason="pool_shutdown")

        deadline = time.monotonic() + self.config.shutdown_timeout_seconds
        while self.workers and time.monotonic() < deadline:
            self._drain_events()
            self._reap_workers()
            await asyncio.sleep(0.02)

        for worker in list(self.workers.values()):
            try:
                worker.proc.terminate()
                worker.proc.join(timeout=1.0)
                if worker.proc.exitcode is None:
                    worker.proc.kill()
                    worker.proc.join(timeout=1.0)
            except Exception:  # pragma: no cover - defensive
                pass
            self._forget_worker(worker, reason="force_terminated")

        if self._supervisor_task is not None:
            self._supervisor_task.cancel()
            try:
                await self._supervisor_task
            except asyncio.CancelledError:
                pass
            except Exception:  # pragma: no cover - defensive
                pass
            self._supervisor_task = None

        self._close_event_queue()
        self._started = False
        self._events.add("pool_stopped")

    def _close_event_queue(self) -> None:
        """Close the parent ends of all worker pipes (called at shutdown)."""
        for worker in list(self.workers.values()):
            self._close_worker_conns(worker)

    @staticmethod
    def _close_worker_conns(worker: WorkerRecord) -> None:
        for conn in (getattr(worker, "task_conn", None), getattr(worker, "event_conn", None)):
            if conn is None:
                continue
            try:
                conn.close()
            except Exception:  # pragma: no cover - defensive
                pass

    # ------------------------------------------------------------------
    # Public API used by the FastAPI routes
    # ------------------------------------------------------------------
    def submit(
        self,
        kind: str,
        payload: Optional[dict] = None,
        count: int = 1,
        fault: Optional[str] = None,
    ) -> list[Job]:
        if kind not in _VALID_KINDS:
            raise ValueError(
                f"unknown job kind {kind!r}; expected one of {sorted(_VALID_KINDS)}"
            )
        fault = _normalize_fault(fault)
        if self._stopping:
            raise RuntimeError("pool is shutting down")
        count = max(1, min(int(count), 500))
        created: list[Job] = []
        for _ in range(count):
            job = Job(
                id=new_job_id(),
                kind=kind,
                payload=dict(payload or {}),
                status=JobStatus.QUEUED,
                created_at=round(time.time(), 4),
                fault=fault,
            )
            self.jobs[job.id] = job
            self._pending.append(job.id)
            created.append(job)
        self._events.add(
            "jobs_enqueued",
            kinds={kind: count},
            pending=len(self._pending),
        )
        return created

    def set_runtime_config(
        self,
        *,
        start_delay_seconds: Optional[float] = None,
        exit_delay_seconds: Optional[float] = None,
        idle_timeout_seconds: Optional[float] = None,
        fail_next_start: Optional[bool] = None,
    ) -> dict:
        """Adjust demo knobs.  Timing knobs apply to workers spawned later."""
        if start_delay_seconds is not None:
            self._runtime["start_delay_seconds"] = max(0.0, float(start_delay_seconds))
        if exit_delay_seconds is not None:
            self._runtime["exit_delay_seconds"] = max(0.0, float(exit_delay_seconds))
        if idle_timeout_seconds is not None:
            self._runtime["idle_timeout_seconds"] = max(0.05, float(idle_timeout_seconds))
        if fail_next_start is not None:
            self._runtime["fail_next_start"] = bool(fail_next_start)
        self._events.add("config_updated", **self.runtime_config())
        return self.runtime_config()

    def runtime_config(self) -> dict:
        return {
            "start_delay_seconds": self._runtime["start_delay_seconds"],
            "exit_delay_seconds": self._runtime["exit_delay_seconds"],
            "idle_timeout_seconds": self._runtime["idle_timeout_seconds"],
            "fail_next_start": self._runtime["fail_next_start"],
        }

    def trim_idle_workers(self) -> int:
        """Ask every currently idle worker to exit right away (early scale-down)."""
        asked = 0
        for worker in self.workers.values():
            if worker.state is WorkerState.IDLE and worker.assigned_job_id is None:
                self._request_exit(worker, reason="manual_trim")
                asked += 1
        if asked:
            self._events.add("idle_trim_requested", workers=asked)
        return asked

    def status(self) -> dict:
        states = Counter(worker.state.value for worker in self.workers.values())
        jobs = Counter(job.status.value for job in self.jobs.values())
        now = time.time()
        pending_ids = list(self._pending)
        return {
            "config": {
                "max_workers": self.config.max_workers,
                "fast_job_seconds": self.config.fast_job_seconds,
                "slow_job_seconds": self.config.slow_job_seconds,
                "supervisor_tick_seconds": self.config.supervisor_tick_seconds,
                **self.runtime_config(),
            },
            "slots": {
                "limit": self.config.max_workers,
                "used": len(self.workers),
                "available": self.config.max_workers - len(self.workers),
                "starting": states.get("starting", 0),
                "idle": states.get("idle", 0),
                "busy": states.get("busy", 0),
                "exiting": states.get("exiting", 0),
            },
            "jobs": {
                "total": len(self.jobs),
                "queued": jobs.get("queued", 0),
                "running": jobs.get("running", 0),
                "succeeded": jobs.get("succeeded", 0),
                "failed": jobs.get("failed", 0),
                "cancelled": jobs.get("cancelled", 0),
                "pending_dispatch": len(pending_ids),
            },
            "counters": dict(self._counters),
            "workers": [worker.to_dict() for worker in self.workers.values()],
            "queue": {
                "pending_ids": pending_ids[:20],
                "oldest_pending_age_seconds": self._oldest_pending_age(now),
            },
            "stopping": self._stopping,
            "server_time": round(now, 4),
        }

    def job_snapshot(self, job: Job, now: Optional[float] = None) -> dict:
        data = job.to_dict()
        if job.status is JobStatus.QUEUED:
            data["queued_for_seconds"] = round(
                max(0.0, (now or time.time()) - job.created_at), 3
            )
        else:
            data["queued_for_seconds"] = None
        return data

    def jobs_snapshot(
        self, status: Optional[str] = None, limit: int = 200
    ) -> list[dict]:
        now = time.time()
        result = []
        for job in self.jobs.values():
            if status is not None and job.status.value != status:
                continue
            result.append(self.job_snapshot(job, now))
        return result[-limit:]

    def get_job(self, job_id: str) -> Optional[Job]:
        return self.jobs.get(job_id)

    def events_snapshot(self, limit: int = 50) -> list[dict]:
        return self._events.snapshot(limit)

    # ------------------------------------------------------------------
    # Supervisor loop
    # ------------------------------------------------------------------
    async def _supervise(self) -> None:
        tick = self.config.supervisor_tick_seconds
        while not self._stopping:
            self._tick()
            await asyncio.sleep(tick)

    def _tick(self) -> None:
        self._drain_events()
        self._reap_workers()
        self._dispatch_pending()
        self._spawn_for_queue()

    def _drain_events(self, limit: int = 1000) -> None:
        """Drain every event currently buffered on every worker pipe.

        Each call reads at most ``limit`` events; a worker with a readable
        event is serviced one message at a time and the scan restarts, so
        FIFO order across workers is not required (each pipe is independent).
        """
        drained = 0
        while drained < limit:
            for candidate in list(self.workers.values()):
                if self._drain_one_event(candidate):
                    drained += 1
                    break
            else:
                # No worker had a readable event.
                return

    def _drain_one_event(self, worker: WorkerRecord) -> bool:
        """Read and handle one buffered event from ``worker``.

        Returns ``True`` when an event was consumed.  A closed/EOF/broken
        pipe yields ``False``; the reaper's final flush and job recovery are
        responsible for the consequences of a dead worker.
        """
        conn = getattr(worker, "event_conn", None)
        if conn is None:
            return False
        try:
            ready = conn.poll()
        except (OSError, EOFError, ValueError):
            return False
        if not ready:
            return False
        try:
            kind, payload = conn.recv()
        except (EOFError, OSError, ValueError):
            # The child closed its end (often right after exiting).  Any
            # earlier messages have already been delivered; the reaper
            # performs one more flush before recovery.
            return False
        self._handle_event(kind, payload)
        return True

    def _flush_worker_events(self, worker: WorkerRecord, limit: int = 1000) -> int:
        """Non-blocking final drain of a worker's event pipe at reclamation.

        Reports the child emitted before exit can still be sitting in the
        pipe when the process is observed dead.  They are authoritative:
        start confirmations move a job to running and completion reports
        settle it, *even if they are only read here*.
        """
        count = 0
        while count < limit and self._drain_one_event(worker):
            count += 1
        if count:
            self._events.add(
                "worker_events_read_at_reap",
                worker_id=worker.worker_id,
                count=count,
            )
        return count

    def _handle_event(self, kind: str, payload: dict[str, Any]) -> None:
        worker_id = payload.get("worker_id")
        worker = self.workers.get(worker_id) if worker_id else None

        if kind == "ready":
            if worker is None:
                return
            worker.ready_at = time.time()
            if worker.state is WorkerState.STARTING:
                worker.state = WorkerState.IDLE
            self._events.add(
                "worker_ready", worker_id=worker_id, pid=payload.get("pid")
            )
            return

        if kind == "start_failed":
            if worker is not None:
                worker.start_failures += 1
                worker.state = WorkerState.FAILED
            self._counters["start_failures_total"] += 1
            self._events.add(
                "worker_start_failed",
                worker_id=worker_id,
                error=payload.get("error"),
                pending_jobs=len(self._pending),
            )
            return

        if kind == "claimed":
            job_id = payload.get("job_id")
            job = self.jobs.get(job_id) if job_id else None
            if worker is not None:
                # The worker may already be EXITING; a task it received before
                # the stop sentinel still runs exactly once.
                if worker.state is not WorkerState.EXITING:
                    worker.state = WorkerState.BUSY
                worker.current_job_id = job_id
                worker.assigned_job_id = job_id
            if job is not None and job.status is JobStatus.QUEUED:
                job.status = JobStatus.RUNNING
                job.started_at = time.time()
                job.claimed_by = worker_id
                job.attempts += 1
                self._events.add(
                    "job_started",
                    job_id=job_id,
                    worker_id=worker_id,
                    wait_seconds=job.wait_seconds,
                )
            return

        if kind == "completed":
            job_id = payload.get("job_id")
            job = self.jobs.get(job_id) if job_id else None
            if worker is not None:
                # An exiting worker stays exiting: it must not receive another
                # task after the in-flight one is reported.
                if worker.state is not WorkerState.EXITING:
                    worker.state = WorkerState.IDLE
                worker.current_job_id = None
                worker.assigned_job_id = None
                worker.last_job_at = time.time()
            if job is not None and job.status not in TERMINAL_JOB_STATUSES:
                job.finished_at = time.time()
                job.duration_ms = payload.get("duration_ms")
                job.status = (
                    JobStatus.SUCCEEDED
                    if payload.get("status") == "succeeded"
                    else JobStatus.FAILED
                )
                job.error = payload.get("error")
                if job.status is JobStatus.SUCCEEDED:
                    self._counters["jobs_completed"] += 1
                else:
                    self._counters["jobs_failed"] += 1
                self._events.add(
                    "job_finished",
                    job_id=job_id,
                    worker_id=worker_id,
                    status=job.status.value,
                    duration_ms=job.duration_ms,
                )
            return

        if kind == "idle_exit":
            if worker is not None and worker.state is WorkerState.IDLE:
                self._request_exit(worker, reason=payload.get("reason", "idle_timeout"))
            return

        if kind == "exited":
            if worker is not None:
                worker.exit_reason = payload.get("reason", worker.exit_reason)
                if worker.state is not WorkerState.EXITING:
                    worker.state = WorkerState.EXITING
            self._events.add(
                "worker_exited", worker_id=worker_id, reason=payload.get("reason")
            )
            return

        if kind == "stopping":
            if worker is not None:
                worker.state = WorkerState.EXITING
                worker.current_job_id = None
                worker.assigned_job_id = None
            return

    # ------------------------------------------------------------------
    # Worker bookkeeping
    # ------------------------------------------------------------------
    def _request_exit(self, workers: Iterable[WorkerRecord] | WorkerRecord, reason: str) -> None:
        """Mark worker(s) as exiting and enqueue the stop sentinel.

        The sentinel goes *behind* any task already handed to the worker, so a
        task that was in flight is still executed exactly once.  Slots are
        released only in ``_forget_worker``, after the process is reaped.
        """
        if isinstance(workers, WorkerRecord):
            workers = [workers]
        sent: list[str] = []
        for worker in list(workers):
            if worker.state is WorkerState.EXITING:
                continue
            worker.state = WorkerState.EXITING
            worker.exiting_at = time.time()
            worker.exit_reason = reason
            # No further task may be dispatched to this worker.
            worker.assigned_job_id = None
            try:
                worker.task_conn.send(None)
            except (BrokenPipeError, OSError, ValueError):
                pass
            sent.append(worker.worker_id)
        if sent:
            self._events.add("worker_exit_requested", workers=sent, reason=reason)

    def _reap_workers(self) -> None:
        for worker in list(self.workers.values()):
            proc = worker.proc
            if proc is None:
                self._forget_worker(worker, reason="missing_process_handle")
                continue
            # Only reclaim a process whose exit the OS has confirmed.
            # is_alive() polls the underlying Popen and reaps the zombie.
            if proc.is_alive():
                continue
            self._forget_worker(worker, reason="reaped")

    def _forget_worker(self, worker: WorkerRecord, reason: str) -> None:
        """Reclaim a confirmed-dead worker and release its slot.

        Order matters for the recovery contract:

        1. Confirm the process is dead (``join(0)`` / exit code).  The slot
           is counted until the worker record is removed below.
        2. Do a final non-blocking read of the event pipe.  Start
           confirmations and completion reports sent before exit are applied
           here if the regular tick drain did not get to them.
        3. Resolve jobs still linked to this worker by status:
           no start confirmation -> requeue under the same job id;
           confirmed start without a completion report -> mark failed
           (process exited), never auto-rerun; terminal jobs are untouched.
        4. Remove the record (slot returned) and close the pipes.  The next
           dispatch/spawn step of the tick can give the freed slot to other
           subprocesses immediately.
        """
        try:
            proc = worker.proc
            exitcode: Optional[int] = None
            if proc is not None:
                proc.join(timeout=0)
                exitcode = proc.exitcode
                if exitcode is None and proc.is_alive():
                    # The process is still running; never release its slot.
                    return
        except Exception as exc:  # pragma: no cover - defensive
            self._events.add(
                "worker_reap_error", worker_id=worker.worker_id, error=str(exc)
            )
            exitcode = getattr(getattr(worker, "proc", None), "exitcode", None)

        # 2) Honor late reports before deciding the fate of unresolved jobs.
        self._flush_worker_events(worker)

        # 3) Contract-driven recovery of jobs linked to this worker.
        self._recover_worker_jobs(worker, exitcode)

        # 4) Release the slot and tear down the transport.
        self.workers.pop(worker.worker_id, None)
        self._close_worker_conns(worker)
        self._events.add(
            "worker_slot_released",
            worker_id=worker.worker_id,
            exitcode=exitcode,
            reason=reason,
            slots_used=len(self.workers),
        )

    def _recover_worker_jobs(
        self, worker: WorkerRecord, exitcode: Optional[int]
    ) -> None:
        """Apply the crash policy to every job claimed by a dead worker.

        The link is ``Job.claimed_by`` (set at dispatch), not the contents
        of the task pipe: the parent never reads task messages back from the
        child, so pipe inspection cannot tell which job the worker held.
        """
        worker_id = worker.worker_id
        for job in list(self.jobs.values()):
            if job.claimed_by != worker_id:
                continue

            if job.status is JobStatus.QUEUED:
                # The 'claimed' (start confirmation) event was never applied
                # (it was absent or only reachable after this flush, and the
                # flush would have flipped the job to RUNNING).  The job has
                # not started in this protocol -> hand it back to the queue
                # under the SAME id so CI keeps querying the original job.
                job.claimed_by = None
                # The fault directive belonged to the dead attempt only;
                # the replacement run must execute the real job.
                job.fault = None
                if job.id not in self._pending:
                    self._pending.appendleft(job.id)
                self._events.add(
                    "job_requeued",
                    job_id=job.id,
                    worker_id=worker_id,
                    reason="start_confirmation_missing",
                    exitcode=exitcode,
                )

            elif job.status is JobStatus.RUNNING:
                # The start confirmation was applied (or flushed above) but
                # no terminal completion report arrived.  The process exited
                # mid-job: mark failed with an explicit cause and do NOT
                # requeue or auto-rerun.
                job.status = JobStatus.FAILED
                job.finished_at = time.time()
                job.error = (
                    f"worker process exited before reporting completion "
                    f"(worker_id={worker_id}, exitcode={exitcode}); "
                    "job was confirmed started and is not auto-retried"
                )
                self._counters["jobs_failed"] += 1
                self._events.add(
                    "job_failed_worker_exited",
                    job_id=job.id,
                    worker_id=worker_id,
                    exitcode=exitcode,
                    error=job.error,
                )

            # SUCCEEDED / FAILED / CANCELLED are terminal: the flushed
            # completion report (or an earlier one) already decided the
            # result, so reclamation must not overwrite it.

    def _dispatch_pending(self) -> None:
        if not self._pending:
            return
        idle = [
            worker
            for worker in self.workers.values()
            if worker.state is WorkerState.IDLE and worker.assigned_job_id is None
        ]
        while idle and self._pending:
            job_id = self._pending.popleft()
            job = self.jobs.get(job_id)
            if job is None or job.status is not JobStatus.QUEUED or job.claimed_by:
                continue
            worker = idle.pop(0)
            worker.assigned_job_id = job_id
            worker.current_job_id = job_id
            job.claimed_by = worker.worker_id
            try:
                worker.task_conn.send(
                    {"job_id": job_id, "kind": job.kind, "fault": job.fault}
                )
            except (BrokenPipeError, OSError, ValueError) as exc:
                worker.assigned_job_id = None
                worker.current_job_id = None
                job.claimed_by = None
                self._pending.appendleft(job_id)
                self._events.add(
                    "dispatch_failed",
                    job_id=job_id,
                    worker_id=worker.worker_id,
                    error=str(exc),
                )
                continue
            self._counters["jobs_delivered"] += 1
            self._events.add(
                "job_dispatched", job_id=job_id, worker_id=worker.worker_id
            )

    def _spawn_for_queue(self) -> None:
        if self._stopping:
            return
        undelivered = sum(
            1
            for job_id in self._pending
            if (job := self.jobs.get(job_id)) is not None
            and job.status is JobStatus.QUEUED
            and job.claimed_by is None
        )
        ready_idle = sum(
            1
            for worker in self.workers.values()
            if worker.state is WorkerState.IDLE and worker.assigned_job_id is None
        )
        needed = undelivered - ready_idle
        # Slots held by starting/exiting workers count against the limit.
        free_slots = self.config.max_workers - len(self.workers)
        for _ in range(max(0, min(needed, free_slots))):
            self._spawn_worker()

    def _spawn_worker(self) -> None:
        if len(self.workers) >= self.config.max_workers:
            return
        self._worker_seq += 1
        worker_id = f"worker-{self._worker_seq}"
        fail_on_start = bool(self._runtime.get("fail_next_start"))
        if fail_on_start:
            # One-shot: consume it so the replacement worker starts normally.
            self._runtime["fail_next_start"] = False
        settings = WorkerSettings(
            worker_id=worker_id,
            fast_job_seconds=self.config.fast_job_seconds,
            slow_job_seconds=self.config.slow_job_seconds,
            start_delay_seconds=self._runtime["start_delay_seconds"],
            exit_delay_seconds=self._runtime["exit_delay_seconds"],
            idle_timeout_seconds=self._runtime["idle_timeout_seconds"],
            fail_on_start=fail_on_start,
        )
        # Full-duplex pipes: the parent uses its end for send/recv, the child
        # the other.  No semaphores (unlike mp.Queue), so nothing to leak.
        parent_task_conn, child_task_conn = self._ctx.Pipe(duplex=True)
        child_event_conn, parent_event_conn = self._ctx.Pipe(duplex=True)
        try:
            proc = self._ctx.Process(
                target=worker_main,
                args=(worker_id, child_task_conn, child_event_conn, settings),
                name=worker_id,
                daemon=True,
            )
            proc.start()
        except Exception as exc:  # pragma: no cover - defensive
            for conn in (parent_task_conn, child_task_conn, child_event_conn, parent_event_conn):
                conn.close()
            self._counters["start_failures_total"] += 1
            self._events.add("worker_spawn_error", worker_id=worker_id, error=str(exc))
            return
        # The parent keeps only its own ends; the child has its own copies.
        child_task_conn.close()
        child_event_conn.close()

        worker = WorkerRecord(
            worker_id=worker_id,
            pid=proc.pid or -1,
            state=WorkerState.STARTING,
            spawned_at=time.time(),
            proc=proc,
            task_conn=parent_task_conn,
            event_conn=parent_event_conn,
            settings=settings,
        )
        self.workers[worker_id] = worker
        self._counters["spawned_total"] += 1
        self._counters["peak_slots"] = max(
            self._counters["peak_slots"], len(self.workers)
        )
        self._events.add(
            "worker_spawned",
            worker_id=worker_id,
            pid=worker.pid,
            slots_used=len(self.workers),
            fail_on_start=fail_on_start,
            start_delay_seconds=settings.start_delay_seconds,
        )

    def _oldest_pending_age(self, now: float) -> Optional[float]:
        jobs = [self.jobs[jid] for jid in self._pending if jid in self.jobs]
        if not jobs:
            return None
        oldest = min(job.created_at for job in jobs)
        return round(max(0.0, now - oldest), 3)
