import asyncio
import time

import pytest

from app.config import PoolConfig
from app.pool import PoolManager


def run(coro):
    return asyncio.run(coro)


async def wait_until(predicate, timeout=10.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return False


def make_pool(**overrides):
    defaults = dict(
        max_workers=3,
        idle_timeout_seconds=1.0,
        fast_job_seconds=0.05,
        slow_job_seconds=0.3,
        supervisor_tick_seconds=0.01,
        event_buffer_size=500,
    )
    defaults.update(overrides)
    return PoolManager(PoolConfig(**defaults))


def test_scales_up_to_limit_and_runs_each_job_once():
    async def scenario():
        pool = make_pool(max_workers=3, slow_job_seconds=0.4)
        await pool.start()
        try:
            started = time.monotonic()
            jobs = pool.submit("slow", count=9)
            assert await wait_until(
                lambda: all(j.status.value == "succeeded" for j in pool.jobs.values()),
                timeout=20,
            )
            elapsed = time.monotonic() - started
            # 9 x 0.4s over 3 slots is >= 1.2s; sequential would be 3.6s.
            assert elapsed < 3.2
            assert pool._counters["peak_slots"] == 3
            assert pool._counters["spawned_total"] == 3
            for job in jobs:
                assert job.status.value == "succeeded"
                assert job.attempts == 1
                assert job.duration_ms >= 350
                assert job.wait_seconds is not None
            spawned = [
                e["slots_used"]
                for e in pool.events_snapshot(500)
                if e["event"] == "worker_spawned"
            ]
            assert max(spawned) <= 3
            assert pool.status()["slots"]["used"] <= 3
        finally:
            await pool.shutdown()

    run(scenario())


def test_idle_pool_scales_to_zero():
    async def scenario():
        pool = make_pool(idle_timeout_seconds=0.4)
        await pool.start()
        try:
            pool.submit("fast", count=3)
            assert await wait_until(lambda: pool._counters["jobs_completed"] == 3)
            assert len(pool.workers) > 0
            assert await wait_until(lambda: len(pool.workers) == 0, timeout=5)
            assert pool.status()["slots"]["used"] == 0
        finally:
            await pool.shutdown()

    run(scenario())


def test_manual_trim_stops_idle_workers_early():
    async def scenario():
        pool = make_pool(idle_timeout_seconds=5.0)
        await pool.start()
        try:
            pool.submit("fast", count=2)
            assert await wait_until(
                lambda: pool._counters["jobs_completed"] == 2
                and all(w.state.value == "idle" for w in pool.workers.values())
                and pool.workers
            )
            assert pool.trim_idle_workers() >= 1
            assert await wait_until(lambda: len(pool.workers) == 0, timeout=3)
        finally:
            await pool.shutdown()

    run(scenario())


def test_starting_workers_hold_slots():
    async def scenario():
        pool = make_pool(
            max_workers=2,
            start_delay_seconds=0.8,
            slow_job_seconds=0.5,
        )
        await pool.start()
        try:
            pool.submit("slow", count=4)
            await asyncio.sleep(0.3)
            status = pool.status()
            assert status["slots"]["used"] == 2
            assert status["slots"]["starting"] == 2
            assert status["jobs"]["queued"] >= 2
            # No extra process is created while the two slots are starting.
            assert len(pool.workers) == 2
            assert await wait_until(
                lambda: pool._counters["jobs_completed"] == 4, timeout=20
            )
            assert pool._counters["peak_slots"] <= 2
        finally:
            await pool.shutdown()

    run(scenario())


def test_exiting_workers_hold_slots_and_new_jobs_wait_then_run():
    async def scenario():
        pool = make_pool(
            max_workers=2,
            idle_timeout_seconds=0.4,
            exit_delay_seconds=0.8,
        )
        await pool.start()
        try:
            pool.submit("slow", count=2)
            assert await wait_until(
                lambda: pool._counters["jobs_completed"] == 2, timeout=10
            )
            assert await wait_until(
                lambda: sum(
                    1 for w in pool.workers.values() if w.state.value == "exiting"
                )
                == 2,
                timeout=5,
            )
            # Both slots are still occupied by processes on their way out.
            assert pool.status()["slots"]["used"] == 2
            assert pool.status()["slots"]["available"] == 0

            jobs = pool.submit("fast", count=2)
            assert pool.status()["slots"]["used"] == 2  # never overshoots
            assert await wait_until(
                lambda: all(j.status.value == "succeeded" for j in jobs),
                timeout=10,
            )
            # The new jobs could not start until the exiting slot was released,
            # so they waited at least the exit delay.
            for job in jobs:
                assert job.wait_seconds >= 0.8
            spawned = [
                e["slots_used"]
                for e in pool.events_snapshot(500)
                if e["event"] == "worker_spawned"
            ]
            assert max(spawned) <= 2
        finally:
            await pool.shutdown()

    run(scenario())


def test_simulated_start_failure_keeps_jobs_and_recovers():
    async def scenario():
        pool = make_pool(max_workers=2, fail_next_start=True)
        await pool.start()
        try:
            jobs = pool.submit("slow", count=2)
            assert await wait_until(
                lambda: pool._counters["start_failures_total"] == 1, timeout=5
            )
            failure = [
                e for e in pool.events_snapshot(500)
                if e["event"] == "worker_start_failed"
            ][0]
            # The queued jobs are preserved when a worker fails to start; the
            # other healthy worker may already be picking them up, though.
            assert failure["pending_jobs"] >= 1
            assert not any(j.status.value == "failed" for j in jobs)
            assert not any(j.attempts > 1 for j in jobs)
            assert await wait_until(
                lambda: all(j.status.value == "succeeded" for j in jobs), timeout=10
            )
            # Failure is one-shot and the replacement worker runs the jobs.
            assert pool._counters["start_failures_total"] == 1
            assert pool.runtime_config()["fail_next_start"] is False
            for job in jobs:
                assert job.attempts == 1
            released = [
                e for e in pool.events_snapshot(500)
                if e["event"] == "worker_slot_released" and e.get("exitcode") == 1
            ]
            assert released, "failed worker must be reaped with a non-zero exit code"
            assert pool._counters["jobs_failed"] == 0
        finally:
            await pool.shutdown()

    run(scenario())


def test_wait_time_is_measured_before_start():
    async def scenario():
        pool = make_pool(max_workers=1, slow_job_seconds=0.3)
        await pool.start()
        try:
            jobs = pool.submit("slow", count=2)
            assert await wait_until(
                lambda: all(j.status.value == "succeeded" for j in jobs), timeout=10
            )
            first, second = jobs
            assert first.wait_seconds < second.wait_seconds
            assert second.wait_seconds >= 0.25
        finally:
            await pool.shutdown()

    run(scenario())


def test_shutdown_reaps_all_processes():
    async def scenario():
        pool = make_pool(max_workers=2)
        await pool.start()
        pool.submit("fast", count=4)
        await asyncio.sleep(0.2)
        pids = [w.pid for w in pool.workers.values()]
        await pool.shutdown()
        assert pool.workers == {}
        assert pool._started is False
        for pid in pids:
            assert not _pid_alive(pid)

    run(scenario())


def _pid_alive(pid):
    import os

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # pragma: no cover
        return True
    return True


def test_rejects_unknown_job_kind():
    async def scenario():
        pool = make_pool()
        await pool.start()
        try:
            with pytest.raises(ValueError):
                pool.submit("nope", count=1)
        finally:
            await pool.shutdown()

    run(scenario())


# ---------------------------------------------------------------------------
# Reclamation / crash-recovery contract
#
# The tests below drive the pool with the real spawned worker processes and
# the per-job fault injections (app.worker honours ``task["fault"]``).
# The deterministic cases deliberately do NOT run the supervisor task: they
# pump only the steps under test so a report left in the pipe is guaranteed
# to be read first by the reaper's final flush.
# ---------------------------------------------------------------------------


async def spawn_ready_worker(pool):
    """Spawn for the queued job and pump events until the worker is idle."""
    pool._spawn_for_queue()
    assert pool.workers, "expected a worker process to be spawned"
    worker = next(iter(pool.workers.values()))
    deadline = time.monotonic() + 8.0
    while time.monotonic() < deadline:
        pool._drain_events()
        if worker.state.value == "idle":
            return worker
        await asyncio.sleep(0.01)
    raise AssertionError("worker never announced ready")


async def wait_process_dead(worker, timeout=8.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not worker.proc.is_alive():
            # Make sure the exit code is reaped and visible.
            worker.proc.join(timeout=0.5)
            return
        await asyncio.sleep(0.01)
    raise AssertionError("faulted worker process did not exit")


def events_for(pool, event_name=None, job_id=None):
    result = []
    for event in pool.events_snapshot(1000):
        if event_name is not None and event["event"] != event_name:
            continue
        if job_id is not None and event.get("job_id") != job_id:
            continue
        result.append(event)
    return result


def test_exit_before_start_confirmation_requeues_same_job():
    async def scenario():
        pool = make_pool(max_workers=2, fast_job_seconds=0.02)
        try:
            job = pool.submit("fast", fault="exit_before_claim")[0]

            worker = await spawn_ready_worker(pool)
            pool._dispatch_pending()
            assert worker.assigned_job_id == job.id

            await wait_process_dead(worker)
            # No event drain between dispatch and reclamation: the worker
            # never sent a start confirmation.
            pool._reap_workers()

            # No start confirmation -> automatic requeue under the SAME id.
            assert pool.get_job(job.id) is job
            assert job.status.value == "queued"
            assert job.claimed_by is None
            assert job.id in pool._pending
            # The injection is consumed by the dead attempt; the retry runs
            # the real job instead of crashing again.
            assert job.fault is None
            assert pool.workers == {}
            requeued = events_for(pool, "job_requeued", job.id)
            assert requeued and requeued[0]["reason"] == "start_confirmation_missing"
            assert requeued[0]["exitcode"] == 21
            released = events_for(pool, "worker_slot_released", )
            assert any(e["worker_id"] == worker.worker_id and e["exitcode"] == 21
                       for e in released)

            # The live supervisor picks the requeued job up with a healthy
            # replacement subprocess; CI keeps polling the original job id.
            await pool.start()
            assert await wait_until(
                lambda: job.status.value == "succeeded", timeout=15
            )
            assert job.attempts == 1  # only the confirmed run counts
            assert job.claimed_by is not None
            assert pool._counters["jobs_failed"] == 0
            assert pool._counters["peak_slots"] <= 2
        finally:
            await pool.shutdown()

    run(scenario())


def test_exit_after_claim_already_drained_marks_failed_no_rerun():
    async def scenario():
        pool = make_pool(max_workers=2, fast_job_seconds=0.02)
        try:
            job = pool.submit("fast", fault="exit_after_claim")[0]

            worker = await spawn_ready_worker(pool)
            pool._dispatch_pending()
            await wait_process_dead(worker)

            # The regular tick drain already applied the start confirmation.
            pool._drain_events()
            assert job.status.value == "running"
            assert job.attempts == 1

            pool._reap_workers()

            # Confirmed start, no completion report -> failed with cause,
            # and the job is never requeued / auto-rerun.
            assert job.status.value == "failed"
            assert job.attempts == 1
            assert job.id not in pool._pending
            assert "exited" in (job.error or "").lower()
            assert "22" in (job.error or "")
            assert pool.workers == {}
            failed_events = events_for(pool, "job_failed_worker_exited", job.id)
            assert len(failed_events) == 1
            assert failed_events[0]["exitcode"] == 22

            # Give the live supervisor a chance to (incorrectly) retry.
            await pool.start()
            await asyncio.sleep(0.5)
            assert job.status.value == "failed"
            assert job.attempts == 1
            assert pool._counters["jobs_failed"] == 1
            assert job.id not in pool._pending
        finally:
            await pool.shutdown()

    run(scenario())


def test_start_confirmation_still_buffered_at_reap_is_applied():
    async def scenario():
        pool = make_pool(max_workers=2, fast_job_seconds=0.02)
        try:
            job = pool.submit("fast", fault="exit_after_claim")[0]

            worker = await spawn_ready_worker(pool)
            pool._dispatch_pending()
            await wait_process_dead(worker)

            # The 'claimed' confirmation has NOT been read yet.
            assert worker.event_conn.poll() is True

            pool._reap_workers()

            # The reap-time flush applies the late confirmation and then
            # the running-job policy marks the job failed.
            assert job.status.value == "failed"
            assert job.attempts == 1
            assert "exited" in (job.error or "").lower()
            assert events_for(pool, "worker_events_read_at_reap")
            assert events_for(pool, "job_failed_worker_exited", job.id)
            assert pool.workers == {}
        finally:
            await pool.shutdown()

    run(scenario())


def test_completion_report_unread_at_reap_decides_succeeded():
    async def scenario():
        pool = make_pool(max_workers=2, fast_job_seconds=0.05)
        try:
            job = pool.submit("fast", fault="exit_after_complete")[0]

            worker = await spawn_ready_worker(pool)
            pool._dispatch_pending()
            await wait_process_dead(worker)

            # Both the start confirmation and the completion report are still
            # waiting in the event pipe when reclamation begins.
            assert worker.event_conn.poll() is True

            pool._reap_workers()

            # The completion report sent before exit wins: the original job
            # is settled as succeeded with its measured duration.
            assert job.status.value == "succeeded"
            assert job.attempts == 1
            assert job.error is None
            assert job.duration_ms is not None and job.duration_ms >= 30
            assert pool.workers == {}

            finished = events_for(pool, "job_finished", job.id)
            assert len(finished) == 1
            assert finished[0]["status"] == "succeeded"
            flush = events_for(pool, "worker_events_read_at_reap")
            assert flush and flush[-1]["worker_id"] == worker.worker_id
            assert flush[-1]["count"] >= 2  # claimed + completed
            released = events_for(pool, "worker_slot_released")
            assert any(
                e["worker_id"] == worker.worker_id and e["exitcode"] == 23
                for e in released
            )
            assert pool._counters["jobs_failed"] == 0
            assert pool._counters["jobs_completed"] == 1
        finally:
            await pool.shutdown()

    run(scenario())


def test_supervisor_loop_handles_all_exit_points_and_other_jobs_continue():
    async def scenario():
        pool = make_pool(max_workers=3, fast_job_seconds=0.05)
        await pool.start()
        try:
            before_claim = pool.submit("fast", fault="exit_before_claim")[0]
            after_claim = pool.submit("fast", fault="exit_after_claim")[0]
            after_complete = pool.submit("fast", fault="exit_after_complete")[0]
            normal_jobs = pool.submit("fast", count=2)

            assert await wait_until(
                lambda: before_claim.status.value == "succeeded", timeout=20
            )
            assert await wait_until(
                lambda: after_claim.status.value == "failed", timeout=20
            )
            assert await wait_until(
                lambda: after_complete.status.value == "succeeded", timeout=20
            )
            assert await wait_until(
                lambda: all(j.status.value == "succeeded" for j in normal_jobs),
                timeout=20,
            )

            # The confirmed-start job stays failed and is never rerun.
            await asyncio.sleep(0.5)
            assert after_claim.status.value == "failed"
            assert after_claim.attempts == 1
            assert "exited" in (after_claim.error or "").lower()

            # Every other job ran exactly once under its original id.
            assert before_claim.attempts == 1
            assert before_claim.status.value == "succeeded"
            assert after_complete.attempts == 1
            for job in normal_jobs:
                assert job.status.value == "succeeded"
                assert job.attempts == 1

            assert pool._counters["jobs_failed"] == 1
            assert pool._counters["jobs_completed"] == 4
            assert pool._counters["peak_slots"] <= 3

            events = pool.events_snapshot(1000)
            assert any(
                e["event"] == "job_requeued" and e["job_id"] == before_claim.id
                for e in events
            )
            assert any(
                e["event"] == "job_failed_worker_exited"
                and e["job_id"] == after_claim.id
                for e in events
            )
            # Slots are returned only after confirmed exit; the pool drains
            # back to zero via the idle timeout.
            assert await wait_until(lambda: len(pool.workers) == 0, timeout=10)
            assert pool.status()["slots"]["used"] == 0
        finally:
            await pool.shutdown()

    run(scenario())


def test_submit_rejects_unknown_recovery_fault():
    pool = make_pool()
    with pytest.raises(ValueError):
        pool.submit("fast", fault="does-not-exist")
