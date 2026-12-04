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
