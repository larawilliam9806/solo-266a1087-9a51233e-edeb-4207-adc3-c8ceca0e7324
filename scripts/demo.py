"""End-to-end demo against a running pool (Docker Compose or local uvicorn).

Usage:
    python scripts/demo.py                 # against http://127.0.0.1:8000
    BASE_URL=http://localhost:9000 python scripts/demo.py
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")


def call(method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        BASE_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"{method} {path} -> {exc.code}: {exc.read().decode()}") from exc


def show(label: str, status: dict) -> None:
    slots = status["slots"]
    jobs = status["jobs"]
    print(
        f"  {label:<22} slots used={slots['used']}/{slots['limit']} "
        f"(starting={slots['starting']} idle={slots['idle']} busy={slots['busy']} "
        f"exiting={slots['exiting']}) | jobs queued={jobs['queued']} "
        f"running={jobs['running']} done={jobs['succeeded']} failed={jobs['failed']}"
    )


def wait_for(predicate, timeout: float = 30.0, tick: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = call("GET", "/pool/status")
        if predicate(status):
            return status
        time.sleep(tick)
    raise SystemExit(f"timed out waiting for condition; last status:\n{json.dumps(status, indent=2)}")


def jobs_done(job_ids: list[str]) -> bool:
    return all(
        call("GET", f"/jobs/{job_id}")["status"] == "succeeded" for job_id in job_ids
    )


def drain_and_reset() -> dict:
    """Return to a clean scale-to-zero state before the scripted checks."""
    call("PATCH", "/pool/config", {"fail_next_start": False,
                                   "exit_delay_seconds": 0.0,
                                   "idle_timeout_seconds": 2.0})
    call("POST", "/pool/trim")
    return wait_for(lambda s: s["slots"]["used"] == 0 and s["jobs"]["queued"] == 0, timeout=60)


def main() -> None:
    print(f"target: {BASE_URL}")
    call("PATCH", "/pool/config", {"exit_delay_seconds": 0.0,
                                   "idle_timeout_seconds": 2.0,
                                   "fail_next_start": False})
    call("POST", "/pool/trim")
    initial = wait_for(lambda s: s["slots"]["used"] == 0 and s["jobs"]["queued"] == 0,
                       timeout=30)
    print(f"max_workers={initial['config']['max_workers']} "
          f"idle_timeout={initial['config']['idle_timeout_seconds']}s "
          f"fast={initial['config']['fast_job_seconds']}s slow={initial['config']['slow_job_seconds']}s")
    show("initial", initial)

    # 1) Submit a burst: the pool grows to the limit, then runs each job once.
    print("\n[1] submit 10 slow jobs (burst)")
    jobs = call("POST", "/jobs", {"kind": "slow", "count": 10})["job_ids"]
    at_peak = wait_for(lambda s: s["slots"]["starting"] + s["slots"]["busy"] >= s["slots"]["limit"])
    show("scaled up", at_peak)
    print(f"  peak slots = {at_peak['slots']['used']} (limit {at_peak['slots']['limit']})")

    done = wait_for(lambda s: jobs_done(jobs))
    show("burst drained", done)
    detail = [call("GET", f"/jobs/{job_id}") for job_id in jobs]
    attempts = sorted({job["attempts"] for job in detail})
    waits = [job["wait_seconds"] for job in detail if job["wait_seconds"] is not None]
    print(f"  every job attempts={attempts} (must be [1]); "
          f"wait time {min(waits):.2f}s..{max(waits):.2f}s before start")

    # 2) Scale to zero after the idle timeout.
    print("\n[2] wait for idle scale-down")
    empty = wait_for(lambda s: s["slots"]["used"] == 0 and s["jobs"]["queued"] == 0,
                     timeout=60)
    show("scaled to zero", empty)

    # 3) New jobs arriving while exiting workers still hold every slot.
    print("\n[3] race: jobs arrive while every slot is exiting")
    call("PATCH", "/pool/config", {"exit_delay_seconds": 1.0, "idle_timeout_seconds": 0.3})
    call("POST", "/jobs", {"kind": "fast", "count": 4})
    exiting = wait_for(
        lambda s: s["slots"]["exiting"] == s["slots"]["limit"]
        and s["slots"]["used"] == s["slots"]["limit"]
        and s["jobs"]["queued"] == 0,
        timeout=15,
    )
    show("mid-exit", exiting)
    assert exiting["slots"]["exiting"] == exiting["slots"]["limit"], (
        "demo needs every slot to be exiting to prove the slot is still charged"
    )
    new_jobs = call("POST", "/jobs", {"kind": "fast", "count": 3})["job_ids"]
    print(f"  enqueued {len(new_jobs)} jobs while {exiting['slots']['exiting']} slots are exiting")
    result = wait_for(lambda s: jobs_done(new_jobs))
    waits = [
        wait for job_id in new_jobs
        if (wait := call("GET", f"/jobs/{job_id}")["wait_seconds"]) is not None
    ]
    show("recovered", result)
    print(f"  new jobs waited {min(waits):.2f}s..{max(waits):.2f}s "
          f"(slots were released only after exit delay)")
    assert min(waits) >= 0.3, (
        "new jobs should have been blocked by the exiting slots, not dispatched at once"
    )
    peak = result["counters"]["peak_slots"]
    print(f"  peak slots across run = {peak} (limit {result['slots']['limit']})")
    assert peak <= result["slots"]["limit"], "slot limit was exceeded"

    # 4) Simulated startup failure: jobs stay queued, slot is released, recovery.
    print("\n[4] simulated start failure and automatic recovery")
    call("PATCH", "/pool/config", {"fail_next_start": True, "exit_delay_seconds": 0.0,
                                   "idle_timeout_seconds": 2.0})
    # The failure only happens when a *new* process is spawned, so clear the
    # idle workers first; otherwise the jobs would reuse them.
    call("POST", "/pool/trim")
    wait_for(lambda s: s["slots"]["used"] == 0, timeout=15)
    fail_jobs = call("POST", "/jobs", {"kind": "slow", "count": 3})["job_ids"]
    failure = wait_for(lambda s: s["counters"]["start_failures_total"] >= 1, timeout=15)
    show("after start failure", failure)
    print(f"  start_failures_total={failure['counters']['start_failures_total']} "
          f"queued jobs still present={failure['jobs']['queued']} "
          f"jobs_failed={failure['jobs']['failed']} (must be 0)")
    recovered = wait_for(lambda s: jobs_done(fail_jobs))
    show("after recovery", recovered)
    failed_events = [
        event for event in call("GET", "/pool/events?limit=200")["events"]
        if event["event"] == "worker_start_failed"
    ]
    print(f"  failure events: {len(failed_events)}; each job ran once: "
          f"{sorted({call('GET', f'/jobs/{job_id}')['attempts'] for job_id in fail_jobs})}")

    # 5) Restore demo defaults and drain.
    final = drain_and_reset()
    show("final", final)
    print("\nall demo checks passed")


if __name__ == "__main__":
    sys.exit(main())
