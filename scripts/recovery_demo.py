"""Runnable API demo for the worker-exit reclamation contract.

Runs three fault-injection scenarios against a live pool (Docker Compose or a
local uvicorn) and verifies, using the ORIGINAL job ids returned by
``POST /jobs``, that the reclamation flow handles a subprocess that exits
after taking a test job:

  case 1 ``exit_before_claim``
      The worker dies before sending the start confirmation.  The job is
      automatically requeued (same id) and a healthy subprocess runs it to
      success exactly once.  Concurrent normal jobs keep running.

  case 2 ``exit_after_claim``
      The start confirmation was sent but no completion report arrives.
      The job is marked ``failed`` with an explicit "process exited" cause
      and is never auto-rerun (polled again after a quiet wait).

  case 3 ``exit_after_complete``
      The completion report was written to the event pipe just before the
      process exited and may still be unread when the reaper runs.  The
      report is applied at reclamation and the original job succeeds.

Usage:
    # against Docker Compose (from the host):
    docker compose up --build -d pool
    python3 scripts/recovery_demo.py

    # inside the compose network / a container:
    BASE_URL=http://pool:8000 python3 scripts/recovery_demo.py
    docker compose run --rm recovery-demo

    # against a local uvicorn:
    uvicorn app.main:app --port 8000
    python3 scripts/recovery_demo.py
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
TERMINAL = {"succeeded", "failed", "cancelled"}


def call(method: str, path: str, body: dict | None = None, timeout: int = 20) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        BASE_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        raise SystemExit(
            f"{method} {path} -> {exc.code}: {exc.read().decode()}"
        ) from exc


def wait_for_health(timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    last = "not started"
    while time.monotonic() < deadline:
        try:
            call("GET", "/healthz", timeout=3)
            return
        except SystemExit as exc:  # HTTP error wrapped by call()
            last = str(exc)
        except (OSError, urllib.error.URLError) as exc:  # connection not up yet
            last = repr(exc)
        time.sleep(0.5)
    raise SystemExit(f"pool at {BASE_URL} did not become healthy: {last}")


def get_job(job_id: str) -> dict:
    return call("GET", f"/jobs/{job_id}")


def wait_job(job_id: str, timeout: float = 45.0) -> dict:
    """Poll the ORIGINAL job id until it reaches a terminal status."""
    deadline = time.monotonic() + timeout
    last: dict | None = None
    while time.monotonic() < deadline:
        last = get_job(job_id)
        if last["status"] in TERMINAL:
            return last
        time.sleep(0.1)
    raise AssertionError(
        f"job {job_id} did not finish within {timeout}s; last={json.dumps(last)}"
    )


def wait_slots_empty(timeout: float = 25.0) -> dict:
    deadline = time.monotonic() + timeout
    status = None
    while time.monotonic() < deadline:
        status = call("GET", "/pool/status")
        if status["slots"]["used"] == 0 and status["jobs"]["queued"] == 0:
            return status
        time.sleep(0.2)
    return status or call("GET", "/pool/status")


def job_events(job_id: str) -> list[dict]:
    events = call("GET", "/pool/events?limit=200")["events"]
    return [e for e in events if e.get("job_id") == job_id]


def print_trail(job_id: str) -> None:
    trail = job_events(job_id)
    for event in trail:
        detail = {
            k: v
            for k, v in event.items()
            if k not in {"seq", "at", "event", "job_id", "worker_id"}
        }
        worker = f" worker={event.get('worker_id')}" if event.get("worker_id") else ""
        print(f"      event {event['event']}{worker} {json.dumps(detail, ensure_ascii=False)}")


def reset_pool() -> dict:
    call(
        "PATCH",
        "/pool/config",
        {
            "fail_next_start": False,
            "exit_delay_seconds": 0.0,
            "idle_timeout_seconds": 2.0,
        },
    )
    call("POST", "/pool/trim")
    status = wait_slots_empty(timeout=30)
    return status


def main() -> int:
    global BASE_URL
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=BASE_URL, help="Pool base URL")
    args = parser.parse_args()
    BASE_URL = args.base_url.rstrip("/")

    failures: list[str] = []
    print(f"recovery demo target: {BASE_URL}")
    wait_for_health()
    initial = reset_pool()
    print(
        f"max_workers={initial['config']['max_workers']} "
        f"fast={initial['config']['fast_job_seconds']}s "
        f"slow={initial['config']['slow_job_seconds']}s "
        f"tick={initial['config']['supervisor_tick_seconds']}s"
    )

    # ------------------------------------------------------------------
    # Case 1: exit before the start confirmation -> requeue, same id.
    # ------------------------------------------------------------------
    print("\n[case 1] worker exits BEFORE start confirmation")
    submitted = call(
        "POST", "/jobs", {"kind": "fast", "fault": "exit_before_claim"}
    )
    fault_id = submitted["job_ids"][0]
    companions = call("POST", "/jobs", {"kind": "fast", "count": 3})["job_ids"]
    print(f"  fault job id (CI keeps polling this): {fault_id}")
    print(f"  {len(companions)} normal companion jobs submitted concurrently")

    fault_final = wait_job(fault_id)
    companion_final = [wait_job(job_id) for job_id in companions]
    print(f"  fault job final: status={fault_final['status']} "
          f"attempts={fault_final['attempts']}")
    print_trail(fault_id)

    if fault_final["status"] != "succeeded":
        failures.append(f"case1: fault job {fault_id} status={fault_final['status']}")
    if fault_final["attempts"] != 1:
        failures.append(f"case1: fault job attempts={fault_final['attempts']} (want 1)")
    requeued = [e for e in job_events(fault_id) if e["event"] == "job_requeued"]
    if not requeued:
        failures.append("case1: no job_requeued event for the pre-claim exit")
    if not all(j["status"] == "succeeded" and j["attempts"] == 1 for j in companion_final):
        failures.append("case1: concurrent normal jobs did not all succeed once")
    else:
        print("  all 3 concurrent normal jobs succeeded with attempts=1 "
              "(other subprocesses kept taking work)")

    # ------------------------------------------------------------------
    # Case 2: confirmed start, no completion -> failed, no auto-rerun.
    # ------------------------------------------------------------------
    print("\n[case 2] worker exits AFTER start confirmation, no completion report")
    submitted = call(
        "POST", "/jobs", {"kind": "fast", "fault": "exit_after_claim"}
    )
    failed_id = submitted["job_ids"][0]
    print(f"  job id (CI keeps polling this): {failed_id}")
    failed_final = wait_job(failed_id)
    print(f"  job final: status={failed_final['status']} attempts={failed_final['attempts']}")
    print(f"  error: {failed_final.get('error')}")
    print_trail(failed_id)

    if failed_final["status"] != "failed":
        failures.append(f"case2: job {failed_id} status={failed_final['status']} (want failed)")
    if "exited" not in (failed_final.get("error") or "").lower():
        failures.append("case2: error does not state the worker process exited")
    if failed_final["attempts"] != 1:
        failures.append(f"case2: attempts={failed_final['attempts']} (want 1)")
    if not [e for e in job_events(failed_id)
            if e["event"] == "job_failed_worker_exited"]:
        failures.append("case2: no job_failed_worker_exited event")

    time.sleep(2.0)
    rechecked = get_job(failed_id)
    print(f"  after 2s quiet wait: status={rechecked['status']} "
          f"attempts={rechecked['attempts']}")
    if rechecked["status"] != "failed" or rechecked["attempts"] != 1:
        failures.append("case2: failed job was auto-rerun or mutated")

    # ------------------------------------------------------------------
    # Case 3: completion report pending in the pipe at reclamation.
    # ------------------------------------------------------------------
    print("\n[case 3] completion report sent before exit, possibly read at reap")
    submitted = call(
        "POST", "/jobs", {"kind": "fast", "fault": "exit_after_complete"}
    )
    done_id = submitted["job_ids"][0]
    print(f"  job id (CI keeps polling this): {done_id}")
    done_final = wait_job(done_id)
    print(f"  job final: status={done_final['status']} attempts={done_final['attempts']} "
          f"duration_ms={done_final.get('duration_ms')}")
    print_trail(done_id)
    reap_reads = [
        e for e in call("GET", "/pool/events?limit=200")["events"]
        if e["event"] == "worker_events_read_at_reap"
    ]
    if reap_reads:
        print(f"  reaper flushed late events for {len(reap_reads)} dead worker(s); "
              f"latest count={reap_reads[-1].get('count')}")
    else:
        print("  note: the live tick drained the pipe before reaping; the "
              "deterministic pytest case test_completion_report_unread_at_reap_"
              "decides_succeeded proves the reap-time flush path")

    if done_final["status"] != "succeeded":
        failures.append(f"case3: job {done_id} status={done_final['status']} (want succeeded)")
    if done_final["attempts"] != 1:
        failures.append(f"case3: attempts={done_final['attempts']} (want 1)")
    if not done_final.get("duration_ms"):
        failures.append("case3: completion duration was not recorded")

    # ------------------------------------------------------------------
    # Final pool accounting: every slot returned after confirmed exit.
    # ------------------------------------------------------------------
    final_status = wait_slots_empty(timeout=25)
    print("\n[final pool status]")
    print(f"  slots used={final_status['slots']['used']}/"
          f"{final_status['slots']['limit']} "
          f"(starting={final_status['slots']['starting']} "
          f"idle={final_status['slots']['idle']} busy={final_status['slots']['busy']} "
          f"exiting={final_status['slots']['exiting']})")
    print(f"  jobs: {json.dumps(final_status['jobs'])}")
    print(f"  counters: {json.dumps(final_status['counters'])}")
    if final_status["slots"]["used"] != 0:
        failures.append("final: slots were not all released after worker exits")
    if final_status["counters"]["peak_slots"] > final_status["slots"]["limit"]:
        failures.append("final: slot limit was exceeded")

    print("\n" + "=" * 64)
    if failures:
        print("RECOVERY DEMO FAILED:")
        for item in failures:
            print(f"  - {item}")
        return 1
    print("all recovery scenarios passed: requeue-before-claim, "
          "fail-after-claim-no-rerun, completion-honored-at-reap")
    return 0


if __name__ == "__main__":
    sys.exit(main())
