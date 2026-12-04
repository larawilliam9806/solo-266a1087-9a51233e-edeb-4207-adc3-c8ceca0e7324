# Elastic execution pool (FastAPI)

A scale-to-zero execution pool. The FastAPI process is the supervisor; built-in
`fast` / `slow` test jobs are executed by OS child processes that claim one job
at a time. Starting **and** exiting workers both count against the configured
slot limit (`MAX_WORKERS`).

## Features

| Requirement | Where |
|---|---|
| Auto-add processes when jobs queue | `PoolManager._spawn_for_queue` |
| Scale to zero when idle | idle timeout in `app/worker.py`, slot released on reap |
| Built-in fast/slow jobs, each run exactly once | `POST /jobs`, push dispatch to per-worker queue, `attempts` in job view |
| Starting and exiting processes hold slots | `WorkerState.STARTING` / `EXITING`, slot released only in `_forget_worker` after the OS process is gone |
| Idle worker may exit early or wait for a next batch (up to the idle timeout) | worker idle loop; early exit via `POST /pool/trim` |
| Exit stops claiming; slot returned only after confirmed exit | stop sentinel; UI state `exiting` until reaped |
| Delayed start/exit, one-shot simulated start failure | `START_DELAY_SECONDS` / `EXIT_DELAY_SECONDS`, `PATCH /pool/config`, `FAIL_NEXT_START` |
| Failed start keeps queued jobs, frees slot, respawns | `worker_start_failed` -> reap -> `_spawn_for_queue` |
| Queries: job status, wait time before start, current slot usage | `GET /jobs`, `GET /jobs/{id}`, `GET /pool/status` |
| Docker Compose + directly callable API demo | `docker-compose.yml`, `scripts/demo.py` |
| Crash reclamation: late `claimed`/`completed` drained at reap; no-claim jobs requeue (same id); claimed-without-result jobs fail once; slot released only after confirmed exit | `PoolManager._forget_worker` / `_flush_worker_events` / `_recover_worker_jobs` |
| Three-point exit injection + recovery API demo | `POST /jobs` `fault` field, `scripts/recovery_demo.py`, Compose `recovery-demo` service |

## Run with Docker Compose

```bash
docker compose up --build -d pool
curl -s localhost:8000/pool/status | jq
python3 scripts/demo.py            # full scripted demo, exits non-zero on failure
python3 scripts/recovery_demo.py   # three exit-point recovery verification
docker compose run --rm recovery-demo   # same recovery demo inside Compose
docker compose down
```

`docker compose up --build -d` (without a service name) also starts the
one-shot `recovery-demo` service, which runs the recovery verification against
`http://pool:8000` and exits; read its result with
`docker compose logs recovery-demo`.

Environment overrides (see `docker-compose.yml`):

| Variable | Default | Meaning |
|---|---|---|
| `MAX_WORKERS` | 4 | Hard slot limit (starting + idle + busy + exiting) |
| `IDLE_TIMEOUT_SECONDS` | 2.0 | How long an idle worker may wait for the next batch |
| `FAST_JOB_SECONDS` / `SLOW_JOB_SECONDS` | 0.2 / 1.5 | Built-in job durations |
| `START_DELAY_SECONDS` / `EXIT_DELAY_SECONDS` | 0.0 | Simulated process start/exit delay |
| `FAIL_NEXT_START` | false | The next spawned worker fails to start (one-shot) |

Run without Docker:

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --port 8000
```

## Crash recovery and reclamation contract

The supervisor is the CI coordinator: a child subprocess takes a test job,
sends a **start confirmation** (`claimed`) before running it and a
**completion report** (`completed`) afterwards. If the subprocess exits after
taking the job, the reclamation flow (`_reap_workers` → `_forget_worker`)
enforces one contract, and the CI keeps querying the **original job id**
returned by `POST /jobs`:

1. **Reports sent before exit are authoritative even if read only at reap.**
   Before deciding a job's fate, the reaper does a final non-blocking drain
   of the dead worker's event pipe (`_flush_worker_events`). A late
   `claimed` moves the job to `running`; a late `completed` settles it as
   `succeeded`/`failed` with its duration. Terminal jobs are never overwritten
   by recovery.
2. **No start confirmation → automatic requeue.** A job still `queued` with
   `claimed_by` pointing at the dead worker (the `claimed` event was never
   applied) is returned to the front of `_pending` under the same id, its
   stale claimant is cleared, and another subprocess runs it. The fault
   directive attached to the dead attempt is cleared so the retry is normal.
   Event: `job_requeued` (`reason=start_confirmation_missing`).
3. **Confirmed start without a completion report → failed, no rerun.** A job
   in `running` linked to the dead worker is marked `failed` with
   `error="worker process exited before reporting completion (worker_id=...,
   exitcode=...); ... not auto-retried"` and counted in `jobs_failed`. It is
   never requeued or retried automatically. Event:
   `job_failed_worker_exited`.
4. **Slots are returned only after confirmed exit.** The reaper skips workers
   whose `proc.is_alive()` is true; the worker record (which counts as one
   slot in `slots.used`) is removed only after `join(0)`/exit code is
   observed and the recovery above has run. The same tick then dispatches
   requeued work to other idle workers and spawns replacements into the freed
   slots — other subprocesses keep claiming jobs throughout.

The defect this fixes: previously the reaper never flushed the event pipe,
and its orphan scan read the **task** pipe (parent→child, which the child
never writes) instead of the job records. An exit in the drain→reap window
stranded the `claimed`/`completed` reports, leaving jobs forever `queued`
(with a stale `claimed_by` that hid them from dispatch and spawn accounting)
or forever `running`.

### Recovery verification demo (three exit points)

`POST /jobs` accepts an optional `fault` injection for the first attempt of
each job (`exit_before_claim` / `exit_after_claim` / `exit_after_complete`;
the worker calls `os._exit` with codes 21/22/23 at the chosen point). The
runnable demo exercises all three over HTTP and verifies outcomes by polling
the original ids:

```bash
# With Docker Compose (builds the image, starts the API):
docker compose up --build -d pool
python3 scripts/recovery_demo.py          # from the host (stdlib only)

# Or run the demo as a one-shot Compose service on the compose network:
docker compose run --rm recovery-demo

# Against a local uvicorn:
uvicorn app.main:app --port 8000 &
python3 scripts/recovery_demo.py
# BASE_URL=http://localhost:8000 python3 scripts/recovery_demo.py \
#   --base-url http://127.0.0.1:8000
```

Expected result: case 1 job ends `succeeded` with `attempts=1` and a
`job_requeued` event (plus 3 concurrent normal jobs all succeed); case 2 job
ends `failed` with an explicit process-exit error and stays `failed` after a
2 s quiet wait (`attempts=1`); case 3 job ends `succeeded` with its duration
(the deterministic pytest
`test_completion_report_unread_at_reap_decides_succeeded` proves the report is
still unread in the pipe when the reaper drains it). The script exits non-zero
on any violated expectation. A Chinese write-up of the fix and measured
results is in [`RECOVERY_REPORT.md`](RECOVERY_REPORT.md).

## API demo (copy/paste)

```bash
# Enqueue 8 slow jobs; the pool grows to MAX_WORKERS and drains them once each.
curl -s -X POST localhost:8000/jobs \
  -H 'content-type: application/json' -d '{"kind":"slow","count":8}' | jq

# Slot usage, worker states (starting/idle/busy/exiting) and job counters.
curl -s localhost:8000/pool/status | jq '{slots, jobs, counters, workers}'

# Per-job view: status, attempts, wait_seconds before start, duration_ms.
curl -s localhost:8000/jobs | jq '.jobs[] | {id,status,attempts,wait_seconds}'

# Query a single job.
curl -s localhost:8000/jobs/<job_id> | jq

# Let workers exit early instead of waiting out the idle timeout.
curl -s -X POST localhost:8000/pool/trim | jq

# Make the next worker start fail (jobs stay queued; recovery is automatic).
curl -s -X PATCH localhost:8000/pool/config \
  -H 'content-type: application/json' -d '{"fail_next_start":true}' | jq
curl -s -X POST localhost:8000/jobs \
  -H 'content-type: application/json' -d '{"kind":"slow","count":3}' | jq
curl -s 'localhost:8000/pool/events?limit=50' | jq '.events[] | select(.event=="worker_start_failed")'

# Scale-down race: set an exit delay, drain to idle, then enqueue while exiting.
curl -s -X PATCH localhost:8000/pool/config \
  -H 'content-type: application/json' -d '{"exit_delay_seconds":1.0,"idle_timeout_seconds":0.3}' | jq
```

Interactive docs: <http://localhost:8000/docs>

## Tests

```bash
pip install pytest httpx
python -m pytest tests -q
```

`tests/test_pool.py` drives the pool with real child processes (slot limits,
scale-to-zero, trim, starting/exiting slots, start-failure recovery, wait time,
shutdown reaping, and the three exit-point recovery contract — including
deterministic tests that leave a report unread in the pipe until reaping).
`tests/test_api.py` covers the HTTP surface via `TestClient`, including the
`fault` recovery scenarios over HTTP. The suite currently has 22 tests.

## Design notes

- **Slot accounting.** A slot is reserved at `Process.start()` and released
  only after `exitcode` is observed, so a worker counts against the limit while
  it boots and while it shuts down. `_spawn_for_queue` uses
  `limit - len(workers)` as the free-slot count and never overshoots.
- **Exactly-once dispatch.** The supervisor pushes a job to exactly one
  worker's queue and marks `claimed_by`; a worker never pulls from a shared
  queue, so no two workers can take the same job. If a process dies
  unexpectedly, reclamation first flushes its event pipe and then resolves
  the linked jobs by status: unconfirmed jobs are requeued on the same id,
  confirmed-but-unfinished jobs are failed once (see the recovery contract
  above).
- **Graceful exit.** The stop sentinel is FIFO behind any in-flight task, so
  a worker told to exit finishes what it already claimed and then claims nothing
  more. The parent never dispatches to an `EXITING` worker.
- **Reclamation ordering.** Each tick drains events, reaps confirmed-dead
  workers (final event flush → job policy → slot release), dispatches pending
  work and then spawns into free slots, so a freed slot is usable by other
  workers within the same tick.
- **Transport.** Each worker has two parent/child `multiprocessing.Pipe`s
  (tasks down, events up) rather than a shared `mp.Queue`. Pipes use only file
  descriptors; `mp.Queue` registers named semaphores with the resource tracker,
  which can be reported as leaked if a queue is closed during interpreter
  shutdown.
- **Start failures.** The simulated failure exits with a non-zero code, which
  the supervisor observes on reap; the queued job is untouched and the freed
  slot triggers a normal respawn.
- **Concurrency.** All pool state is mutated on the asyncio event loop (route
  handlers are `async`), so no locks are needed; child events arrive through
  per-worker pipes drained by the supervisor tick and by the reap-time flush.

## Known limitations / next steps

- Job state is in memory: restarting the API loses history (no persistence).
- No cancellation endpoint, no retries with backoff, no per-kind priority.
- `slow` / `fast` are fixed-duration sleeps; real workloads would need a
  pluggable executor.
- The `fault` request field and `scripts/recovery_demo.py` are recovery
  verification hooks (controlled `os._exit` at three points), not production
  job features; they are harmless for normal jobs (fault omitted).
- In the delivery sandbox there is no Docker engine and the account is
  unprivileged, so `docker compose build/up` was not executed there. The
  Compose file was rendered and validated with Docker Compose v2.32.4
  (`docker compose config`), the Dockerfile installs the same pinned
  requirements that were installed and tested locally, and both
  `scripts/demo.py` and `scripts/recovery_demo.py` were run against a local
  `uvicorn app.main:app` started with the same environment variables the
  Compose service sets. See `RECOVERY_REPORT.md` for the measured results.
- Single supervisor instance; the child queue protocol is not multi-host.
