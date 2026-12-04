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

## Run with Docker Compose

```bash
docker compose up --build -d
curl -s localhost:8000/pool/status | jq
python3 scripts/demo.py          # full scripted demo, exits non-zero on failure
docker compose down
```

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
shutdown reaping). `tests/test_api.py` covers the HTTP surface via `TestClient`.

## Design notes

- **Slot accounting.** A slot is reserved at `Process.start()` and released
  only after `exitcode` is observed, so a worker counts against the limit while
  it boots and while it shuts down. `_spawn_for_queue` uses
  `limit - len(workers)` as the free-slot count and never overshoots.
- **Exactly-once dispatch.** The supervisor pushes a job to exactly one
  worker's queue and marks `claimed_by`; a worker never pulls from a shared
  queue, so no two workers can take the same job. If a process dies unexpectedly
  while holding an undelivered queued task, it is requeued on reap.
- **Graceful exit.** The stop sentinel is FIFO behind any in-flight task, so
  a worker told to exit finishes what it already claimed and then claims nothing
  more. The parent never dispatches to an `EXITING` worker.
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
  per-worker pipes drained by the supervisor tick.

## Known limitations / next steps

- Job state is in memory: restarting the API loses history (no persistence).
- No cancellation endpoint, no retries with backoff, no per-kind priority.
- `slow` / `fast` are fixed-duration sleeps; real workloads would need a
  pluggable executor.
- Docker image build was not executed here because no Docker daemon is
  available in this environment; the Compose file was validated structurally
  and all scenarios were verified against a local uvicorn run.
- Single supervisor instance; the child queue protocol is not multi-host.
