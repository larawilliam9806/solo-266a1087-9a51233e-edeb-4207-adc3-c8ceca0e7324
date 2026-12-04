"""HTTP-level tests using FastAPI's TestClient (in-process)."""

import time

import pytest
from fastapi.testclient import TestClient

from app.config import PoolConfig
from app.main import create_app


@pytest.fixture()
def client():
    config = PoolConfig(
        max_workers=2,
        idle_timeout_seconds=0.5,
        fast_job_seconds=0.05,
        slow_job_seconds=0.3,
        supervisor_tick_seconds=0.02,
    )
    app = create_app(config)
    with TestClient(app) as test_client:
        yield test_client


def wait(client, predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = client.get("/pool/status").json()
        if predicate(status):
            return status
        time.sleep(0.05)
    raise AssertionError("condition not met in time")


def test_health_and_status(client):
    assert client.get("/healthz").json()["slots_limit"] == 2
    status = client.get("/pool/status").json()
    assert status["slots"]["used"] == 0
    assert status["slots"]["limit"] == 2


def test_submit_and_query_job_with_wait_time(client):
    response = client.post("/jobs", json={"kind": "slow", "count": 2})
    assert response.status_code == 202
    body = response.json()
    assert body["accepted"] == 2
    job_id = body["job_ids"][0]

    wait(client, lambda s: s["jobs"]["succeeded"] == 2)
    job = client.get("/jobs/" + job_id).json()
    assert job["status"] == "succeeded"
    assert job["attempts"] == 1
    assert job["wait_seconds"] is not None and job["wait_seconds"] >= 0
    assert job["duration_ms"] >= 250

    listing = client.get("/jobs").json()
    assert listing["count"] == 2
    succeeded = client.get("/jobs", params={"status": "succeeded"}).json()
    assert succeeded["count"] == 2
    assert client.get("/jobs/does-not-exist").status_code == 404


def test_validation_errors(client):
    bad_kind = client.post("/jobs", json={"kind": "medium"})
    assert bad_kind.status_code == 422
    zero = client.post("/jobs", json={"kind": "fast", "count": 0})
    assert zero.status_code == 422


def test_config_patch_and_trim(client):
    patch = client.patch("/pool/config", json={"idle_timeout_seconds": 0.2})
    assert patch.json()["config"]["idle_timeout_seconds"] == 0.2

    client.post("/jobs", json={"kind": "fast", "count": 2})
    wait(client, lambda s: s["jobs"]["succeeded"] == 2 and s["slots"]["idle"] > 0)
    trim = client.post("/pool/trim").json()
    assert trim["asked"] >= 1
    wait(client, lambda s: s["slots"]["used"] == 0)


def test_events_endpoint_reports_lifecycle(client):
    client.post("/jobs", json={"kind": "fast", "count": 2})
    wait(client, lambda s: s["jobs"]["succeeded"] == 2)
    events = client.get("/pool/events", params={"limit": 50}).json()["events"]
    names = {event["event"] for event in events}
    assert {"worker_spawned", "job_dispatched", "job_started", "job_finished"} <= names


def test_slot_limit_is_never_exceeded_over_http(client):
    client.post("/jobs", json={"kind": "slow", "count": 6})
    peak = 0
    for _ in range(60):
        status = client.get("/pool/status").json()
        peak = max(peak, status["slots"]["used"])
        if status["jobs"]["succeeded"] == 6:
            break
        time.sleep(0.05)
    assert peak <= 2
    assert client.get("/pool/status").json()["counters"]["peak_slots"] <= 2
