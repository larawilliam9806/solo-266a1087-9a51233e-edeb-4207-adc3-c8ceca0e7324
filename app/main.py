"""FastAPI application exposing the elastic execution pool."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .config import PoolConfig
from .pool import PoolManager

logger = logging.getLogger("execution_pool")


class SubmitRequest(BaseModel):
    kind: Literal["fast", "slow"] = Field(
        "fast", description="Built-in job kind: fast or slow."
    )
    payload: dict = Field(default_factory=dict, description="Opaque job payload.")
    count: int = Field(1, ge=1, le=500, description="Number of identical jobs to enqueue.")
    fault: Optional[Literal[
        "exit_before_claim",
        "exit_after_claim",
        "exit_after_complete",
    ]] = Field(
        None,
        description=(
            "Recovery-verification injection: make the worker exit at the "
            "chosen point of the first attempt. Omit for normal execution."
        ),
    )


class SubmitResponse(BaseModel):
    accepted: int
    job_ids: list[str]
    max_workers: int


class ConfigPatch(BaseModel):
    start_delay_seconds: Optional[float] = Field(None, ge=0, le=30)
    exit_delay_seconds: Optional[float] = Field(None, ge=0, le=30)
    idle_timeout_seconds: Optional[float] = Field(None, ge=0.05, le=120)
    fail_next_start: Optional[bool] = None


def create_app(config: Optional[PoolConfig] = None) -> FastAPI:
    pool = PoolManager(config or PoolConfig.from_env())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await pool.start()
        logger.info(
            "execution pool started (max_workers=%s)", pool.config.max_workers
        )
        try:
            yield
        finally:
            await pool.shutdown()
            logger.info("execution pool stopped")

    app = FastAPI(
        title="Elastic Execution Pool",
        version="1.0.0",
        description=(
            "Scale-to-zero execution pool with built-in fast/slow demo jobs. "
            "Child processes claim one job at a time; starting and exiting "
            "workers both count against the configured slot limit."
        ),
        lifespan=lifespan,
    )
    app.state.pool = pool

    @app.get("/healthz")
    async def healthz() -> dict:
        return {
            "ok": True,
            "slots_used": len(pool.workers),
            "slots_limit": pool.config.max_workers,
        }

    @app.get("/pool/status")
    async def pool_status() -> dict:
        return pool.status()

    @app.get("/pool/events")
    async def pool_events(limit: int = Query(50, ge=1, le=200)) -> dict:
        return {"events": pool.events_snapshot(limit)}

    @app.post("/jobs", response_model=SubmitResponse, status_code=202)
    async def submit_jobs(request: SubmitRequest) -> SubmitResponse:
        try:
            jobs = pool.submit(
                request.kind,
                request.payload,
                request.count,
                fault=request.fault,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return SubmitResponse(
            accepted=len(jobs),
            job_ids=[job.id for job in jobs],
            max_workers=pool.config.max_workers,
        )

    @app.get("/jobs")
    async def list_jobs(
        status: Optional[str] = Query(
            None,
            description="Filter by queued|running|succeeded|failed|cancelled",
        ),
        limit: int = Query(200, ge=1, le=2000),
    ) -> dict:
        jobs = pool.jobs_snapshot(status=status, limit=limit)
        return {"count": len(jobs), "jobs": jobs}

    @app.get("/jobs/{job_id}")
    async def get_job(job_id: str) -> dict:
        job = pool.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="job not found")
        return pool.job_snapshot(job)

    @app.patch("/pool/config")
    async def patch_config(patch: ConfigPatch) -> dict:
        updated = pool.set_runtime_config(**patch.model_dump(exclude_none=True))
        return {"config": updated}

    @app.post("/pool/trim")
    async def trim_pool() -> dict:
        """Ask idle workers to exit now instead of waiting for the idle timeout."""
        asked = pool.trim_idle_workers()
        return {"asked": asked, "slots_used": len(pool.workers)}

    return app


app = create_app()
