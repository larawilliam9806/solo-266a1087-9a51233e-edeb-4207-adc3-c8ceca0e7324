"""Pool configuration, loaded from environment variables for Docker Compose."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_int(name: str, default: int, minimum: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        return default


def _env_float(name: str, default: float, minimum: float) -> float:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return max(minimum, float(raw))
    except ValueError:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class PoolConfig:
    """Immutable configuration of the execution pool.

    ``start_delay`` / ``exit_delay`` / ``fail_next_start`` can also be changed
    at runtime through the demo endpoints; the values here are the startup
    defaults.
    """

    max_workers: int = 4
    idle_timeout_seconds: float = 2.0
    start_delay_seconds: float = 0.0
    exit_delay_seconds: float = 0.0
    fast_job_seconds: float = 0.2
    slow_job_seconds: float = 1.5
    supervisor_tick_seconds: float = 0.02
    fail_next_start: bool = False
    event_buffer_size: int = 200
    shutdown_timeout_seconds: float = 10.0

    def __post_init__(self) -> None:
        # Clamp the values that would otherwise make the pool unusable.
        object.__setattr__(self, "max_workers", max(1, int(self.max_workers)))
        object.__setattr__(
            self, "idle_timeout_seconds", max(0.05, float(self.idle_timeout_seconds))
        )
        object.__setattr__(
            self, "start_delay_seconds", max(0.0, float(self.start_delay_seconds))
        )
        object.__setattr__(
            self, "exit_delay_seconds", max(0.0, float(self.exit_delay_seconds))
        )
        object.__setattr__(self, "fast_job_seconds", max(0.0, float(self.fast_job_seconds)))
        object.__setattr__(self, "slow_job_seconds", max(0.0, float(self.slow_job_seconds)))
        object.__setattr__(
            self, "supervisor_tick_seconds", max(0.005, float(self.supervisor_tick_seconds))
        )
        object.__setattr__(
            self, "event_buffer_size", max(20, int(self.event_buffer_size))
        )
        object.__setattr__(
            self,
            "shutdown_timeout_seconds",
            max(1.0, float(self.shutdown_timeout_seconds)),
        )

    @classmethod
    def from_env(cls) -> "PoolConfig":
        return cls(
            max_workers=_env_int("MAX_WORKERS", 4, 1),
            idle_timeout_seconds=_env_float("IDLE_TIMEOUT_SECONDS", 2.0, 0.05),
            start_delay_seconds=_env_float("START_DELAY_SECONDS", 0.0, 0.0),
            exit_delay_seconds=_env_float("EXIT_DELAY_SECONDS", 0.0, 0.0),
            fast_job_seconds=_env_float("FAST_JOB_SECONDS", 0.2, 0.0),
            slow_job_seconds=_env_float("SLOW_JOB_SECONDS", 1.5, 0.0),
            supervisor_tick_seconds=_env_float("SUPERVISOR_TICK_SECONDS", 0.02, 0.005),
            fail_next_start=_env_bool("FAIL_NEXT_START", False),
            event_buffer_size=_env_int("EVENT_BUFFER_SIZE", 200, 20),
            shutdown_timeout_seconds=_env_float(
                "SHUTDOWN_TIMEOUT_SECONDS", 10.0, 1.0
            ),
        )
