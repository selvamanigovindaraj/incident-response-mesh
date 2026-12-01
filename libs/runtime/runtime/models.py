from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


def make_thread_id(incident_id: str, graph_name: str) -> str:
    """Build canonical checkpoint thread_id 'incident:{incident_id}:{graph_name}'."""
    inc = incident_id.strip()
    graph = graph_name.strip()
    if not inc or ":" in inc:
        raise ValueError(
            "incident_id must be a non-empty string without ':' characters"
        )
    if not graph or ":" in graph:
        raise ValueError("graph_name must be a non-empty string without ':' characters")
    return f"incident:{inc}:{graph}"


class RunStatus(StrEnum):
    COMPLETED = "completed"
    INTERRUPTED = "interrupted"
    FAILED = "failed"


class ErrorKind(StrEnum):
    RETRYABLE = "retryable"
    TERMINAL = "terminal"
    UNKNOWN = "unknown"


class NodeTiming(BaseModel):
    model_config = ConfigDict(frozen=True)

    node_name: str
    duration_ms: float
    started_at: datetime
    finished_at: datetime


class NodeTokenUsage(BaseModel):
    model_config = ConfigDict(frozen=True)

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0


class TokenUsage(BaseModel):
    model_config = ConfigDict(frozen=True)

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    by_node: dict[str, NodeTokenUsage] = Field(default_factory=dict)


class InterruptInfo(BaseModel):
    model_config = ConfigDict(frozen=True)

    interrupt_id: str | None = None
    value: Any
    resumable: bool = True


class RunError(BaseModel):
    model_config = ConfigDict(frozen=True)

    kind: ErrorKind
    error_type: str
    message: str
    node_name: str | None = None


class RunResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    status: RunStatus
    thread_id: str
    incident_id: str
    graph_name: str
    final_state: dict[str, Any] | None = None
    interrupts: tuple[InterruptInfo, ...] = ()
    node_timings: tuple[NodeTiming, ...] = ()
    token_usage: TokenUsage = Field(default_factory=TokenUsage)
    total_duration_ms: float
    error: RunError | None = None
