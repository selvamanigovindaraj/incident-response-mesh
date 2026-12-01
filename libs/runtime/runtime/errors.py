from __future__ import annotations

import psycopg
import psycopg_pool
from langgraph.errors import GraphRecursionError
from pydantic import ValidationError

from runtime.models import ErrorKind


class RuntimeExecutionError(RuntimeError):
    """Base error for agent runtime failures."""


class RetryableRuntimeError(RuntimeExecutionError):
    """Explicitly transient failure eligible for retry."""


class TerminalRuntimeError(RuntimeExecutionError):
    """Non-retryable failure that should stop execution immediately."""


class GraphNotFoundError(TerminalRuntimeError):
    """Raised when a requested graph name is not present in GraphRegistry."""


class InvalidGraphFactoryError(TerminalRuntimeError):
    """Raised when a configured graph factory import spec cannot be loaded."""


_TERMINAL_EXCEPTIONS: tuple[type[BaseException], ...] = (
    TerminalRuntimeError,
    ValueError,
    TypeError,
    KeyError,
    ValidationError,
    GraphRecursionError,
)

_RETRYABLE_EXCEPTIONS: tuple[type[BaseException], ...] = (
    RetryableRuntimeError,
    TimeoutError,
    ConnectionError,
    psycopg.OperationalError,
    psycopg.InterfaceError,
    psycopg_pool.PoolTimeout,
)


def classify_error(exc: BaseException) -> ErrorKind:
    """Classify an execution exception as terminal, retryable, or unknown."""
    if isinstance(exc, _TERMINAL_EXCEPTIONS):
        return ErrorKind.TERMINAL
    if isinstance(exc, _RETRYABLE_EXCEPTIONS):
        return ErrorKind.RETRYABLE
    return ErrorKind.UNKNOWN
