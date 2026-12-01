from __future__ import annotations

from typing import Any

import psycopg
import psycopg_pool
import pytest
from config.settings import AppSettings
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.memory import MemorySaver
from langgraph.errors import GraphRecursionError
from pydantic import ValidationError

from runtime.errors import (
    GraphNotFoundError,
    InvalidGraphFactoryError,
    RetryableRuntimeError,
    TerminalRuntimeError,
    classify_error,
)
from runtime.fake_llm import FakeChatModel, ScriptedResponse
from runtime.models import ErrorKind, make_thread_id
from runtime.registry import GraphRegistry


def test_make_thread_id_formats_and_validates() -> None:
    assert make_thread_id("inc-42", "triage") == "incident:inc-42:triage"
    assert make_thread_id(" inc-42 ", " triage ") == "incident:inc-42:triage"

    for bad_inc, bad_graph in [
        ("", "triage"),
        ("   ", "triage"),
        ("inc-1", ""),
        ("inc:1", "triage"),
        ("inc-1", "tri:age"),
    ]:
        with pytest.raises(ValueError):
            make_thread_id(bad_inc, bad_graph)


def test_classify_error_taxonomy() -> None:
    assert classify_error(RetryableRuntimeError("transient")) == ErrorKind.RETRYABLE
    assert classify_error(TimeoutError("timed out")) == ErrorKind.RETRYABLE
    assert classify_error(ConnectionError("reset")) == ErrorKind.RETRYABLE
    assert classify_error(psycopg.OperationalError("conn lost")) == ErrorKind.RETRYABLE
    assert classify_error(psycopg.InterfaceError("closed")) == ErrorKind.RETRYABLE
    assert classify_error(psycopg_pool.PoolTimeout("pool full")) == ErrorKind.RETRYABLE

    assert classify_error(TerminalRuntimeError("bad input")) == ErrorKind.TERMINAL
    assert classify_error(GraphNotFoundError("missing graph")) == ErrorKind.TERMINAL
    assert classify_error(InvalidGraphFactoryError("bad factory")) == ErrorKind.TERMINAL
    assert classify_error(ValueError("bad")) == ErrorKind.TERMINAL
    assert classify_error(TypeError("bad")) == ErrorKind.TERMINAL
    assert classify_error(KeyError("missing")) == ErrorKind.TERMINAL
    assert (
        classify_error(ValidationError.from_exception_data("test", []))
        == ErrorKind.TERMINAL
    )
    assert classify_error(GraphRecursionError("loop")) == ErrorKind.TERMINAL

    class _UnclassifiedError(Exception):
        pass

    assert classify_error(RuntimeError("unknown bug")) == ErrorKind.UNKNOWN
    assert classify_error(_UnclassifiedError("mystery")) == ErrorKind.UNKNOWN
    assert ErrorKind.UNKNOWN.value == "unknown"


def test_registry_register_compile_and_from_settings() -> None:
    registry = GraphRegistry()
    settings = AppSettings(
        service_name="runtime-unit",
        runtime={
            "graphs": {
                "toy": "runtime.examples.toy_graph:build_toy_graph",
                "toy_approval": "runtime.examples.toy_graph:build_toy_approval_graph",
            }
        },
    )
    from_cfg = GraphRegistry.from_settings(settings)
    assert set(from_cfg.names()) == {"toy", "toy_approval"}

    compiled = from_cfg.compile("toy", MemorySaver())
    assert compiled is not None

    with pytest.raises(GraphNotFoundError):
        from_cfg.compile("does-not-exist", MemorySaver())

    def _dummy_factory(_cp: Any) -> Any:
        return object()

    registry.register("custom", _dummy_factory)
    with pytest.raises(ValueError, match="already registered"):
        registry.register("custom", _dummy_factory)
    registry.register("custom", _dummy_factory, overwrite=True)


@pytest.mark.parametrize(
    "bad_spec",
    [
        "no_colon_separator",
        "nonexistent.module.xyz:factory",
        "runtime.examples.toy_graph:missing_attr",
        "runtime.examples.toy_graph:__name__",
    ],
)
def test_registry_from_settings_rejects_invalid_factory_specs(bad_spec: str) -> None:
    settings = AppSettings(
        service_name="runtime-unit",
        runtime={"graphs": {"bad": bad_spec}},
    )
    with pytest.raises(InvalidGraphFactoryError):
        GraphRegistry.from_settings(settings)


@pytest.mark.asyncio
async def test_fake_chat_model_emits_deterministic_usage_metadata() -> None:
    llm = FakeChatModel(
        responses=[
            ScriptedResponse(content="step-1", input_tokens=11, output_tokens=7),
            ScriptedResponse(content="step-2", input_tokens=13, output_tokens=5),
        ]
    )
    msg1 = await llm.ainvoke([HumanMessage(content="hello")])
    msg2 = await llm.ainvoke([HumanMessage(content="world")])
    assert msg1.content == "step-1"
    assert msg1.usage_metadata == {
        "input_tokens": 11,
        "output_tokens": 7,
        "total_tokens": 18,
    }
    assert msg2.content == "step-2"
    assert msg2.usage_metadata == {
        "input_tokens": 13,
        "output_tokens": 5,
        "total_tokens": 18,
    }
