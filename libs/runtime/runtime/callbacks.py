from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from langchain_core.callbacks import AsyncCallbackHandler
from langchain_core.outputs import LLMResult

from runtime.models import NodeTiming, NodeTokenUsage, TokenUsage


class RunTelemetryCallback(AsyncCallbackHandler):
    """Collects per-node wall times, active node attribution, and LLM token counts."""

    def __init__(self) -> None:
        super().__init__()
        self._active_nodes: dict[UUID, tuple[str, float, datetime]] = {}
        self._node_timings: list[NodeTiming] = []
        self._run_to_node: dict[UUID, str] = {}
        self._node_tokens: dict[str, list[int]] = {}
        self._total_input: int = 0
        self._total_output: int = 0
        self._total_tokens: int = 0
        self.last_node_name: str | None = None

    async def on_chain_start(
        self,
        serialized: dict[str, Any] | None,
        inputs: dict[str, Any],
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        node_name = (metadata or {}).get("langgraph_node")
        if not isinstance(node_name, str) or not node_name:
            return
        self._run_to_node[run_id] = node_name
        # Only time the top-level node execution (not nested chains inside the same node)
        if parent_run_id not in self._run_to_node:
            self._active_nodes[run_id] = (
                node_name,
                time.perf_counter(),
                datetime.now(UTC),
            )
            self.last_node_name = node_name

    async def on_chain_end(
        self,
        outputs: dict[str, Any],
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        started = self._active_nodes.pop(run_id, None)
        if started is not None:
            node_name, start_perf, started_at = started
            duration_ms = (time.perf_counter() - start_perf) * 1000.0
            self._node_timings.append(
                NodeTiming(
                    node_name=node_name,
                    duration_ms=duration_ms,
                    started_at=started_at,
                    finished_at=datetime.now(UTC),
                )
            )
        self._run_to_node.pop(run_id, None)

    async def on_chain_error(
        self,
        error: BaseException,
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        started = self._active_nodes.pop(run_id, None)
        if started is not None:
            node_name, start_perf, started_at = started
            self.last_node_name = node_name
            duration_ms = (time.perf_counter() - start_perf) * 1000.0
            self._node_timings.append(
                NodeTiming(
                    node_name=node_name,
                    duration_ms=duration_ms,
                    started_at=started_at,
                    finished_at=datetime.now(UTC),
                )
            )
        self._run_to_node.pop(run_id, None)

    async def on_llm_end(
        self,
        response: LLMResult,
        *,
        run_id: UUID,
        parent_run_id: UUID | None = None,
        tags: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        in_tok = 0
        out_tok = 0
        tot_tok = 0
        found_usage = False

        for gen_list in response.generations:
            for gen in gen_list:
                msg = getattr(gen, "message", None)
                usage = getattr(msg, "usage_metadata", None)
                if isinstance(usage, dict):
                    i = int(usage.get("input_tokens", 0))
                    o = int(usage.get("output_tokens", 0))
                    t = int(usage.get("total_tokens", i + o))
                    in_tok += i
                    out_tok += o
                    tot_tok += t
                    found_usage = True

        if not found_usage and isinstance(response.llm_output, dict):
            token_usage = response.llm_output.get("token_usage")
            if isinstance(token_usage, dict):
                raw_in = token_usage.get("prompt_tokens")
                if raw_in is None:
                    raw_in = token_usage.get("input_tokens")
                in_tok = int(raw_in) if raw_in is not None else 0

                raw_out = token_usage.get("completion_tokens")
                if raw_out is None:
                    raw_out = token_usage.get("output_tokens")
                out_tok = int(raw_out) if raw_out is not None else 0

                raw_tot = token_usage.get("total_tokens")
                tot_tok = int(raw_tot) if raw_tot is not None else in_tok + out_tok

        self._total_input += in_tok
        self._total_output += out_tok
        self._total_tokens += tot_tok

        node_name = (
            self._run_to_node.get(parent_run_id) if parent_run_id is not None else None
        ) or self.last_node_name
        if node_name:
            bucket = self._node_tokens.setdefault(node_name, [0, 0, 0])
            bucket[0] += in_tok
            bucket[1] += out_tok
            bucket[2] += tot_tok

    @property
    def node_timings(self) -> tuple[NodeTiming, ...]:
        return tuple(self._node_timings)

    @property
    def token_usage(self) -> TokenUsage:
        return TokenUsage(
            input_tokens=self._total_input,
            output_tokens=self._total_output,
            total_tokens=self._total_tokens,
            by_node={
                name: NodeTokenUsage(
                    input_tokens=vals[0],
                    output_tokens=vals[1],
                    total_tokens=vals[2],
                )
                for name, vals in self._node_tokens.items()
            },
        )
