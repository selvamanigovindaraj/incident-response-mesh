from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, TypedDict

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from runtime.fake_llm import FakeChatModel, ScriptedResponse
from runtime.registry import GraphFactory


class ToyState(TypedDict, total=False):
    incident_summary: str
    gathered: str
    analysis: str
    summary: str


class ApprovalState(TypedDict, total=False):
    target: str
    proposal: str
    approved: bool
    approver: str
    outcome: str


def make_toy_graph_factory(
    *,
    llm: BaseChatModel | None = None,
    counters: dict[str, int] | None = None,
    before_summarize: Callable[[], Awaitable[None]] | None = None,
) -> GraphFactory:
    """Create a 3-node toy graph factory (gather -> analyze -> summarize)."""
    model = (
        llm
        if llm is not None
        else FakeChatModel(
            responses=[
                ScriptedResponse(
                    content="gathered-signals", input_tokens=12, output_tokens=6
                ),
                ScriptedResponse(
                    content="root-cause-oom", input_tokens=18, output_tokens=9
                ),
                ScriptedResponse(
                    content="summary-ready", input_tokens=15, output_tokens=7
                ),
            ]
        )
    )

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def gather(state: ToyState) -> dict[str, Any]:
            if counters is not None:
                counters["gather"] = counters.get("gather", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"gather:{state.get('incident_summary', '')}")]
            )
            return {"gathered": str(resp.content)}

        async def analyze(state: ToyState) -> dict[str, Any]:
            if counters is not None:
                counters["analyze"] = counters.get("analyze", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"analyze:{state.get('gathered', '')}")]
            )
            return {"analysis": str(resp.content)}

        async def summarize(state: ToyState) -> dict[str, Any]:
            if before_summarize is not None:
                await before_summarize()
            if counters is not None:
                counters["summarize"] = counters.get("summarize", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"summarize:{state.get('analysis', '')}")]
            )
            return {"summary": str(resp.content)}

        builder: StateGraph[Any] = StateGraph(ToyState)
        builder.add_node("gather", gather)
        builder.add_node("analyze", analyze)
        builder.add_node("summarize", summarize)
        builder.add_edge(START, "gather")
        builder.add_edge("gather", "analyze")
        builder.add_edge("analyze", "summarize")
        builder.add_edge("summarize", END)
        return builder.compile(checkpointer=checkpointer)

    return _factory


def build_toy_graph(checkpointer: BaseCheckpointSaver[Any]) -> Any:
    """Default config-loadable 3-node toy graph factory."""
    return make_toy_graph_factory()(checkpointer)


def make_toy_approval_graph_factory(
    *,
    llm: BaseChatModel | None = None,
    counters: dict[str, int] | None = None,
) -> GraphFactory:
    """Create a 3-node approval toy graph (propose -> approval_gate -> finalize)."""
    model = (
        llm
        if llm is not None
        else FakeChatModel(
            responses=[
                ScriptedResponse(
                    content="restart deployment", input_tokens=14, output_tokens=6
                )
            ]
        )
    )

    def _factory(checkpointer: BaseCheckpointSaver[Any]) -> Any:
        async def propose(state: ApprovalState) -> dict[str, Any]:
            if counters is not None:
                counters["propose"] = counters.get("propose", 0) + 1
            resp = await model.ainvoke(
                [HumanMessage(content=f"propose:{state.get('target', 'unknown')}")]
            )
            return {"proposal": str(resp.content)}

        async def approval_gate(state: ApprovalState) -> dict[str, Any]:
            if counters is not None:
                counters["approval_gate"] = counters.get("approval_gate", 0) + 1
            decision: dict[str, Any] = interrupt(
                {
                    "action": state.get("proposal", "restart"),
                    "target": state.get("target", "unknown"),
                }
            )
            return {
                "approved": bool(decision.get("approved", False)),
                "approver": str(decision.get("by", "unknown")),
            }

        async def finalize(state: ApprovalState) -> dict[str, Any]:
            if counters is not None:
                counters["finalize"] = counters.get("finalize", 0) + 1
            outcome = "executed" if state.get("approved") else "rejected"
            return {"outcome": outcome}

        builder: StateGraph[Any] = StateGraph(ApprovalState)
        builder.add_node("propose", propose)
        builder.add_node("approval_gate", approval_gate)
        builder.add_node("finalize", finalize)
        builder.add_edge(START, "propose")
        builder.add_edge("propose", "approval_gate")
        builder.add_edge("approval_gate", "finalize")
        builder.add_edge("finalize", END)
        return builder.compile(checkpointer=checkpointer)

    return _factory


def build_toy_approval_graph(checkpointer: BaseCheckpointSaver[Any]) -> Any:
    """Default config-loadable approval toy graph factory."""
    return make_toy_approval_graph_factory()(checkpointer)
