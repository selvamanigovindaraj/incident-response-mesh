from __future__ import annotations

from pathlib import Path

from domain.diagram import render_mermaid
from domain.incident import TERMINAL_STATES, TRANSITIONS, IncidentState

_DOCS_FILE = Path(__file__).resolve().parents[3] / "docs" / "incident-lifecycle.md"


def test_render_mermaid_includes_every_state_and_transition() -> None:
    output = render_mermaid()
    assert "# Incident Lifecycle State Machine" in output
    assert "```mermaid" in output
    assert "stateDiagram-v2" in output
    assert "[*] --> DETECTED" in output

    for terminal in sorted(TERMINAL_STATES, key=str):
        assert f"{terminal} --> [*]" in output

    for state in IncidentState:
        assert str(state) in output

    for (from_state, to_state), spec in TRANSITIONS.items():
        edge_prefix = f"    {from_state} --> {to_state} : {spec.event_type.__name__}"
        assert edge_prefix in output


def test_committed_diagram_matches_generated_output() -> None:
    assert _DOCS_FILE.exists(), f"Missing generated doc: {_DOCS_FILE}"
    assert _DOCS_FILE.read_text(encoding="utf-8") == render_mermaid()
