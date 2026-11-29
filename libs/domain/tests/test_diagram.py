from __future__ import annotations

from pathlib import Path

from domain.diagram import render_mermaid
from domain.incident import TERMINAL_STATES, TRANSITIONS, IncidentState

_DOCS_FILE = Path(__file__).resolve().parents[3] / "docs" / "incident-lifecycle.md"


def test_render_mermaid_includes_every_state_and_transition() -> None:
    output = render_mermaid()
    assert "# Incident Lifecycle State Machine" in output
    mermaid_lines = output.split("```mermaid\n", 1)[1].split("\n```", 1)[0].splitlines()
    assert mermaid_lines[0] == "stateDiagram-v2"
    assert "    [*] --> DETECTED" in mermaid_lines

    for terminal in sorted(TERMINAL_STATES, key=str):
        assert f"    {terminal} --> [*]" in mermaid_lines

    for state in IncidentState:
        assert str(state) in output

    for (from_state, to_state), spec in TRANSITIONS.items():
        guards = ", ".join(guard.name for guard in spec.guards)
        guard_suffix = f" [{guards}]" if guards else ""
        expected_line = (
            f"    {from_state} --> {to_state} : "
            f"{spec.event_type.__name__}{guard_suffix}"
        )
        assert expected_line in mermaid_lines


def test_committed_diagram_matches_generated_output() -> None:
    assert _DOCS_FILE.exists(), f"Missing generated doc: {_DOCS_FILE}"
    assert _DOCS_FILE.read_text(encoding="utf-8") == render_mermaid()
