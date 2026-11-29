from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from hypothesis import given, settings
from hypothesis import strategies as st

from domain.incident import (
    TERMINAL_STATES,
    TRANSITIONS,
    EvidenceRef,
    GuardViolationError,
    Incident,
    IncidentState,
    InvalidTransitionError,
    OwnerLease,
    RemediationPlan,
    Severity,
    SourceAlert,
    TerminalStateError,
    TransitionContext,
    compute_fingerprint,
    correlate_alert,
    transition,
)

BASE_TIME = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class _StepInput:
    target: IncidentState
    delta_seconds: int
    include_valid_lease: bool
    include_expired_lease: bool
    fence: int
    include_evidence: bool
    plan_mode: str  # "none" | "unapproved" | "approved_no_policy" | "approved_policy"
    reason: str | None


_step_strategy = st.builds(
    _StepInput,
    target=st.sampled_from(list(IncidentState)),
    delta_seconds=st.integers(min_value=1, max_value=120),
    include_valid_lease=st.booleans(),
    include_expired_lease=st.booleans(),
    fence=st.integers(min_value=1, max_value=5),
    include_evidence=st.booleans(),
    plan_mode=st.sampled_from(
        ["none", "unapproved", "approved_no_policy", "approved_policy"]
    ),
    reason=st.sampled_from([None, "", "   ", "operator action"]),
)


def _build_ctx(step: _StepInput, now: datetime) -> TransitionContext:
    lease: OwnerLease | None = None
    if step.include_valid_lease:
        lease = OwnerLease(
            owner_id="worker-prop",
            token=f"tok-prop-{step.fence}",
            fence=step.fence,
            expires_at=now + timedelta(seconds=300),
        )
    elif step.include_expired_lease:
        lease = OwnerLease(
            owner_id="worker-prop",
            token=f"tok-expired-{step.fence}",
            fence=step.fence,
            expires_at=now - timedelta(seconds=1),
        )

    evidence: tuple[EvidenceRef, ...] = (
        (
            EvidenceRef(
                ref_id="ev-prop",
                kind="logs",
                uri="blob://ev-prop",
                collected_at=now,
            ),
        )
        if step.include_evidence
        else ()
    )

    plan: RemediationPlan | None = None
    if step.plan_mode == "unapproved":
        plan = RemediationPlan(
            plan_id="plan-prop",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
        )
    elif step.plan_mode == "approved_no_policy":
        plan = RemediationPlan(
            plan_id="plan-prop",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
            approved_by="approver",
            approved_at=now,
            policy_passed=False,
        )
    elif step.plan_mode == "approved_policy":
        plan = RemediationPlan(
            plan_id="plan-prop",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
            approved_by="approver",
            approved_at=now,
            policy_passed=True,
        )

    return TransitionContext(
        now=now,
        actor="hypothesis-runner",
        reason=step.reason,
        owner_lease=lease,
        evidence_refs=evidence,
        remediation_plan=plan,
    )


# 200 examples x 50 steps = 10,000 random transition attempts
@settings(max_examples=200, deadline=None)
@given(steps=st.lists(_step_strategy, min_size=50, max_size=50))
def test_random_walk_ten_thousand_attempts_never_reaches_invalid_state(
    steps: list[_StepInput],
) -> None:
    alert = SourceAlert(
        alertname="PropAlert",
        namespace="victim",
        service="api",
        fired_at=BASE_TIME,
    )
    current, _, _ = correlate_alert(
        alert,
        existing_incidents=(),
        window=timedelta(minutes=5),
        now=BASE_TIME,
        severity=Severity.SEV2,
    )
    now = BASE_TIME

    for step in steps:
        now = now + timedelta(seconds=step.delta_seconds)
        ctx = _build_ctx(step, now)
        prev_snapshot = current.model_dump()
        prev_state = current.state
        spec = TRANSITIONS.get((prev_state, step.target))

        if prev_state in TERMINAL_STATES:
            try:
                transition(current, step.target, ctx)
            except TerminalStateError:
                assert current.state is prev_state
                assert current.model_dump() == prev_snapshot
            else:
                raise AssertionError(
                    f"Terminal state {prev_state} allowed transition to {step.target}"
                )
            continue

        if spec is None:
            try:
                transition(current, step.target, ctx)
            except InvalidTransitionError as exc:
                assert not isinstance(exc, GuardViolationError)
                assert current.state is prev_state
                assert current.model_dump() == prev_snapshot
            else:
                raise AssertionError(
                    f"Illegal transition {prev_state} -> {step.target} succeeded"
                )
            continue

        expected_failed = tuple(
            g.name for g in spec.guards if g.check(current, ctx) is not None
        )
        if expected_failed:
            try:
                transition(current, step.target, ctx)
            except GuardViolationError as exc:
                assert exc.failed_guards == expected_failed
                assert current.state is prev_state
                assert current.model_dump() == prev_snapshot
            else:
                raise AssertionError(
                    f"Guarded transition {prev_state} -> {step.target} bypassed {expected_failed}"
                )
            continue

        next_inc, event = transition(current, step.target, ctx)
        # Original frozen aggregate untouched
        assert current.model_dump() == prev_snapshot
        # New aggregate is in a valid state matching target
        assert next_inc.state is step.target
        assert next_inc.state in IncidentState
        # Exactly one expected event emitted
        assert type(event) is spec.event_type
        assert event.from_state is prev_state
        assert event.to_state is step.target
        # Independent domain invariants (do not rely solely on TRANSITIONS guard list)
        if (
            prev_state is IncidentState.TRIAGING
            and step.target is IncidentState.DIAGNOSED
        ):
            assert len(next_inc.evidence_refs) >= 1
        if step.target is IncidentState.REMEDIATING:
            assert next_inc.owner_lease is not None
            assert next_inc.owner_lease.is_valid_at(now)
            assert next_inc.remediation_plan is not None
            assert next_inc.remediation_plan.is_approved
            assert next_inc.remediation_plan.policy_passed
            if (
                prev_state is IncidentState.AWAITING_APPROVAL
                and current.remediation_plan is not None
            ):
                assert (
                    next_inc.remediation_plan.plan_id
                    == current.remediation_plan.plan_id
                )
        # Lease is never dropped and fence token is monotonically non-decreasing
        if current.owner_lease is not None:
            assert next_inc.owner_lease is not None
            assert next_inc.owner_lease.fence >= current.owner_lease.fence
        current = next_inc


_non_empty_label = st.text(
    alphabet=st.characters(
        codec="ascii",
        categories=("Ll", "Lu", "Nd"),
        include_characters="-_",
    ),
    min_size=1,
    max_size=20,
)


@settings(max_examples=100, deadline=None)
@given(
    alertname=_non_empty_label,
    namespace=_non_empty_label,
    service=_non_empty_label,
    count=st.integers(min_value=1, max_value=10),
)
def test_fingerprint_and_correlation_within_window_always_produce_single_incident(
    alertname: str, namespace: str, service: str, count: int
) -> None:
    window = timedelta(minutes=15)
    incidents: list[Incident] = []
    expected_fp = compute_fingerprint(
        SourceAlert(
            alertname=alertname,
            namespace=namespace,
            service=service,
            fired_at=BASE_TIME,
        )
    )

    for idx in range(count):
        now = BASE_TIME + timedelta(seconds=idx * 30)
        alert = SourceAlert(
            alertname=f" {alertname.upper()} ",
            namespace=namespace.lower(),
            service=service,
            fired_at=now,
        )
        assert compute_fingerprint(alert) == expected_fp
        inc, _, is_new = correlate_alert(alert, incidents, window, now=now)
        if is_new:
            incidents.append(inc)
        else:
            incidents = [inc if x.id == inc.id else x for x in incidents]

    assert len(incidents) == 1
    assert len(incidents[0].source_alerts) == count
