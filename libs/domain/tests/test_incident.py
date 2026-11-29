from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from domain.incident import (
    TERMINAL_STATES,
    TRANSITIONS,
    AlertCorrelated,
    ApprovalRejectedToDiagnosis,
    ApprovalRejectedToProposal,
    ApprovalRequested,
    EscalationReassigned,
    EvidenceRef,
    GuardViolationError,
    Incident,
    IncidentAbandoned,
    IncidentDetected,
    IncidentDiagnosed,
    IncidentEscalated,
    IncidentResolved,
    IncidentState,
    InvalidTransitionError,
    OwnerLease,
    RemediationPlan,
    RemediationProposed,
    RemediationStarted,
    Severity,
    SourceAlert,
    TerminalStateError,
    TransitionContext,
    TriageStarted,
    compute_fingerprint,
    correlate_alert,
    transition,
)

T0 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)


def _alert(
    alertname: str = "HighErrorRate",
    namespace: str = "victim",
    service: str = "checkout",
    fired_at: datetime = T0,
) -> SourceAlert:
    return SourceAlert(
        alertname=alertname,
        namespace=namespace,
        service=service,
        fired_at=fired_at,
        labels={"env": "prod"},
    )


def _lease(now: datetime = T0, ttl_seconds: int = 300) -> OwnerLease:
    return OwnerLease(
        owner_id="worker-1",
        token="lease-tok-1",
        fence=1,
        expires_at=now + timedelta(seconds=ttl_seconds),
    )


def _evidence(now: datetime = T0) -> EvidenceRef:
    return EvidenceRef(
        ref_id="ev-1",
        kind="logs",
        uri="blob://ev-1",
        summary="5xx spike in checkout",
        collected_at=now,
    )


def _plan(
    *,
    approved: bool = False,
    policy_passed: bool = False,
    now: datetime = T0,
) -> RemediationPlan:
    return RemediationPlan(
        plan_id="plan-1",
        summary="Rollback checkout deployment",
        actions=("kubectl rollout undo deploy/checkout -n victim",),
        approved_by="oncall-alice" if approved else None,
        approved_at=now if approved else None,
        policy_passed=policy_passed,
    )


def _new_incident(now: datetime = T0) -> Incident:
    inc, _, _ = correlate_alert(
        _alert(fired_at=now),
        existing_incidents=(),
        window=timedelta(minutes=5),
        now=now,
        severity=Severity.SEV1,
    )
    return inc


def test_naive_datetime_rejected() -> None:
    naive = datetime(2026, 11, 29, 10, 0, 0)  # noqa: DTZ001
    with pytest.raises(ValidationError, match="timezone-aware"):
        SourceAlert(
            alertname="HighLatency",
            namespace="victim",
            service="cart",
            fired_at=naive,
        )


def test_remediation_plan_approval_pair_validated() -> None:
    with pytest.raises(ValidationError, match="approved_by and approved_at"):
        RemediationPlan(
            plan_id="p-1",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
            approved_by="alice",
            approved_at=None,
        )


def test_incident_is_immutable_on_transition() -> None:
    inc = _new_incident()
    ctx = TransitionContext(
        now=T0 + timedelta(seconds=10), actor="triage-agent", owner_lease=_lease()
    )
    next_inc, event = transition(inc, IncidentState.TRIAGING, ctx)

    assert inc.state is IncidentState.DETECTED
    assert inc.owner_lease is None
    assert next_inc.state is IncidentState.TRIAGING
    assert isinstance(event, TriageStarted)
    with pytest.raises(ValidationError):
        next_inc.state = IncidentState.RESOLVED


def test_full_happy_path_lifecycle() -> None:
    inc, ev0, is_new = correlate_alert(
        _alert(),
        existing_incidents=(),
        window=timedelta(minutes=5),
        now=T0,
        severity=Severity.SEV1,
    )
    assert is_new is True
    assert isinstance(ev0, IncidentDetected)
    assert inc.state is IncidentState.DETECTED

    t1 = T0 + timedelta(seconds=5)
    inc, ev1 = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=t1, actor="triage", owner_lease=_lease(t1)),
    )
    assert isinstance(ev1, TriageStarted)
    assert inc.state is IncidentState.TRIAGING

    t2 = T0 + timedelta(seconds=10)
    inc, ev2 = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=t2, actor="diag", evidence_refs=(_evidence(t2),)),
    )
    assert isinstance(ev2, IncidentDiagnosed)
    assert inc.state is IncidentState.DIAGNOSED
    assert len(inc.evidence_refs) == 1

    t3 = T0 + timedelta(seconds=15)
    inc, ev3 = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(now=t3, actor="planner", remediation_plan=_plan(now=t3)),
    )
    assert isinstance(ev3, RemediationProposed)
    assert inc.state is IncidentState.REMEDIATION_PROPOSED

    t4 = T0 + timedelta(seconds=20)
    inc, ev4 = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=t4, actor="planner"),
    )
    assert isinstance(ev4, ApprovalRequested)
    assert inc.state is IncidentState.AWAITING_APPROVAL

    t5 = T0 + timedelta(seconds=25)
    inc, ev5 = transition(
        inc,
        IncidentState.REMEDIATING,
        TransitionContext(
            now=t5,
            actor="executor",
            remediation_plan=_plan(approved=True, policy_passed=True, now=t5),
        ),
    )
    assert isinstance(ev5, RemediationStarted)
    assert inc.state is IncidentState.REMEDIATING

    t6 = T0 + timedelta(seconds=30)
    inc, ev6 = transition(
        inc,
        IncidentState.RESOLVED,
        TransitionContext(now=t6, actor="executor"),
    )
    assert isinstance(ev6, IncidentResolved)
    assert inc.state is IncidentState.RESOLVED
    assert inc.resolved_at == t6


def test_remediating_guards_require_lease_approval_and_policy() -> None:
    inc = _new_incident()
    inc, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="a", owner_lease=_lease(T0, ttl_seconds=60)),
    )
    inc, _ = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=T0, actor="a", evidence_refs=(_evidence(T0),)),
    )
    inc, _ = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(now=T0, actor="a", remediation_plan=_plan(now=T0)),
    )
    inc, _ = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=T0, actor="a"),
    )

    # Expired lease + unapproved plan + policy not passed -> all 3 guards reported
    expired_time = T0 + timedelta(seconds=120)
    with pytest.raises(GuardViolationError) as exc_info:
        transition(
            inc,
            IncidentState.REMEDIATING,
            TransitionContext(now=expired_time, actor="executor"),
        )
    assert set(exc_info.value.failed_guards) == {
        "has_valid_lease",
        "has_approved_plan",
        "policy_passed",
    }

    # Approved plan but policy_passed=False -> fails policy_passed only
    with pytest.raises(GuardViolationError) as exc_info2:
        transition(
            inc,
            IncidentState.REMEDIATING,
            TransitionContext(
                now=T0 + timedelta(seconds=10),
                actor="executor",
                remediation_plan=_plan(approved=True, policy_passed=False, now=T0),
            ),
        )
    assert exc_info2.value.failed_guards == ("policy_passed",)


def test_awaiting_approval_rejection_loops() -> None:
    inc = _new_incident()
    inc, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="a", owner_lease=_lease(T0)),
    )
    inc, _ = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=T0, actor="a", evidence_refs=(_evidence(T0),)),
    )
    inc, _ = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(
            now=T0,
            actor="a",
            remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
        ),
    )
    awaiting, _ = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=T0, actor="a"),
    )

    # Reject back to proposal clears approval metadata
    reproposed, ev_prop = transition(
        awaiting,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(
            now=T0 + timedelta(seconds=5),
            actor="human",
            reason="Wrong rollout revision",
        ),
    )
    assert isinstance(ev_prop, ApprovalRejectedToProposal)
    assert reproposed.remediation_plan is not None
    assert reproposed.remediation_plan.is_approved is False
    assert reproposed.remediation_plan.approved_by is None
    assert reproposed.remediation_plan.approved_at is None

    # Reject back to diagnosis clears remediation_plan completely
    rediag, ev_diag = transition(
        awaiting,
        IncidentState.DIAGNOSED,
        TransitionContext(
            now=T0 + timedelta(seconds=5), actor="human", reason="Root cause incomplete"
        ),
    )
    assert isinstance(ev_diag, ApprovalRejectedToDiagnosis)
    assert rediag.remediation_plan is None


def test_escalated_is_non_terminal_and_can_reassign_resolve_or_abandon() -> None:
    inc = _new_incident()
    esc, ev_esc = transition(
        inc,
        IncidentState.ESCALATED,
        TransitionContext(now=T0, actor="triage", reason="Needs human SME"),
    )
    assert isinstance(ev_esc, IncidentEscalated)
    assert esc.escalation_reason == "Needs human SME"

    # Reassign back to TRIAGING clears escalation_reason
    reassigned, ev_re = transition(
        esc,
        IncidentState.TRIAGING,
        TransitionContext(
            now=T0 + timedelta(seconds=10), actor="sme", owner_lease=_lease(T0)
        ),
    )
    assert isinstance(ev_re, EscalationReassigned)
    assert reassigned.state is IncidentState.TRIAGING
    assert reassigned.escalation_reason is None

    # Resolve directly from ESCALATED
    resolved, ev_res = transition(
        esc,
        IncidentState.RESOLVED,
        TransitionContext(
            now=T0 + timedelta(seconds=10), actor="sme", reason="Mitigated manually"
        ),
    )
    assert isinstance(ev_res, IncidentResolved)
    assert resolved.resolved_at == T0 + timedelta(seconds=10)

    # Abandon directly from ESCALATED
    abandoned, ev_ab = transition(
        esc,
        IncidentState.ABANDONED,
        TransitionContext(
            now=T0 + timedelta(seconds=10), actor="sme", reason="Duplicate noise"
        ),
    )
    assert isinstance(ev_ab, IncidentAbandoned)
    assert abandoned.abandoned_at == T0 + timedelta(seconds=10)
    assert abandoned.abandonment_reason == "Duplicate noise"


@pytest.mark.parametrize("terminal_state", sorted(TERMINAL_STATES, key=str))
@pytest.mark.parametrize("target_state", list(IncidentState))
def test_terminal_states_are_immutable(
    terminal_state: IncidentState, target_state: IncidentState
) -> None:
    base = _new_incident()
    terminal_inc = base.model_copy(
        update={
            "state": terminal_state,
            "owner_lease": _lease(T0),
            "evidence_refs": (_evidence(T0),),
            "remediation_plan": _plan(approved=True, policy_passed=True, now=T0),
        }
    )
    ctx = TransitionContext(
        now=T0 + timedelta(seconds=1),
        actor="any-actor",
        reason="trying to escape terminal state",
        owner_lease=_lease(T0),
        evidence_refs=(_evidence(T0),),
        remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
    )
    with pytest.raises(TerminalStateError):
        transition(terminal_inc, target_state, ctx)


def test_every_transition_in_table_emits_exact_single_event_type() -> None:
    base = _new_incident()
    full_ctx = TransitionContext(
        now=T0 + timedelta(seconds=5),
        actor="tester",
        reason="valid reason",
        owner_lease=_lease(T0),
        evidence_refs=(_evidence(T0),),
        remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
    )

    for (from_state, to_state), spec in TRANSITIONS.items():
        assert from_state not in TERMINAL_STATES
        seeded = base.model_copy(
            update={
                "state": from_state,
                "owner_lease": _lease(T0),
                "evidence_refs": (_evidence(T0),),
                "remediation_plan": _plan(approved=True, policy_passed=True, now=T0),
            }
        )
        updated, event = transition(seeded, to_state, full_ctx)
        assert updated.state is to_state
        assert type(event) is spec.event_type
        assert event.event_type == spec.event_type.__name__
        assert event.from_state is from_state
        assert event.to_state is to_state


def test_illegal_transition_raises_typed_error() -> None:
    inc = _new_incident()
    with pytest.raises(InvalidTransitionError) as exc_info:
        transition(
            inc,
            IncidentState.REMEDIATING,
            TransitionContext(now=T0, actor="rogue", owner_lease=_lease(T0)),
        )
    assert exc_info.value.from_state is IncidentState.DETECTED
    assert exc_info.value.to_state is IncidentState.REMEDIATING


def test_fingerprinting_five_identical_alerts_within_window_map_to_one_incident() -> (
    None
):
    window = timedelta(minutes=10)
    incidents: list[Incident] = []

    for i in range(5):
        t = T0 + timedelta(minutes=i)
        alert = _alert(
            alertname="  HighErrorRate " if i % 2 else "higherrorrate",
            namespace="Victim",
            service="checkout",
            fired_at=t,
        )
        inc, event, is_new = correlate_alert(
            alert,
            existing_incidents=incidents,
            window=window,
            now=t,
            severity=Severity.SEV2,
        )
        if is_new:
            assert i == 0
            assert isinstance(event, IncidentDetected)
            incidents.append(inc)
        else:
            assert i > 0
            assert isinstance(event, AlertCorrelated)
            incidents = [inc if x.id == inc.id else x for x in incidents]

    assert len(incidents) == 1
    assert len(incidents[0].source_alerts) == 5
    assert incidents[0].last_seen_at == T0 + timedelta(minutes=4)


def test_fingerprinting_creates_new_incident_after_window_or_terminal_or_different_key() -> (
    None
):
    window = timedelta(minutes=5)
    inc1, _, is_new1 = correlate_alert(_alert(), (), window, now=T0)
    assert is_new1 is True

    # Different service -> different fingerprint -> new incident
    inc_other, _, is_new_other = correlate_alert(
        _alert(service="payments"), (inc1,), window, now=T0 + timedelta(minutes=1)
    )
    assert is_new_other is True
    assert inc_other.fingerprint != inc1.fingerprint
    assert compute_fingerprint(_alert()) != compute_fingerprint(
        _alert(service="payments")
    )

    # After deduplication window expires -> new incident
    inc_expired, _, is_new_expired = correlate_alert(
        _alert(fired_at=T0 + timedelta(minutes=6)),
        (inc1,),
        window,
        now=T0 + timedelta(minutes=6),
    )
    assert is_new_expired is True
    assert inc_expired.id != inc1.id

    # Terminal incident with same fingerprint within window -> new incident
    abandoned, _ = transition(
        inc1,
        IncidentState.ABANDONED,
        TransitionContext(
            now=T0 + timedelta(minutes=1), actor="op", reason="false alarm"
        ),
    )
    inc_after_term, _, is_new_term = correlate_alert(
        _alert(fired_at=T0 + timedelta(minutes=2)),
        (abandoned,),
        window,
        now=T0 + timedelta(minutes=2),
    )
    assert is_new_term is True
    assert inc_after_term.id != abandoned.id


def test_lease_expiry_and_correlation_use_absolute_utc_across_dst_fold() -> None:
    from zoneinfo import ZoneInfo

    ny = ZoneInfo("America/New_York")
    # 2026-11-01 01:30 EDT (fold=0, 05:30Z) vs 01:30 EST (fold=1, 06:30Z): 60m apart in UTC
    fold0 = datetime(2026, 11, 1, 1, 30, tzinfo=ny, fold=0)
    fold1 = datetime(2026, 11, 1, 1, 30, tzinfo=ny, fold=1)

    lease_expiring_at_fold0 = OwnerLease(
        owner_id="worker-1",
        token="tok-dst",
        fence=1,
        expires_at=fold0,
    )
    assert lease_expiring_at_fold0.is_valid_at(fold1) is False

    lease_expiring_at_fold1 = OwnerLease(
        owner_id="worker-1",
        token="tok-dst-2",
        fence=1,
        expires_at=fold1,
    )
    assert lease_expiring_at_fold1.is_valid_at(fold0) is True

    # 30-minute window must NOT correlate alerts 60 minutes apart across the DST fold
    inc1, _, is_new1 = correlate_alert(
        _alert(fired_at=fold0),
        existing_incidents=(),
        window=timedelta(minutes=30),
        now=fold0,
    )
    assert is_new1 is True
    inc2, _, is_new2 = correlate_alert(
        _alert(fired_at=fold1),
        existing_incidents=(inc1,),
        window=timedelta(minutes=30),
        now=fold1,
    )
    assert is_new2 is True
    assert inc2.id != inc1.id

    # 90-minute window DOES correlate across the DST fold and advances last_seen_at to fold1
    inc3, _, is_new3 = correlate_alert(
        _alert(fired_at=fold1),
        existing_incidents=(inc1,),
        window=timedelta(minutes=90),
        now=fold1,
    )
    assert is_new3 is False
    assert inc3.id == inc1.id
    assert inc3.last_seen_at.astimezone(UTC) == fold1.astimezone(UTC)


def test_stale_lease_fence_rejected_and_cannot_override_newer_lease() -> None:
    inc = _new_incident()
    newer_lease = OwnerLease(
        owner_id="worker-2",
        token="tok-2",
        fence=2,
        expires_at=T0 + timedelta(seconds=300),
    )
    stale_lease = OwnerLease(
        owner_id="worker-1",
        token="tok-1",
        fence=1,
        expires_at=T0 + timedelta(seconds=600),
    )
    conflicting_same_fence = OwnerLease(
        owner_id="worker-3",
        token="tok-different",
        fence=2,
        expires_at=T0 + timedelta(seconds=600),
    )

    inc, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="w2", owner_lease=newer_lease),
    )
    inc, _ = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=T0, actor="w2", evidence_refs=(_evidence(T0),)),
    )
    inc, _ = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(now=T0, actor="w2", remediation_plan=_plan(now=T0)),
    )
    awaiting, _ = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=T0, actor="w2"),
    )

    # Lower fence cannot start remediation
    with pytest.raises(GuardViolationError) as exc_stale:
        transition(
            awaiting,
            IncidentState.REMEDIATING,
            TransitionContext(
                now=T0 + timedelta(seconds=5),
                actor="w1",
                owner_lease=stale_lease,
                remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
            ),
        )
    assert exc_stale.value.failed_guards == ("has_valid_lease",)

    # Same fence with different token is also rejected
    with pytest.raises(GuardViolationError) as exc_conflict:
        transition(
            awaiting,
            IncidentState.REMEDIATING,
            TransitionContext(
                now=T0 + timedelta(seconds=5),
                actor="w3",
                owner_lease=conflicting_same_fence,
                remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
            ),
        )
    assert exc_conflict.value.failed_guards == ("has_valid_lease",)

    # Non-lease-guarded transition with stale ctx lease does NOT downgrade stored fence
    escalated, _ = transition(
        awaiting,
        IncidentState.ESCALATED,
        TransitionContext(
            now=T0 + timedelta(seconds=5),
            actor="human",
            reason="manual escalation",
            owner_lease=stale_lease,
        ),
    )
    assert escalated.owner_lease is not None
    assert escalated.owner_lease.fence == 2

    # Same-token renewal and strictly higher fence both succeed
    renewed_lease = newer_lease.model_copy(
        update={"expires_at": T0 + timedelta(seconds=600)}
    )
    remediating, _ = transition(
        awaiting,
        IncidentState.REMEDIATING,
        TransitionContext(
            now=T0 + timedelta(seconds=10),
            actor="w2",
            owner_lease=renewed_lease,
            remediation_plan=_plan(approved=True, policy_passed=True, now=T0),
        ),
    )
    assert remediating.owner_lease == renewed_lease

    higher_lease = OwnerLease(
        owner_id="worker-4",
        token="tok-4",
        fence=3,
        expires_at=T0 + timedelta(seconds=900),
    )
    resolved, _ = transition(
        remediating,
        IncidentState.RESOLVED,
        TransitionContext(
            now=T0 + timedelta(seconds=20),
            actor="w4",
            owner_lease=higher_lease,
        ),
    )
    assert resolved.owner_lease == higher_lease


def test_fingerprint_encoding_is_unambiguous_with_special_separators() -> None:
    fp1 = compute_fingerprint(_alert(alertname="a\x1fb", namespace="c", service="d"))
    fp2 = compute_fingerprint(_alert(alertname="a", namespace="b\x1fc", service="d"))
    assert fp1 != fp2


def test_fingerprint_unicode_strip_lower_contract() -> None:
    fp_upper = compute_fingerprint(
        _alert(alertname="  CAFÉ ", namespace="straße", service="Checkout")
    )
    fp_lower = compute_fingerprint(
        _alert(alertname="café", namespace="  Straße  ", service="checkout")
    )
    assert fp_upper == fp_lower
    assert compute_fingerprint(_alert(alertname="straße")) != compute_fingerprint(
        _alert(alertname="strasse")
    )


def test_source_alert_metadata_is_immutable_and_serializes_as_dict() -> None:
    caller_labels = {"env": "prod"}
    caller_annotations = {"summary": "high 5xx"}
    alert = SourceAlert(
        alertname="HighErrorRate",
        namespace="victim",
        service="checkout",
        fired_at=T0,
        labels=caller_labels,
        annotations=caller_annotations,
    )
    inc, _, _ = correlate_alert(alert, (), timedelta(minutes=5), now=T0)

    # Mutating caller's original dict must not mutate stored alert
    caller_labels["env"] = "mutated"
    caller_annotations["summary"] = "mutated"
    assert inc.source_alerts[0].labels["env"] == "prod"
    assert inc.source_alerts[0].annotations["summary"] == "high 5xx"

    # Direct mutation on alert mapping raises TypeError
    with pytest.raises(TypeError):
        inc.source_alerts[0].labels["env"] = "staging"  # type: ignore[index]

    # Serializes back to plain dict[str, str]
    dumped = inc.model_dump()
    assert dumped["source_alerts"][0]["labels"] == {"env": "prod"}
    assert type(dumped["source_alerts"][0]["labels"]) is dict


def test_blank_approver_rejected_even_when_approved_at_is_none() -> None:
    with pytest.raises(ValidationError, match="approved_by"):
        RemediationPlan(
            plan_id="p-1",
            summary="Restart pod",
            actions=("kubectl delete pod x",),
            approved_by="   ",
            approved_at=None,
        )


def test_same_fence_token_with_earlier_expiry_is_rejected_as_stale() -> None:
    inc = _new_incident()
    extended_lease = OwnerLease(
        owner_id="worker-1",
        token="tok-1",
        fence=2,
        expires_at=T0 + timedelta(minutes=10),
    )
    older_expiry_lease = OwnerLease(
        owner_id="worker-1",
        token="tok-1",
        fence=2,
        expires_at=T0 + timedelta(minutes=5),
    )
    inc, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="w1", owner_lease=extended_lease),
    )

    with pytest.raises(GuardViolationError) as exc_info:
        transition(
            inc,
            IncidentState.DIAGNOSED,
            TransitionContext(
                now=T0 + timedelta(minutes=4),
                actor="w1",
                owner_lease=older_expiry_lease,
                evidence_refs=(_evidence(T0),),
            ),
        )
    assert exc_info.value.failed_guards == ("has_valid_lease",)


def test_superseded_plan_id_cannot_start_remediation() -> None:
    inc = _new_incident()
    plan_a_approved = RemediationPlan(
        plan_id="plan-A",
        summary="Old plan",
        actions=("kubectl rollout undo deploy/a",),
        approved_by="alice",
        approved_at=T0,
        policy_passed=True,
    )
    plan_b_pending = RemediationPlan(
        plan_id="plan-B",
        summary="Revised plan",
        actions=("kubectl rollout undo deploy/b",),
    )
    inc, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="w", owner_lease=_lease(T0)),
    )
    inc, _ = transition(
        inc,
        IncidentState.DIAGNOSED,
        TransitionContext(now=T0, actor="w", evidence_refs=(_evidence(T0),)),
    )
    inc, _ = transition(
        inc,
        IncidentState.REMEDIATION_PROPOSED,
        TransitionContext(now=T0, actor="w", remediation_plan=plan_b_pending),
    )
    awaiting, _ = transition(
        inc,
        IncidentState.AWAITING_APPROVAL,
        TransitionContext(now=T0, actor="w"),
    )

    with pytest.raises(GuardViolationError) as exc_info:
        transition(
            awaiting,
            IncidentState.REMEDIATING,
            TransitionContext(
                now=T0 + timedelta(seconds=5),
                actor="executor",
                remediation_plan=plan_a_approved,
            ),
        )
    assert "has_approved_plan" in exc_info.value.failed_guards


def test_reason_only_escalation_ignores_expired_higher_fence_candidate() -> None:
    inc = _new_incident()
    valid_fence2 = OwnerLease(
        owner_id="w2",
        token="tok-2",
        fence=2,
        expires_at=T0 + timedelta(minutes=10),
    )
    expired_fence3 = OwnerLease(
        owner_id="w3",
        token="tok-3",
        fence=3,
        expires_at=T0 - timedelta(seconds=1),
    )
    triaging, _ = transition(
        inc,
        IncidentState.TRIAGING,
        TransitionContext(now=T0, actor="w2", owner_lease=valid_fence2),
    )
    escalated, _ = transition(
        triaging,
        IncidentState.ESCALATED,
        TransitionContext(
            now=T0 + timedelta(seconds=5),
            actor="human",
            reason="needs review",
            owner_lease=expired_fence3,
        ),
    )
    # Escalation must preserve fence 2 rather than storing unvalidated expired fence 3
    assert escalated.owner_lease == valid_fence2

    reassigned, _ = transition(
        escalated,
        IncidentState.TRIAGING,
        TransitionContext(
            now=T0 + timedelta(seconds=10),
            actor="w2",
            owner_lease=valid_fence2,
        ),
    )
    assert reassigned.state is IncidentState.TRIAGING
    assert reassigned.owner_lease == valid_fence2
