from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def _validate_tz_aware_utc(value: Any) -> datetime:
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
    elif isinstance(value, datetime):
        parsed = value
    else:
        # Pydantic v2 field validators only convert ValueError into ValidationError.
        raise ValueError(  # noqa: TRY004
            "timestamp must be a datetime or ISO-8601 string"
        )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return parsed.astimezone(UTC)


def _validate_str_dict(value: Any) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ValueError(  # noqa: TRY004
            "mapping must be a JSON object of string keys and values"
        )
    for k, v in value.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise ValueError(  # noqa: TRY004
                "mapping keys and values must be strings"
            )
    return value


class AlertmanagerAlert(BaseModel):
    """Single alert instance inside a Prometheus Alertmanager v4 webhook payload."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    status: Literal["firing", "resolved"]
    labels: dict[str, str]
    annotations: dict[str, str] = Field(default_factory=dict)
    startsAt: datetime
    endsAt: datetime | None = None
    generatorURL: str | None = None
    fingerprint: str | None = None

    @field_validator("labels", "annotations", mode="before")
    @classmethod
    def _validate_mappings(cls, value: Any) -> dict[str, str]:
        return _validate_str_dict(value)

    @field_validator("startsAt", mode="before")
    @classmethod
    def _validate_starts_at(cls, value: Any) -> datetime:
        return _validate_tz_aware_utc(value)

    @field_validator("endsAt", mode="before")
    @classmethod
    def _validate_ends_at(cls, value: Any) -> datetime | None:
        if value is None:
            return None
        return _validate_tz_aware_utc(value)


class AlertmanagerWebhookPayload(BaseModel):
    """Top-level Prometheus Alertmanager v4 webhook payload."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    alerts: list[AlertmanagerAlert]
    receiver: str | None = None
    status: Literal["firing", "resolved"] | None = None
    groupLabels: dict[str, str] = Field(default_factory=dict)
    commonLabels: dict[str, str] = Field(default_factory=dict)
    commonAnnotations: dict[str, str] = Field(default_factory=dict)
    groupKey: str | None = None
    version: str | None = None

    @field_validator("groupLabels", "commonLabels", "commonAnnotations", mode="before")
    @classmethod
    def _validate_top_level_mappings(cls, value: Any) -> dict[str, str]:
        return _validate_str_dict(value)

    @model_validator(mode="after")
    def _validate_alertnames(self) -> AlertmanagerWebhookPayload:
        for idx, alert in enumerate(self.alerts):
            merged = {**self.commonLabels, **alert.labels}
            alertname = merged.get("alertname", "").strip()
            if not alertname:
                raise ValueError(
                    f"alerts[{idx}].labels.alertname must be a non-empty string"
                )
        return self
