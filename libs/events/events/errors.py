from __future__ import annotations


class EventError(Exception):
    """Base error for event wire-contract operations."""


class UnknownEventTypeError(EventError):
    """Raised when an event_type is not registered."""


class EventDeserializationError(EventError):
    """Raised when a wire payload or Message cannot be deserialized."""


class SchemaVersionMismatchError(EventDeserializationError):
    """Raised when Message.schema_version disagrees with payload schema_version."""


class UpcastCycleError(EventError):
    """Raised when an upcaster chain loops back to a previously visited version."""
