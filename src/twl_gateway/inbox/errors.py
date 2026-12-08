"""Typed exceptions for durable webhook inbox and aggregate lease locking."""


class InboxError(Exception):
    """Base exception for webhook inbox and lease operations."""


class PayloadTamperingConflictError(InboxError):
    """Raised when an existing provider_event_id arrives with a different payload hash."""

    http_status: int = 409
    error_code: str = "PAYLOAD_TAMPERING_CONFLICT"


class LeaseAcquisitionError(InboxError):
    """Raised when an aggregate lease cannot be acquired or is invalid."""


class OptimisticLockConflictError(InboxError):
    """Raised when optimistic payment version check fails on concurrent update."""


class InvalidStateTransitionError(InboxError):
    """Raised when an event violates the payment state machine."""
