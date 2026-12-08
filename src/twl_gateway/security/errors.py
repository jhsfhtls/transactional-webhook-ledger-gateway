"""Typed security exceptions with explicit HTTP status mappings."""


class WebhookSecurityError(Exception):
    """Base exception for webhook edge security and secret policy violations."""

    http_status: int = 400
    error_code: str = "WEBHOOK_SECURITY_ERROR"

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        error_code: str | None = None,
    ) -> None:
        super().__init__(message)
        if http_status is not None:
            self.http_status = http_status
        if error_code is not None:
            self.error_code = error_code


class InvalidSignatureError(WebhookSecurityError):
    """Raised when HMAC-SHA256 signature verification fails."""

    http_status = 401
    error_code = "INVALID_SIGNATURE"


class ExpiredTimestampError(WebhookSecurityError):
    """Raised when webhook timestamp falls outside the anti-replay window."""

    http_status = 400
    error_code = "EXPIRED_TIMESTAMP"


class PayloadTooLargeError(WebhookSecurityError):
    """Raised when raw webhook body exceeds the configured byte limit."""

    http_status = 413
    error_code = "PAYLOAD_TOO_LARGE"


class MissingHeaderError(WebhookSecurityError):
    """Raised when a required authentication header is missing."""

    http_status = 400
    error_code = "MISSING_HEADER"


class UnsupportedProviderError(WebhookSecurityError):
    """Raised when the requested webhook provider profile is not configured or supported."""

    http_status = 400
    error_code = "UNSUPPORTED_PROVIDER"


class LiveSecretDetectedError(WebhookSecurityError):
    """Raised when a live production credential pattern is detected in stateless mode."""

    http_status = 400
    error_code = "LIVE_SECRET_DETECTED"
