"""C.O.R.E. Stateless IP Shield (POP_T_154) and synthetic secret guard."""

from __future__ import annotations

from pathlib import Path


class ClientPathViolationError(ValueError):
    """Raised when a target path violates C.O.R.E. repository isolation."""


class ClientPathShield:
    """Prevents writing runtime databases or client artifacts inside protected repositories."""

    @staticmethod
    def default_db_path(filename: str = "twl_gateway.db") -> Path:
        """Return isolated local database path under ~/.twl-gateway/."""
        if not filename or "/" in filename or "\\" in filename:
            raise ValueError("filename must be a simple file name")
        return Path.home() / ".twl-gateway" / filename

    @staticmethod
    def validate_output_path(
        target: Path,
        repo_root: Path | None = None,
        allow_client_ops: bool = True,
    ) -> Path:
        """Verify target path does not write inside the gateway repo or sibling core repo."""
        resolved_target = target.expanduser().resolve()
        resolved_repo = (
            repo_root.expanduser().resolve()
            if repo_root is not None
            else Path(__file__).resolve().parents[3]
        )
        core_root = resolved_repo.parent / "core"

        if resolved_target == resolved_repo or resolved_target.is_relative_to(resolved_repo):
            raise ClientPathViolationError(
                f"Refusing to write inside gateway repository: {resolved_target}"
            )

        if resolved_target == core_root or resolved_target.is_relative_to(core_root):
            raise ClientPathViolationError(
                f"Refusing to write inside protected C.O.R.E. repository: {resolved_target}"
            )

        operations_clients = resolved_repo.parent / "operations" / "Clientes"
        if not allow_client_ops and resolved_target.is_relative_to(operations_clients):
            raise ClientPathViolationError(
                f"Client operations path disabled for this call: {resolved_target}"
            )

        return resolved_target


class SecretGuard:
    """Rejects live production gateway credentials in stateless Open-Core execution."""

    LIVE_PATTERNS: tuple[str, ...] = (
        "sk_live_",
        "pk_live_",
        "rk_live_",
        "whsec_live_",
        "APP_USR-",
    )

    @classmethod
    def assert_synthetic_secret(cls, secret: str) -> None:
        """Raise LiveSecretDetectedError if secret is empty or matches a live key pattern."""
        from twl_gateway.security.errors import LiveSecretDetectedError

        if not secret or not secret.strip():
            raise LiveSecretDetectedError("Webhook secret must not be empty")
        for pattern in cls.LIVE_PATTERNS:
            if pattern in secret:
                raise LiveSecretDetectedError(
                    f"Live production credential pattern '{pattern}' is forbidden; "
                    "use ephemeral synthetic test secrets only"
                )
