"""Unit tests for ClientPathShield and SecretGuard (POP_T_154)."""

from __future__ import annotations

from pathlib import Path

import pytest

from twl_gateway.security.errors import LiveSecretDetectedError
from twl_gateway.shield import ClientPathShield, ClientPathViolationError, SecretGuard


def test_default_db_path_uses_home_hidden_dir() -> None:
    db_path = ClientPathShield.default_db_path()
    assert db_path.parent == Path.home() / ".twl-gateway"
    assert db_path.name == "twl_gateway.db"


def test_default_db_path_rejects_nested_segments() -> None:
    with pytest.raises(ValueError):
        ClientPathShield.default_db_path("sub/ledger.db")


def test_validate_output_path_blocks_repo_and_core_paths(tmp_path: Path) -> None:
    fake_gitops = tmp_path / "GitOps"
    fake_repo = fake_gitops / "transactional-webhook-ledger-gateway"
    fake_core = fake_gitops / "core"
    fake_repo.mkdir(parents=True)
    fake_core.mkdir(parents=True)

    with pytest.raises(ClientPathViolationError):
        ClientPathShield.validate_output_path(fake_repo / "data.db", repo_root=fake_repo)

    with pytest.raises(ClientPathViolationError):
        ClientPathShield.validate_output_path(fake_core / "output.json", repo_root=fake_repo)


def test_validate_output_path_allows_temp_and_operations_client_dir(tmp_path: Path) -> None:
    fake_gitops = tmp_path / "GitOps"
    fake_repo = fake_gitops / "transactional-webhook-ledger-gateway"
    client_out = fake_gitops / "operations" / "Clientes" / "Acme" / "recon.json"
    fake_repo.mkdir(parents=True)

    resolved_client = ClientPathShield.validate_output_path(client_out, repo_root=fake_repo)
    assert resolved_client == client_out.resolve()

    with pytest.raises(ClientPathViolationError):
        ClientPathShield.validate_output_path(
            client_out,
            repo_root=fake_repo,
            allow_client_ops=False,
        )


@pytest.mark.parametrize(
    "bad_secret",
    [
        "",
        "   ",
        "sk_live_51Abcdef123456",
        "pk_live_51Abcdef123456",
        "rk_live_51Abcdef123456",
        "whsec_live_123456",
        "APP_USR-123456-abcdef",
    ],
)
def test_secret_guard_rejects_live_or_empty_secrets(bad_secret: str) -> None:
    with pytest.raises(LiveSecretDetectedError):
        SecretGuard.assert_synthetic_secret(bad_secret)


@pytest.mark.parametrize(
    "synthetic_secret",
    [
        "whsec_test_synthetic_001",
        "twl_test_pix_secret_999",
        "TEST-123456-synthetic-mp",
    ],
)
def test_secret_guard_allows_synthetic_secrets(synthetic_secret: str) -> None:
    SecretGuard.assert_synthetic_secret(synthetic_secret)
