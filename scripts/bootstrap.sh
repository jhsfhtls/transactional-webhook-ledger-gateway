#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ ! -d ".venv" ]]; then
  if command -v uv >/dev/null 2>&1; then
    uv venv .venv --python 3.12
  else
    python3 -m venv .venv
  fi
fi

if command -v uv >/dev/null 2>&1; then
  uv pip install --python ".venv/bin/python" -e ".[dev]"
else
  ".venv/bin/python" -m pip install --upgrade pip
  ".venv/bin/python" -m pip install -e ".[dev]"
fi

mkdir -p "$HOME/.twl-gateway"

".venv/bin/ruff" check .
".venv/bin/mypy" --strict src tests scripts
".venv/bin/pytest" --cov=twl_gateway --cov-fail-under=90 -v
