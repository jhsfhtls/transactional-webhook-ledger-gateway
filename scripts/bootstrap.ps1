$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $RepoRoot
try {
    if (-not (Test-Path ".venv")) {
        if (Get-Command uv -ErrorAction SilentlyContinue) {
            uv venv .venv --python 3.12
        } else {
            python -m venv .venv
        }
    }

    $VenvPy = Join-Path $RepoRoot ".venv\Scripts\python.exe"
    if (Get-Command uv -ErrorAction SilentlyContinue) {
        uv pip install --python $VenvPy -e ".[dev]"
    } else {
        & $VenvPy -m pip install --upgrade pip
        & $VenvPy -m pip install -e ".[dev]"
    }

    $RuntimeDir = Join-Path $HOME ".twl-gateway"
    New-Item -ItemType Directory -Force -Path $RuntimeDir | Out-Null

    & (Join-Path $RepoRoot ".venv\Scripts\ruff.exe") check .
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    & (Join-Path $RepoRoot ".venv\Scripts\mypy.exe") --strict src tests scripts
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    & (Join-Path $RepoRoot ".venv\Scripts\pytest.exe") --cov=twl_gateway --cov-fail-under=90 -v
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
finally {
    Pop-Location
}
