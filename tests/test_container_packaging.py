"""Tests for container packaging and dependency boundaries."""

import importlib
import re
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent

APP_OWNERSHIP = "10001:10001"

# Runtime source trees each application image must contain, as
# (build-context source, image destination) pairs. These boundaries are
# load-bearing: the analysis agent must not gain the policy package and the
# orchestrator must stay limited to contracts plus its own service source.
EXPECTED_RUNTIME_COPIES = {
    "services/orchestrator/Dockerfile": [
        ("packages/contracts/src", "/app/contracts"),
        ("services/orchestrator/src", "/app/src"),
    ],
    "services/worker/Dockerfile": [
        ("packages/contracts/src", "/app/contracts"),
        ("packages/policy/src", "/app/policy"),
        ("packages/infrastructure/src", "/app/infrastructure"),
        ("services/worker/src", "/app/src"),
    ],
    "services/research_agent/Dockerfile": [
        ("packages/contracts/src", "/app/contracts"),
        ("packages/policy/src", "/app/policy"),
        ("packages/infrastructure/src", "/app/infrastructure"),
        ("services/research_agent/src", "/app/src"),
    ],
    "services/analysis_agent/Dockerfile": [
        ("packages/contracts/src", "/app/contracts"),
        ("packages/infrastructure/src", "/app/infrastructure"),
        ("services/analysis_agent/src", "/app/src"),
    ],
}

_RUNTIME_DESTINATIONS = ("/app/contracts", "/app/policy", "/app/infrastructure", "/app/src")


def _read_dockerfile(relative_path: str) -> str:
    return (REPO_ROOT / relative_path).read_text()


def _runtime_copy_lines(dockerfile: str) -> list[str]:
    return [
        line.strip()
        for line in dockerfile.splitlines()
        if line.strip().startswith("COPY ")
        and any(destination in line for destination in _RUNTIME_DESTINATIONS)
    ]


def _runtime_copy_line_numbers(lines: list[str]) -> list[int]:
    return [
        index
        for index, line in enumerate(lines)
        if line.strip().startswith("COPY ")
        and any(destination in line for destination in _RUNTIME_DESTINATIONS)
    ]


def _assert_normalization_follows_runtime_copies(
    dockerfile: str, relative_path: str
) -> None:
    lines = dockerfile.splitlines()
    expected = EXPECTED_RUNTIME_COPIES[relative_path]
    roots = " ".join(destination for _, destination in expected)
    copy_line_numbers = _runtime_copy_line_numbers(lines)
    assert len(copy_line_numbers) == len(expected)
    normalization_starts = [
        index
        for index, line in enumerate(lines)
        if f"find {roots} -type d -exec chmod 0750" in line
    ]
    assert len(normalization_starts) == 1
    # The normalization must run after the final runtime COPY; placed before
    # the COPYs it would leave host checkout modes intact in the image, so no
    # runtime COPY may appear after the normalization step either.
    assert normalization_starts[0] > max(copy_line_numbers), (
        f"{relative_path}: permission normalization must follow all runtime COPYs"
    )


@pytest.mark.parametrize("relative_path", sorted(EXPECTED_RUNTIME_COPIES))
def test_application_dockerfiles_copy_runtime_trees_with_app_ownership(
    relative_path: str,
) -> None:
    expected = [
        f"COPY --chown={APP_OWNERSHIP} {source} {destination}"
        for source, destination in EXPECTED_RUNTIME_COPIES[relative_path]
    ]
    assert _runtime_copy_lines(_read_dockerfile(relative_path)) == expected


@pytest.mark.parametrize("relative_path", sorted(EXPECTED_RUNTIME_COPIES))
def test_application_dockerfiles_normalize_runtime_permissions(
    relative_path: str,
) -> None:
    dockerfile = _read_dockerfile(relative_path)
    roots = " ".join(
        destination for _, destination in EXPECTED_RUNTIME_COPIES[relative_path]
    )
    # Directories keep traversal permission while regular files stay
    # non-executable, independently of host checkout modes.
    assert f"find {roots} -type d -exec chmod 0750" in dockerfile
    assert f"find {roots} -type f -exec chmod 0640" in dockerfile
    # No other octal mode may appear: a recursive file-only mode would strip
    # directory traversal, and any exec bit would exceed the approved policy.
    assert re.findall(r"chmod\s+([0-7]{3,4})", dockerfile) == ["0750", "0640"]
    assert "chmod +x" not in dockerfile
    _assert_normalization_follows_runtime_copies(dockerfile, relative_path)


def test_worker_dockerfile_packaging() -> None:
    dockerfile = _read_dockerfile("services/worker/Dockerfile")

    env_line = next(line for line in dockerfile.splitlines() if "PYTHONPATH=" in line)
    assert "PYTHONPATH=/app/src:/app/contracts:/app/policy:/app/infrastructure" in env_line


def test_research_agent_dockerfile_packaging() -> None:
    dockerfile = _read_dockerfile("services/research_agent/Dockerfile")

    env_line = next(line for line in dockerfile.splitlines() if "PYTHONPATH=" in line)
    assert "PYTHONPATH=/app/src:/app/contracts:/app/policy:/app/infrastructure" in env_line


def test_analysis_agent_dockerfile_packaging() -> None:
    dockerfile = _read_dockerfile("services/analysis_agent/Dockerfile")

    env_line = next(line for line in dockerfile.splitlines() if "PYTHONPATH=" in line)
    assert "PYTHONPATH=/app/src:/app/contracts:/app/infrastructure" in env_line
    # Analysis Agent uses the shared completion client but not the policy package.
    assert "packages/policy" not in dockerfile
    assert "/app/policy" not in env_line


def test_orchestrator_dockerfile_preserves_boundaries() -> None:
    dockerfile = _read_dockerfile("services/orchestrator/Dockerfile")
    lines = dockerfile.splitlines()

    assert not any("packages/policy" in line for line in lines)
    assert not any("packages/infrastructure" in line for line in lines)
    env_line = next(line for line in lines if "PYTHONPATH=" in line)
    assert "PYTHONPATH=/app/src:/app/contracts" in env_line
    assert "/app/policy" not in env_line
    assert "/app/infrastructure" not in env_line
    # The presentation asset is served by reading the file; the Dockerfile must
    # not grant it (or any runtime file) executable permission.
    assert "index.html" not in dockerfile


def test_agent_infrastructure_does_not_require_mcp_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    """Importing agent_infrastructure must not require the optional MCP SDK."""
    monkeypatch.setitem(sys.modules, "mcp", None)
    monkeypatch.setitem(sys.modules, "mcp.types", None)
    for mod in list(sys.modules):
        if mod.startswith("agent_infrastructure.mcp"):
            monkeypatch.delitem(sys.modules, mod, raising=False)

    import agent_infrastructure

    reloaded = importlib.reload(agent_infrastructure)
    assert hasattr(reloaded, "InMemoryToolRegistry")
    assert not hasattr(reloaded, "McpClient")
    assert not hasattr(reloaded, "McpTool")
    assert not hasattr(reloaded, "McpServerConfig")

    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("agent_infrastructure.mcp")


def test_mcp_dependency_isolation_in_service_requirements() -> None:
    """MCP SDK is only packaged in services that actively run MCP adapters."""
    research_reqs = (REPO_ROOT / "services" / "research_agent" / "requirements.txt").read_text()
    orchestrator_reqs = (REPO_ROOT / "services" / "orchestrator" / "requirements.txt").read_text()
    worker_reqs = (REPO_ROOT / "services" / "worker" / "requirements.txt").read_text()

    assert "mcp>=2.3.0,<3.0.0" in research_reqs
    assert "mcp" not in orchestrator_reqs
    assert "mcp>=2.3.0,<3.0.0" in worker_reqs


def test_cloudflare_model_default_consistency() -> None:
    expected_model = "@cf/mistralai/mistral-small-3.1-24b-instruct"
    deprecated_model = "@cf/meta/llama-3.1-8b-instruct"

    # 1. .env.example uses the Mistral model
    env_example = (REPO_ROOT / ".env.example").read_text()
    assert f"CLOUDFLARE_AI_MODEL={expected_model}" in env_example
    assert deprecated_model not in env_example

    # 2. compose.yaml reconciles both Worker and Research Agent to the same fallback default
    compose_yaml = (REPO_ROOT / "compose.yaml").read_text()
    expected_compose_entry = f"CLOUDFLARE_AI_MODEL: ${{CLOUDFLARE_AI_MODEL:-{expected_model}}}"
    assert compose_yaml.count(expected_compose_entry) >= 2
    assert deprecated_model not in compose_yaml

    # 3. Python runtime defaults use the Mistral model
    from agent_infrastructure.cloudflare_probe import (
        DEFAULT_CLOUDFLARE_AI_MODEL as PROBE_DEFAULT,
    )
    from research_agent.infrastructure.cloudflare_inference import (
        DEFAULT_CLOUDFLARE_AI_MODEL as RESEARCH_DEFAULT,
    )
    from worker.infrastructure.cloudflare_inference import (
        DEFAULT_CLOUDFLARE_AI_MODEL as WORKER_DEFAULT,
    )

    assert PROBE_DEFAULT == expected_model
    assert WORKER_DEFAULT == expected_model
    assert RESEARCH_DEFAULT == expected_model

    # 4. No committed runtime default remains the deprecated model
    assert PROBE_DEFAULT != deprecated_model
    assert WORKER_DEFAULT != deprecated_model
    assert RESEARCH_DEFAULT != deprecated_model
