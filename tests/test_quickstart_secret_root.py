"""The environment template and quickstart must satisfy the required Redis secret root."""

import posixpath
import re
from pathlib import Path

import yaml

from scripts.generate_redis_secrets import DEFAULT_SECRET_DIRECTORY

REPO_ROOT = Path(__file__).resolve().parents[1]
VARIABLE = "TINY_AGENT_LAB_REDIS_SECRET_ROOT"
ASSIGNMENT = f"{VARIABLE}=./.secrets/redis"


def _template_value() -> str:
    lines = (REPO_ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    active = [line for line in lines if line.startswith(f"{VARIABLE}=")]
    assert active == [ASSIGNMENT]
    return active[0].split("=", 1)[1]


def test_template_points_every_compose_secret_at_the_generator_directory() -> None:
    value = _template_value()
    compose = yaml.safe_load((REPO_ROOT / "compose.yaml").read_text(encoding="utf-8"))
    # Matching only the ":?" form also keeps a silent default from being introduced.
    required = re.compile(r"^\$\{" + VARIABLE + r":\?[^}]*\}")

    assert compose["secrets"]
    for name, secret in compose["secrets"].items():
        resolved, count = required.subn(value, secret["file"])
        assert count == 1, name
        relative = posixpath.normpath(resolved)
        assert (REPO_ROOT / relative).is_relative_to(DEFAULT_SECRET_DIRECTORY / "current"), name


def test_quickstart_documents_the_setting_and_its_limits() -> None:
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    quickstart = readme.split("\n## Start\n", 1)[1].split("\n## ", 1)[0]

    assert ASSIGNMENT in quickstart
    assert "If you already have a `.env`" in quickstart
    assert "by hand" in quickstart
    assert "absolute host path" in quickstart
