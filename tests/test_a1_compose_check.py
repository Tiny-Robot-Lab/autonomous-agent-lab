"""Runbook Amendment A1 checker (A1-S1) tests.

Deterministic and offline. The positive control uses byte copies of the two
published ``compose.release.yaml`` files (pinned by SHA-256 to the published
manifests' ``release_compose_sha256``). No network, host, secret or registry.
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts import candidate_a1_check as a1

FIXTURES = Path(__file__).parent / "fixtures" / "a1_compose"
OLD_COMPOSE_SHA256 = "bd20c1882528afa9688d205229bf062d1e7de31f6069c9e9f84eaa37c2534e9a"
NEW_COMPOSE_SHA256 = "fb538660ed28611d1a1b6d9fee3a6dcb3324ec88ef9c07d2756a2d40d75d564b"
NEW_CANDIDATE_ID = a1.A1_NEW_CANDIDATE_ID
REDIS_BLOCK = {"repository": "docker.io/library/redis", "index_digest": "sha256:" + "a" * 64}
REDIS_CONTRACT = {"secret_contract_version": 1, "redis_acl_template_sha256": "b" * 64}
KEY = a1.PASS_THROUGH_KEY


def _load(name: str) -> dict[str, Any]:
    return yaml.safe_load((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.fixture
def old() -> dict[str, Any]:
    return _load("old.compose.release.yaml")


@pytest.fixture
def new() -> dict[str, Any]:
    return _load("new.compose.release.yaml")


def _write_bundle(
    root: Path,
    name: str,
    *,
    candidate_id: str,
    source: str,
    compose: bytes,
    manifest_sha: str | None = None,
    redis_block: dict[str, Any] | None = None,
    redis_contract: dict[str, Any] | None = None,
) -> Path:
    bundle = root / name
    bundle.mkdir()
    (bundle / "compose.release.yaml").write_bytes(compose)
    manifest = {
        "candidate_id": candidate_id,
        "source": {"commit": source},
        "release_compose_sha256": manifest_sha or hashlib.sha256(compose).hexdigest(),
        "redis": redis_block or REDIS_BLOCK,
        "rollback": redis_contract or REDIS_CONTRACT,
    }
    (bundle / "candidate-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return bundle


def _fixture_bundles(tmp_path: Path, **overrides: Any) -> tuple[Path, Path]:
    old_bytes = (FIXTURES / "old.compose.release.yaml").read_bytes()
    new_bytes = overrides.pop("new_bytes", (FIXTURES / "new.compose.release.yaml").read_bytes())
    old_bundle = _write_bundle(
        tmp_path,
        "old",
        candidate_id=overrides.get("old_id", a1.A1_OLD_CANDIDATE_ID),
        source=overrides.get("old_source", a1.A1_OLD_SOURCE_COMMIT),
        compose=old_bytes,
    )
    new_bundle = _write_bundle(
        tmp_path,
        "new",
        candidate_id=overrides.get("new_id", NEW_CANDIDATE_ID),
        source=overrides.get("new_source", a1.A1_NEW_SOURCE_COMMIT),
        compose=new_bytes,
        manifest_sha=overrides.get("new_manifest_sha"),
        redis_block=overrides.get("new_redis_block"),
        redis_contract=overrides.get("new_redis_contract"),
    )
    return old_bundle, new_bundle


def test_fixtures_are_the_published_bytes() -> None:
    for name, expected in (
        ("old.compose.release.yaml", OLD_COMPOSE_SHA256),
        ("new.compose.release.yaml", NEW_COMPOSE_SHA256),
    ):
        assert hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() == expected


def test_published_pair_differs_only_by_the_reviewed_pass_through(
    old: dict[str, Any], new: dict[str, Any]
) -> None:
    assert a1.compose_difference_violations(old, new) == []


def test_negative_control_identical_documents_fail(old: dict[str, Any]) -> None:
    assert a1.compose_difference_violations(old, copy.deepcopy(old))


def _mutate(new: dict[str, Any], name: str) -> None:
    services = new["services"]
    env = services["orchestrator"]["environment"]
    if name == "extra_env_key":
        env["EXTRA_KEY"] = None
    elif name == "non_null_value":
        env[KEY] = ""
    elif name == "string_value":
        env[KEY] = "x"
    elif name == "changed_env_value":
        env["APP_ENV"] = "production"
    elif name == "removed_env_key":
        del env["REDIS_USERNAME"]
    elif name == "wrong_position":
        services["orchestrator"]["environment"] = {KEY: None, **{k: v for k, v in env.items() if k != KEY}}
    elif name == "wrong_service":
        del env[KEY]
        services["worker"]["environment"][KEY] = None
    elif name == "restart_policy":
        services["worker"]["restart"] = "no"
    elif name == "redis_command":
        services["redis"]["command"] = [*services["redis"]["command"], "--save", ""]
    elif name == "redis_mount":
        services["redis"]["volumes"] = [*services["redis"]["volumes"], "/host:/x"]
    elif name == "secret_mapping":
        services["orchestrator"]["secrets"] = services["orchestrator"]["secrets"][:1]
    elif name == "added_port":
        services["worker"]["ports"] = ["127.0.0.1:9000:9000"]
    elif name == "added_service":
        services["cloudflared"] = {"image": "x@sha256:" + "0" * 64}
    elif name == "removed_service":
        del services["analysis-agent"]
    elif name == "top_level_block":
        new["configs"] = {}
    elif name == "missing_image":
        del services["worker"]["image"]
    elif name == "environment_as_list":
        services["orchestrator"]["environment"] = [f"{k}" for k in env]
    else:  # pragma: no cover - guards the parametrization
        raise AssertionError(name)


MUTATIONS = [
    "extra_env_key",
    "non_null_value",
    "string_value",
    "changed_env_value",
    "removed_env_key",
    "wrong_position",
    "wrong_service",
    "restart_policy",
    "redis_command",
    "redis_mount",
    "secret_mapping",
    "added_port",
    "added_service",
    "removed_service",
    "top_level_block",
    "missing_image",
    "environment_as_list",
]


@pytest.mark.parametrize("mutation", MUTATIONS)
def test_any_additional_difference_fails_closed(
    old: dict[str, Any], new: dict[str, Any], mutation: str
) -> None:
    _mutate(new, mutation)
    assert a1.compose_difference_violations(old, new)


def test_image_lines_may_differ(old: dict[str, Any], new: dict[str, Any]) -> None:
    new["services"]["worker"]["image"] = "ghcr.io/example/worker@sha256:" + "1" * 64
    assert a1.compose_difference_violations(old, new) == []


def test_old_already_defining_the_key_fails(old: dict[str, Any], new: dict[str, Any]) -> None:
    old["services"]["orchestrator"]["environment"][KEY] = None
    assert a1.compose_difference_violations(old, new)


def test_violations_never_echo_values(old: dict[str, Any], new: dict[str, Any]) -> None:
    secret = "do-not-print-this-value"
    new["services"]["orchestrator"]["environment"]["APP_ENV"] = secret
    new["services"]["worker"]["restart"] = secret
    assert all(secret not in v for v in a1.compose_difference_violations(old, new))


def test_cli_passes_on_matching_bundles(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    old_bundle, new_bundle = _fixture_bundles(tmp_path)
    assert a1.main([str(old_bundle), str(new_bundle)]) == 0
    out = capsys.readouterr().out
    assert out.startswith("OK:")
    assert OLD_COMPOSE_SHA256 in out and NEW_COMPOSE_SHA256 in out


def test_cli_negative_control_old_against_old(tmp_path: Path) -> None:
    old_bundle, _ = _fixture_bundles(tmp_path)
    twin = _write_bundle(
        tmp_path,
        "twin",
        candidate_id="20261299-99f7bdf11add-r1",
        source=a1.A1_NEW_SOURCE_COMMIT,
        compose=(FIXTURES / "old.compose.release.yaml").read_bytes(),
    )
    assert a1.main([str(old_bundle), str(twin)]) == 1


@pytest.mark.parametrize(
    "overrides",
    [
        {"new_source": "0" * 40},
        {"old_source": "0" * 40},
        {"old_id": "20261209-000000000000-r1"},
        {"new_id": a1.A1_OLD_CANDIDATE_ID},
        {"new_id": "20261221-99f7bdf11add-r1"},
        {"new_manifest_sha": "0" * 64},
        {"new_redis_block": {**REDIS_BLOCK, "index_digest": "sha256:" + "c" * 64}},
        {"new_redis_contract": {**REDIS_CONTRACT, "secret_contract_version": 2}},
        {"new_redis_contract": {**REDIS_CONTRACT, "redis_acl_template_sha256": "d" * 64}},
    ],
)
def test_cli_rejects_identity_mismatches(tmp_path: Path, overrides: dict[str, Any]) -> None:
    old_bundle, new_bundle = _fixture_bundles(tmp_path, **overrides)
    assert a1.main([str(old_bundle), str(new_bundle)]) == 1


def test_cli_rejects_a_compose_that_is_not_the_pinned_bytes(tmp_path: Path) -> None:
    # Semantically identical (a comment only) but not the published bytes.
    changed = (FIXTURES / "new.compose.release.yaml").read_bytes() + b"# changed\n"
    old_bundle, new_bundle = _fixture_bundles(tmp_path, new_bytes=changed)
    assert a1.main([str(old_bundle), str(new_bundle)]) == 1


def test_cli_rejects_duplicate_yaml_keys(tmp_path: Path) -> None:
    text = (FIXTURES / "new.compose.release.yaml").read_text(encoding="utf-8")
    duplicated = text.replace(
        f"      {KEY}: null\n", f"      {KEY}: null\n      {KEY}: null\n", 1
    )
    assert duplicated != text
    with pytest.raises(yaml.YAMLError):
        yaml.load(duplicated, Loader=a1._UniqueKeyLoader)
    old_bundle, new_bundle = _fixture_bundles(tmp_path, new_bytes=duplicated.encode("utf-8"))
    assert a1.main([str(old_bundle), str(new_bundle)]) == 1


def test_cli_fails_on_missing_input_and_bad_usage(tmp_path: Path) -> None:
    assert a1.main([str(tmp_path / "absent"), str(tmp_path / "absent2")]) == 1
    assert a1.main([]) == 2


def test_checker_reads_only_and_uses_no_network_or_repo_imports() -> None:
    source = (Path(a1.__file__)).read_text(encoding="utf-8")
    for forbidden in ("import socket", "import subprocess", "import requests", "import httpx", "from scripts", "os.environ", "getenv"):
        assert forbidden not in source
