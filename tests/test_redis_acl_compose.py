"""Static Compose and ACL policy checks for the local Redis boundary."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = REPO_ROOT / "compose.yaml"
ACL_TEMPLATE = REPO_ROOT / "infrastructure" / "redis" / "users.acl.template"
REDIS_ENTRYPOINT = REPO_ROOT / "infrastructure" / "redis" / "redis-acl-entrypoint.sh"
HEALTHCHECK = REPO_ROOT / "infrastructure" / "redis" / "redis-healthcheck.sh"

ACL_IDENTITIES = (
    "orchestrator",
    "worker-1",
    "research-agent-1",
    "research-agent-2",
    "analysis-agent-1",
    "healthcheck",
)
EXPECTED_USERS = {
    "orchestrator": "redis_orchestrator",
    "worker-1": "redis_worker_1",
    "research-agent-1": "redis_research_agent_1",
    "research-agent-2": "redis_research_agent_2",
    "analysis-agent-1": "redis_analysis_agent_1",
}
ORCHESTRATOR_TASK_PATTERNS = {
    "~task.registration:*",
    "~task.status:*",
    "~task.lineage:*",
    "~task.input:*",
    "~task.authority:*",
    "~task.authority_grant:*",
    "~task.required_capability:*",
    "~task.children:*",
    "~task.artifact:*",
    "~task.artifacts:*",
    "~task.continuation:*",
    "~task.continuation_latest:*",
    "~task.claim:*",
    "~task.claim_deadline:*",
    "~task.claim_expiry:*",
    "~task.fence:*",
    "~task.delegation_proposal:*",
    "~task.consumed_waves:*",
    "~task.consumed_grants:*",
    "~task.delegation_decisions:*",
    "~task.delegation_wave_cancellation_ref:*",
    "~task.recovery_decisions:*",
    "~task.assignment_yield:*",
    "~task.completion:*",
    "~task.outcome:*",
    "~task.result:*",
    "~task.assignment_completion:*",
    "~task.child_completion:*",
    "~task.recovery_decision:*",
    "~task.routing:*",
    "~task.claimable_v1:*",
    "~task.claimable_sequence_v1:*",
    "~task.pending_dispatch_v1:*",
    "~task.pending_dispatch_record_v1:*",
    "~task.delivery_expiry_v1:*",
    "~task.delivery_expiry_record_v1:*",
}
ORCHESTRATOR_CLAIMABLE_SELECTORS = {
    "(+zadd ~task.claimable_v1:general ~task.claimable_v1:research ~task.claimable_v1:analysis)",
    "(+zrem ~task.claimable_v1:general ~task.claimable_v1:research ~task.claimable_v1:analysis)",
    "(+zrange ~task.claimable_v1:general ~task.claimable_v1:research ~task.claimable_v1:analysis)",
    "(+zscore ~task.claimable_v1:general ~task.claimable_v1:research ~task.claimable_v1:analysis)",
}
ORCHESTRATOR_DISPATCH_SELECTORS = {
    "(+type ~agent.tasks.general ~agent.tasks.research ~agent.tasks.analysis)",
    "(+eval ~agent.tasks.general ~agent.tasks.research ~agent.tasks.analysis)",
}
ORCHESTRATOR_REACHABILITY_SELECTORS = {
    "(+zadd ~task.pending_dispatch_v1:general ~task.pending_dispatch_v1:research ~task.pending_dispatch_v1:analysis)",
    "(+zrem ~task.pending_dispatch_v1:general ~task.pending_dispatch_v1:research ~task.pending_dispatch_v1:analysis)",
    "(+zrange ~task.pending_dispatch_v1:general ~task.pending_dispatch_v1:research ~task.pending_dispatch_v1:analysis)",
    "(+zscore ~task.pending_dispatch_v1:general ~task.pending_dispatch_v1:research ~task.pending_dispatch_v1:analysis)",
    "(+zadd ~task.delivery_expiry_v1:general ~task.delivery_expiry_v1:research ~task.delivery_expiry_v1:analysis)",
    "(+zrem ~task.delivery_expiry_v1:general ~task.delivery_expiry_v1:research ~task.delivery_expiry_v1:analysis)",
    "(+zrangebyscore ~task.delivery_expiry_v1:general ~task.delivery_expiry_v1:research ~task.delivery_expiry_v1:analysis)",
    "(+zscore ~task.delivery_expiry_v1:general ~task.delivery_expiry_v1:research ~task.delivery_expiry_v1:analysis)",
}
ORCHESTRATOR_COMMANDS = {
    "+eval",
    "+get",
    "+set",
    "+exists",
    "+del",
    "+sadd",
    "+smembers",
    "+scard",
    "+sismember",
    "+rpush",
    "+type",
    "+xadd",
    "+xrevrange",
    "+hgetall",
    "+multi",
    "+exec",
    "+discard",
}


def _service_block(compose: str, service: str) -> str:
    headers = list(re.finditer(r"^  ([a-z0-9-]+):\n", compose, re.MULTILINE))
    for index, match in enumerate(headers):
        if match.group(1) == service:
            end = headers[index + 1].start() if index + 1 < len(headers) else len(compose)
            return compose[match.start() : end]
    raise AssertionError(f"Compose service not found: {service}")


def _service_secret_sources(block: str) -> set[str]:
    return set(re.findall(r"^\s+- source: ([a-z0-9_-]+)$", block, re.MULTILINE))


def _environment_value(block: str, name: str) -> str:
    match = re.search(
        rf"^      {re.escape(name)}: ([^\n]+)$",
        block,
        re.MULTILINE,
    )
    assert match is not None, f"Missing Compose environment value: {name}"
    return match.group(1).strip()


def _acl_user_lines() -> dict[str, str]:
    lines = ACL_TEMPLATE.read_text().splitlines()
    return {
        match.group(1): line
        for line in lines
        if (match := re.match(r"user ([^ ]+) ", line)) is not None
    }


def test_compose_pins_redis_to_an_explicit_supported_patch() -> None:
    compose = COMPOSE_FILE.read_text()
    redis_block = _service_block(compose, "redis")
    match = re.search(
        r"^    image: redis:(\d+)\.(\d+)\.(\d+)(?:-alpine)?$",
        redis_block,
        re.MULTILINE,
    )

    assert match is not None
    major, minor = int(match.group(1)), int(match.group(2))
    assert major > 7 or (major == 7 and minor >= 2)


def test_acl_template_is_default_deny_and_contains_only_reviewed_identities() -> None:
    template = ACL_TEMPLATE.read_text()
    lines = template.splitlines()
    users = _acl_user_lines()

    default_lines = [line for line in lines if line.startswith("user default ")]
    assert len(default_lines) == 1
    assert default_lines[0].startswith(
        "user default off resetpass resetkeys resetchannels -@all"
    )
    assert "task.routing:" not in default_lines[0]
    assert sum(line.startswith("user default ") for line in lines) == 1
    assert set(users) == {"default", *EXPECTED_USERS, "healthcheck"}
    assert all(
        "resetkeys resetchannels -@all" in line
        for identity, line in users.items()
        if identity != "default"
    )
    assert not re.search(r"(^|\s)>[^\s]+", template)
    assert not re.search(r"#[0-9a-f]{64}", template)
    assert not re.search(r"^user\s+(test|admin)\b", template, re.MULTILINE)

    for identity in ACL_IDENTITIES:
        marker = f"@@{identity.upper().replace('-', '_')}_SHA256@@"
        assert template.count(marker) == 1


def test_runtime_acl_selectors_and_orchestrator_policy_match_audit() -> None:
    users = _acl_user_lines()
    forbidden = (
        "~*",
        "+@all",
        "+@connection",
        "+@scripting",
        "+@admin",
        "+@dangerous",
        "task.*",
    )
    assert not any(token in ACL_TEMPLATE.read_text() for token in forbidden)

    for identity, (queue, hint_queue) in {
        "worker-1": ("agent.tasks.general", "agent.hints.general"),
        "research-agent-1": ("agent.tasks.research", "agent.hints.research"),
        "research-agent-2": ("agent.tasks.research", "agent.hints.research"),
        "analysis-agent-1": ("agent.tasks.analysis", "agent.hints.analysis"),
    }.items():
        line = users[identity]
        assert f"(+blpop ~{queue} ~{hint_queue})" in line
        assert f"(+hset ~agent.state:{identity})" in line
        assert "(+sadd ~agent.ids)" in line
        assert "(+xadd ~agent.events)" in line
        assert "~task." not in line
        assert "claimable" not in line
        assert line.count("(+") == 4

    orchestrator = users["orchestrator"]
    assert ORCHESTRATOR_COMMANDS <= set(orchestrator.split())
    assert ORCHESTRATOR_TASK_PATTERNS <= set(orchestrator.split())
    assert all(selector in orchestrator for selector in ORCHESTRATOR_CLAIMABLE_SELECTORS)
    assert all(selector in orchestrator for selector in ORCHESTRATOR_DISPATCH_SELECTORS)
    assert all(selector in orchestrator for selector in ORCHESTRATOR_REACHABILITY_SELECTORS)
    orchestrator_base = orchestrator.split(" (", maxsplit=1)[0]
    assert all(
        queue not in orchestrator_base
        for queue in (
            "~agent.hints.general",
            "~agent.hints.research",
            "~agent.hints.analysis",
            "~agent.tasks.general",
            "~agent.tasks.research",
            "~agent.tasks.analysis",
        )
    )
    assert "(+eval +type +rpush +exists ~task.registration:*" in orchestrator
    assert "+incr" not in orchestrator and "+decr" not in orchestrator
    default = users["default"]
    assert "%W~task.claimable_sequence_v1:*" in default
    assert "%W~task.claimable_v1:*" in default
    assert "(+zrem %W~task.claimable_v1:*" in default
    for family in (
        "task.pending_dispatch_v1:*",
        "task.pending_dispatch_record_v1:*",
        "task.delivery_expiry_v1:*",
        "task.delivery_expiry_record_v1:*",
    ):
        assert f"%W~{family}" in default
    assert "%R~task.claimable" not in default and "%RW~task.claimable" not in default
    assert "+incr" not in default and "+decr" not in default
    assert "%R~agent.ids" in orchestrator
    assert "%R~agent.state:*" in orchestrator
    assert "(+rpush ~agent.tasks.general ~agent.tasks.research ~agent.tasks.analysis)" in orchestrator
    healthcheck = users["healthcheck"]
    assert healthcheck.endswith("resetkeys resetchannels -@all +ping")
    assert "~" not in healthcheck and "(+" not in healthcheck


def test_compose_isolates_secrets_and_keeps_urls_credential_free() -> None:
    compose = COMPOSE_FILE.read_text()
    services = {
        "orchestrator": "orchestrator",
        "worker": "worker-1",
        "research-agent": "research-agent-1",
        "research-agent-2": "research-agent-2",
        "analysis-agent": "analysis-agent-1",
    }
    for service, identity in services.items():
        block = _service_block(compose, service)
        assert _environment_value(block, "REDIS_URL") == "redis://redis:6379/0"
        assert _environment_value(block, "REDIS_AUTH_MODE") == "required"
        assert _environment_value(block, "REDIS_USERNAME") == identity
        assert _environment_value(block, "REDIS_PASSWORD_FILE") == "/run/redis-auth/password"
        assert _service_secret_sources(block) == {
            "redis_generation",
            EXPECTED_USERS[identity],
        }

    redis_block = _service_block(compose, "redis")
    assert _service_secret_sources(redis_block) == {
        "redis_generation",
        *EXPECTED_USERS.values(),
        "redis_healthcheck",
    }
    assert "redis://redis:6379/0" in compose
    assert not re.search(r"redis://[^/\s]*@", compose)
    assert "REDIS_URL:" not in redis_block
    assert ".secrets/redis/*" in (REPO_ROOT / ".gitignore").read_text()
    assert _environment_value(_service_block(compose, "worker"), "HINT_QUEUE") == (
        "agent.hints.general"
    )

    top_level_secrets = compose.split("\nsecrets:\n", maxsplit=1)[1]
    source_files = dict(
        re.findall(r"^  ([a-z0-9_-]+):\n    file: ([^\n]+)$", top_level_secrets, re.MULTILINE)
    )
    root = (
        "${TINY_AGENT_LAB_REDIS_SECRET_ROOT:"
        "?TINY_AGENT_LAB_REDIS_SECRET_ROOT is required}"
    )
    assert source_files == {
        "redis_generation": f"{root}/current/generation.json",
        "redis_orchestrator": f"{root}/current/orchestrator",
        "redis_worker_1": f"{root}/current/worker-1",
        "redis_research_agent_1": f"{root}/current/research-agent-1",
        "redis_research_agent_2": f"{root}/current/research-agent-2",
        "redis_analysis_agent_1": f"{root}/current/analysis-agent-1",
        "redis_healthcheck": f"{root}/current/healthcheck",
    }


def test_compose_keeps_tmpfs_acl_separate_from_persistent_aof_and_waits_for_health() -> None:
    compose = COMPOSE_FILE.read_text()
    redis_block = _service_block(compose, "redis")
    assert "/run/redis:rw,noexec,nosuid,nodev,size=16m,mode=0750" in redis_block
    assert "redis_data:/data" in redis_block
    assert "condition: service_healthy" in compose
    assert '"/usr/local/bin/redis-healthcheck.sh"' in redis_block
    assert (
        "./infrastructure/redis/redis-mountinfo.sh:"
        "/usr/local/bin/redis-mountinfo.sh:ro"
    ) in redis_block
    assert "redis_data:" in compose

    entrypoint = REDIS_ENTRYPOINT.read_text()
    assert 'runtime_dir=${REDIS_ACL_RUNTIME_DIR:-/run/redis}' in entrypoint
    assert "redis_mountinfo_is_tmpfs /proc/self/mountinfo \"$runtime_dir\"" in entrypoint
    assert 'chown root:redis "$acl_temporary"' in entrypoint
    assert 'chmod 0440 "$acl_temporary"' in entrypoint
    assert 'mv -f "$acl_temporary" "$runtime_dir/users.acl"' in entrypoint
    assert 'credential-generation.json' in entrypoint
    assert "chown -R redis:redis /data" not in entrypoint
    assert "sed " not in entrypoint
    assert "/data/users.acl" not in entrypoint


def test_healthcheck_is_ping_only_and_uses_scoped_secret_environment() -> None:
    source = HEALTHCHECK.read_text()
    healthcheck_acl = _acl_user_lines()["healthcheck"]

    assert healthcheck_acl.endswith("resetkeys resetchannels -@all +ping")
    assert 'REDISCLI_AUTH="$password" REDISCLI_HISTFILE=/dev/null' in source
    assert "unset REDISCLI_AUTH password" in source
    assert "redis-cli --raw --user healthcheck ping" in source
    assert "cmp -s -" in source
    cli_lines = [line for line in source.splitlines() if "redis-cli" in line]
    assert cli_lines
    for line in cli_lines:
        assert " -a" not in line
    assert "redis://" not in source
    assert "CRITICAL" in source
    assert "NOPERM" in source


def test_live_acl_harness_is_isolated_and_uses_real_template_without_ports_or_host_secrets() -> None:
    compose = COMPOSE_FILE.read_text()
    template = ACL_TEMPLATE.read_text()
    harness = (REPO_ROOT / "scripts" / "redis_acl_live_harness.py").read_text()
    live_suite = (REPO_ROOT / "tests" / "test_redis_acl_live.py").read_text()

    # Normal deployment artifacts contain zero test-admin identity or secret references
    assert "fixture-admin" not in compose
    assert "fixture-admin" not in template
    assert not re.search(r"redis_(?:test|admin)", compose)

    # Live harness pins exact Redis image, uses real bootstrap files, and avoids real .secrets/redis
    assert 'REDIS_IMAGE: Final[str] = "redis:7.4.12-alpine"' in harness
    assert "redis:7-alpine" not in harness
    assert "redis:7-alpine" not in live_suite
    assert "users.acl.template" in harness
    assert "redis-acl-entrypoint.sh" in harness
    assert ".secrets/redis" not in harness
    assert ".secrets/redis" not in live_suite

    # ACL matrix defaults to no host ports; the integration-only mode binds loopback.
    assert '"-p"' not in harness
    assert 'publish_host_port: bool = False' in harness
    assert '"127.0.0.1::6379"' in harness
    assert "--internal" in harness
    assert "cluster.cleanup()" in harness
    assert "cluster.cleanup()" in live_suite


def test_compose_research_delegation_mode_passthrough_and_default() -> None:
    compose = COMPOSE_FILE.read_text()
    for service in ("research-agent", "research-agent-2"):
        block = _service_block(compose, service)
        assert _environment_value(block, "RESEARCH_DELEGATION_MODE") == (
            "${RESEARCH_DELEGATION_MODE:-complete_locally}"
        )
    for service in ("orchestrator", "worker", "analysis-agent", "redis"):
        block = _service_block(compose, service)
        assert "RESEARCH_DELEGATION_MODE" not in block

    # The top-level Redis secrets now require TINY_AGENT_LAB_REDIS_SECRET_ROOT,
    # so provide a synthetic absolute root to keep this Compose parse live.
    # The value is test-only metadata, never a secret.
    synth_secret_env = dict(
        os.environ,
        TINY_AGENT_LAB_REDIS_SECRET_ROOT="/synth/secret-root",
    )
    compose_bin = shutil.which("docker")
    if compose_bin:
        res_unset = subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(COMPOSE_FILE),
                "--env-file",
                "/dev/null",
                "config",
                "--format",
                "json",
            ],
            capture_output=True,
            text=True,
            check=False,
            env=synth_secret_env,
        )
        if res_unset.returncode == 0:
            data_unset = json.loads(res_unset.stdout)
            for service in ("research-agent", "research-agent-2"):
                assert (
                    data_unset["services"][service]["environment"][
                        "RESEARCH_DELEGATION_MODE"
                    ]
                    == "complete_locally"
                )
            for service in ("orchestrator", "worker", "analysis-agent", "redis"):
                assert (
                    "RESEARCH_DELEGATION_MODE"
                    not in data_unset["services"][service].get("environment", {})
                )

        custom_env = dict(
            synth_secret_env,
            RESEARCH_DELEGATION_MODE="delegate_analysis_wave",
        )
        res_set = subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(COMPOSE_FILE),
                "--env-file",
                "/dev/null",
                "config",
                "--format",
                "json",
            ],
            capture_output=True,
            text=True,
            env=custom_env,
            check=False,
        )
        if res_set.returncode == 0:
            data_set = json.loads(res_set.stdout)
            for service in ("research-agent", "research-agent-2"):
                assert (
                    data_set["services"][service]["environment"][
                        "RESEARCH_DELEGATION_MODE"
                    ]
                    == "delegate_analysis_wave"
                )


def _unstarted_harness_cluster(tmp_path: Path, *, publish_host_port: bool):
    from scripts.redis_acl_live_harness import LiveRedisAclCluster

    return LiveRedisAclCluster(
        token="t",
        temp_dir=tmp_path,
        secret_dir=tmp_path,
        network_name="net",
        redis_container="redis-c",
        secrets_map={},
        admin_secret="",
        admin_hash_file=tmp_path / "admin",
        host_port=41001 if publish_host_port else None,
        publish_host_port=publish_host_port,
    )


def test_harness_restart_refreshes_published_host_port(tmp_path: Path, monkeypatch) -> None:
    """Docker may republish a different ephemeral port after restart; the shared
    helper must refresh it so persistence checks cannot reuse a stale port."""
    from scripts import redis_acl_live_harness as harness
    from scripts.redis_acl_live_harness import CliResult

    calls: list[list[str]] = []

    def fake_run_docker(arguments: list[str], **_: object) -> CliResult:
        calls.append(arguments)
        if arguments[:2] == ["docker", "port"]:
            return CliResult(0, "127.0.0.1:42002\n", "")
        return CliResult(0, "", "")

    monkeypatch.setattr(harness, "_run_docker", fake_run_docker)
    cluster = _unstarted_harness_cluster(tmp_path, publish_host_port=True)
    monkeypatch.setattr(cluster, "_wait_until_healthy", lambda: None)

    cluster.restart_redis()

    assert ["docker", "restart", "redis-c"] in calls
    assert cluster.host_port == 42002
    assert cluster.redis_url == "redis://127.0.0.1:42002/0"


def test_harness_restart_without_published_port_keeps_no_host_port(
    tmp_path: Path, monkeypatch
) -> None:
    from scripts import redis_acl_live_harness as harness
    from scripts.redis_acl_live_harness import CliResult

    calls: list[list[str]] = []

    def fake_run_docker(arguments: list[str], **_: object) -> CliResult:
        calls.append(arguments)
        return CliResult(0, "", "")

    monkeypatch.setattr(harness, "_run_docker", fake_run_docker)
    cluster = _unstarted_harness_cluster(tmp_path, publish_host_port=False)
    monkeypatch.setattr(cluster, "_wait_until_healthy", lambda: None)

    cluster.restart_redis()

    assert calls == [["docker", "restart", "redis-c"]]
    assert cluster.host_port is None


def test_harness_restart_rejects_non_loopback_published_port(
    tmp_path: Path, monkeypatch
) -> None:
    from scripts import redis_acl_live_harness as harness
    from scripts.redis_acl_live_harness import CliResult, HarnessError

    def fake_run_docker(arguments: list[str], **_: object) -> CliResult:
        if arguments[:2] == ["docker", "port"]:
            return CliResult(0, "0.0.0.0:42003\n", "")
        return CliResult(0, "", "")

    monkeypatch.setattr(harness, "_run_docker", fake_run_docker)
    cluster = _unstarted_harness_cluster(tmp_path, publish_host_port=True)
    monkeypatch.setattr(cluster, "_wait_until_healthy", lambda: None)

    with pytest.raises(HarnessError):
        cluster.restart_redis()
