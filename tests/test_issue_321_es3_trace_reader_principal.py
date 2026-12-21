"""ES-3 D3 Option Y: optional TRACE_READER_PRINCIPAL_JSON (Issue #321, ADR-0017 addendum).

Pins:

- absence preserves the four-principal default;
- exactly one ``trace_reader``-only principal merges through the existing
  registry validation, and malformed, duplicate, conflicting or
  overprivileged entries fail closed at startup without echoing the value;
- the unmodified ADR-0016 generator, recovery controller and privileged
  helper still validate an environment that carries the optional key, and
  still reject a fifth principal inside ``RUNTIME_PRINCIPALS_JSON``;
- the compose pass-through is a bare key on the orchestrator only and the
  release Compose generator accepts it.

Every token, pepper and digest here is a synthetic test value. Nothing reads
a real ``.env`` or touches a host, Redis or Docker.
"""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from orchestrator.config import Settings, merge_trace_reader_principal
from orchestrator.domain.principal import compute_token_digest
from orchestrator.presentation.api import create_app

from scripts import candidate_preprod_recovery as rec
from scripts import generate_runtime_credentials as generator
from scripts import tiny_agent_lab_preprod_recovery_helper as helper_mod
from scripts.candidate_release import generate_release_compose
from tests.test_authoritative_task_store import MockAtomicDispatcher
from tests.test_candidate_bundle_contracts import app_images_for, make_manifest
from tests.test_issue_321_trace_v1_golden_bytes import HISTORIES, _seeded_store
from tests.test_issue_adr0016_increment5_recovery import _valid_env

TRACE_ENV = "TRACE_READER_PRINCIPAL_JSON"
TRACE_TOKEN = "synthetic-trace-reader-token-0000000001"
REPO_ROOT = Path(__file__).resolve().parents[1]
FOUR = {
    "principal-worker-1",
    "principal-research-1",
    "principal-research-2",
    "principal-analysis-1",
}


def _entry(token: str = TRACE_TOKEN, **overrides: Any) -> dict[str, Any]:
    pepper = _valid_env()["RUNTIME_CREDENTIAL_PEPPER"]
    base: dict[str, Any] = {
        "principal_id": "principal-trace-reader-1",
        "bound_agent_id": "operator-trace-reader-1",
        "token_digest": compute_token_digest(token, pepper),
        "authorized_capabilities": ["trace_reader"],
        "active": True,
    }
    base.update(overrides)
    return base


@pytest.fixture()
def env(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    values = _valid_env()
    monkeypatch.setenv("TASK_DELIVERY_MODE", "authenticated_claim")
    monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
    monkeypatch.delenv(TRACE_ENV, raising=False)
    for key in (
        "RUNTIME_CREDENTIAL_PEPPER",
        "ASSIGNMENT_PROOF_PEPPER",
        "RUNTIME_PRINCIPALS_JSON",
    ):
        monkeypatch.setenv(key, values[key])
    return values


# --- Default and valid ----------------------------------------------------------


def test_absent_key_preserves_the_four_principal_default(env: dict[str, str]) -> None:
    settings = Settings.from_env()
    assert set(settings.runtime_principals) == FOUR
    assert not any(
        "trace_reader" in cfg["authorized_capabilities"]
        for cfg in settings.runtime_principals.values()
    )


def test_one_trace_reader_only_principal_merges_through_registry_validation(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TRACE_ENV, json.dumps(_entry()))
    settings = Settings.from_env()
    assert set(settings.runtime_principals) == FOUR | {"principal-trace-reader-1"}
    trace = settings.runtime_principals["principal-trace-reader-1"]
    assert tuple(trace["authorized_capabilities"]) == ("trace_reader",)
    assert trace["active"] is True
    for pid in FOUR:  # the four are untouched
        assert "trace_reader" not in settings.runtime_principals[pid]["authorized_capabilities"]


def test_a_list_form_base_registry_also_merges(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    base = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    as_list = [{"principal_id": pid, **cfg} for pid, cfg in base.items()]
    monkeypatch.setenv("RUNTIME_PRINCIPALS_JSON", json.dumps(as_list))
    monkeypatch.setenv(TRACE_ENV, json.dumps(_entry()))
    assert "principal-trace-reader-1" in Settings.from_env().runtime_principals


def test_an_inactive_entry_loads_for_flag_revocation(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TRACE_ENV, json.dumps(_entry(active=False)))
    trace = Settings.from_env().runtime_principals["principal-trace-reader-1"]
    assert trace["active"] is False


# --- Fail closed ----------------------------------------------------------------

SENTINEL = "SENTINEL-must-not-be-echoed"


@pytest.mark.parametrize(
    ("raw", "fragment"),
    [
        ("", "empty or whitespace-only"),
        ("   \n", "empty or whitespace-only"),
        ("{not json " + SENTINEL, "Invalid TRACE_READER_PRINCIPAL_JSON configuration"),
        (json.dumps([_entry()]), "expected one principal object"),
        ("{}", "expected one principal object"),
        (json.dumps(f"{SENTINEL}"), "expected one principal object"),
        (json.dumps({k: v for k, v in _entry().items() if k != "principal_id"}), "principal_id"),
        (json.dumps(_entry(principal_id="  ")), "principal_id"),
        (json.dumps(_entry(principal_id=7)), "principal_id"),
        (json.dumps(_entry(authorized_capabilities=["trace_reader", "general"])), "exactly"),
        (json.dumps(_entry(authorized_capabilities=["general"])), "exactly"),
        (json.dumps(_entry(authorized_capabilities=[])), "exactly"),
        (json.dumps(_entry(authorized_capabilities="trace_reader")), "exactly"),
        (json.dumps(_entry(authorized_capabilities=["trace_reader", "trace_reader"])), "exactly"),
        (json.dumps(_entry(authorized_capabilities=["recovery_operator"])), "exactly"),
        (json.dumps(_entry(principal_id="principal-worker-1")), "duplicates a configured principal"),
        (json.dumps(_entry(principal_id=" principal-worker-1 ")), "duplicates a configured principal"),
    ],
)
def test_malformed_overprivileged_or_duplicate_entries_fail_startup_without_echo(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch, raw: str, fragment: str
) -> None:
    monkeypatch.setenv(TRACE_ENV, raw)
    with pytest.raises(ValueError) as caught:
        Settings.from_env()
    assert fragment in str(caught.value)
    assert SENTINEL not in str(caught.value)
    assert TRACE_TOKEN not in str(caught.value)


@pytest.mark.parametrize(
    "overrides",
    [
        {"token_digest": "not-a-digest"},
        {"token_digest": "A" * 64},
        {"unexpected": SENTINEL},
        {"active": "yes"},
        {"bound_agent_id": " "},
        {"bound_agent_id": "worker-1"},  # duplicate active bound agent of a base principal
    ],
)
def test_registry_validation_rejects_conflicting_entries_at_startup(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch, overrides: dict[str, Any]
) -> None:
    monkeypatch.setenv(TRACE_ENV, json.dumps(_entry(**overrides)))
    with pytest.raises(ValueError) as caught:
        Settings.from_env()
    assert SENTINEL not in str(caught.value)


def test_a_digest_shared_with_a_base_principal_is_rejected(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    base = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    shared = base["principal-worker-1"]["token_digest"]
    monkeypatch.setenv(TRACE_ENV, json.dumps(_entry(token_digest=shared)))
    with pytest.raises(ValueError, match="duplicate token_digest"):
        Settings.from_env()


def test_the_key_cannot_create_lifecycle_configuration_by_itself(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("RUNTIME_PRINCIPALS_JSON")
    monkeypatch.setenv(TRACE_ENV, json.dumps(_entry()))
    with pytest.raises(ValueError, match="requires RUNTIME_PRINCIPALS_JSON"):
        Settings.from_env()


def test_the_merge_helper_does_not_mutate_its_input() -> None:
    base = {"principal-worker-1": {"bound_agent_id": "worker-1"}}
    merged = merge_trace_reader_principal(base, json.dumps(_entry()))
    assert set(base) == {"principal-worker-1"}
    assert set(merged) == {"principal-worker-1", "principal-trace-reader-1"}


# --- Through the production Settings.from_env -> create_app composition -------------


@pytest.mark.anyio
async def test_the_environment_loaded_principal_reads_both_routes_and_nothing_else(
    env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(TRACE_ENV, json.dumps(_entry()))
    settings = Settings.from_env()
    store = _seeded_store(HISTORIES["wave_wait_all_satisfied_three_children"])
    app = create_app(
        settings=settings, task_store=store, dispatcher=MockAtomicDispatcher(store)
    )
    worker = env["RUNTIME_TOKEN_WORKER"]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for route in ("trace/v2", "execution-story/v1"):
            url = f"/api/tasks/root-1/{route}"
            ok = await client.get(url, headers={"Authorization": f"Bearer {TRACE_TOKEN}"})
            assert ok.status_code == 200
            denied = await client.get(url, headers={"Authorization": f"Bearer {worker}"})
            assert (denied.status_code, denied.json()) == (
                403,
                {"detail": "Trace reader capability required"},
            )
            nobody = await client.get(url)
            assert nobody.status_code == 401


@pytest.mark.anyio
async def test_the_four_principal_default_has_no_trace_access(env: dict[str, str]) -> None:
    settings = Settings.from_env()
    store = _seeded_store(HISTORIES["root_pending"])
    app = create_app(
        settings=settings, task_store=store, dispatcher=MockAtomicDispatcher(store)
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for token in (
            env["RUNTIME_TOKEN_WORKER"],
            env["RUNTIME_TOKEN_RESEARCH_1"],
            env["RUNTIME_TOKEN_RESEARCH_2"],
            env["RUNTIME_TOKEN_ANALYSIS_1"],
            TRACE_TOKEN,
        ):
            res = await client.get(
                "/api/tasks/root-1/trace/v2", headers={"Authorization": f"Bearer {token}"}
            )
            assert res.status_code in (401, 403)


# --- Compatibility with the unmodified ADR-0016 validators ----------------------------


def _with_trace(values: dict[str, str]) -> dict[str, str]:
    return {**values, TRACE_ENV: json.dumps(_entry())}


def test_recovery_controller_still_validates_the_group_with_the_optional_key() -> None:
    values = _valid_env()
    assert rec.validate_atomic_runtime_group(values) == {"provisioned": True, "member_count": 7}
    assert rec.validate_atomic_runtime_group(_with_trace(values)) == {
        "provisioned": True,
        "member_count": 7,
    }
    assert TRACE_ENV not in rec._ATOMIC_RUNTIME_KEYS


def test_privileged_helper_still_validates_the_group_with_the_optional_key() -> None:
    values = _valid_env()
    text = "\n".join(f"{k}={v}" for k, v in _with_trace(values).items()) + "\n"
    parsed = helper_mod._parse_dotenv_bytes(text.encode("utf-8"))
    assert TRACE_ENV in parsed
    assert helper_mod._validate_atomic_runtime(parsed) == {"provisioned": True, "member_count": 7}
    assert TRACE_ENV not in helper_mod.ATOMIC_RUNTIME_KEYS


def test_controller_dotenv_parser_accepts_the_optional_key() -> None:
    values = _with_trace(_valid_env())
    text = "\n".join(f"{k}={v}" for k, v in values.items()) + "\n"
    parsed = rec.parse_dotenv_bytes(text.encode("utf-8"))
    assert parsed[TRACE_ENV] == values[TRACE_ENV]
    assert rec.validate_atomic_runtime_group(parsed)["provisioned"] is True


def test_a_fifth_principal_inside_the_registry_is_still_rejected_by_both_validators() -> None:
    # Negative control: this is why the trace principal lives in its own key.
    values = _valid_env()
    registry = json.loads(values["RUNTIME_PRINCIPALS_JSON"])
    registry["principal-trace-reader-1"] = _entry()
    values["RUNTIME_PRINCIPALS_JSON"] = json.dumps(registry)
    with pytest.raises(rec.RecoveryError, match="do not match the contract"):
        rec.validate_atomic_runtime_group(values)
    with pytest.raises(helper_mod.HelperError, match="principal set invalid"):
        helper_mod._validate_atomic_runtime(values)


def test_generator_defaults_and_status_are_unchanged_by_the_optional_key(tmp_path: Path) -> None:
    assert {s["principal_id"] for s in generator.PRINCIPAL_SPECS} == FOUR
    assert all("trace_reader" not in s["authorized_capabilities"] for s in generator.PRINCIPAL_SPECS)
    assert TRACE_ENV not in generator.MANAGED_KEYS
    block = generator.format_managed_block(generator.generate_credential_data())
    target = tmp_path / ".env"
    target.write_text(block + f"\n{TRACE_ENV}={json.dumps(_entry())}\n", encoding="utf-8")
    os.chmod(target, 0o600)
    before = target.read_bytes()
    assert generator.run_bootstrap(target) == 0  # existing block still valid
    assert generator.run_status(target) == 0
    assert target.read_bytes() == before
    assert stat.S_IMODE(target.stat().st_mode) == 0o600


# --- Compose and release Compose ---------------------------------------------------------


def _compose() -> dict[str, Any]:
    return yaml.safe_load((REPO_ROOT / "compose.yaml").read_text(encoding="utf-8"))


def test_compose_passes_the_key_through_on_the_orchestrator_only() -> None:
    compose = _compose()
    orchestrator = compose["services"]["orchestrator"]["environment"]
    assert TRACE_ENV in orchestrator and orchestrator[TRACE_ENV] is None  # bare pass-through
    assert orchestrator["RUNTIME_PRINCIPALS_JSON"] is None
    for name, service in compose["services"].items():
        if name != "orchestrator":
            assert TRACE_ENV not in (service.get("environment") or {}), name
    text = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")
    assert f"{TRACE_ENV}: ${{" not in text  # never a defaulted or substituted value


def test_release_compose_generation_carries_the_key_and_stays_valid() -> None:
    manifest = make_manifest()
    images = app_images_for(manifest)
    redis_image = f"{manifest['redis']['repository']}@{manifest['redis']['index_digest']}"
    document = generate_release_compose(_compose(), app_images=images, redis_image=redis_image)
    assert document["services"]["orchestrator"]["environment"][TRACE_ENV] is None
    assert not any(
        TRACE_ENV in (svc.get("environment") or {})
        for name, svc in document["services"].items()
        if name != "orchestrator"
    )
