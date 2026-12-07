"""ADR-0016 Increment 2 candidate selection, provenance, smoke, and bundle tests.

Deterministic and offline. Bundle generation runs the merged Increment 1
tooling end to end against synthetic, registry-shaped evidence; no registry,
Docker daemon, network, or live publication is involved.
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts.candidate_bundle import main as bundle_main
from scripts.candidate_manifest import GOVERNED_BUNDLE_FILES, load_manifest_file
from scripts.candidate_publication import (
    APPROVED_REDIS_TAG,
    DOCKERFILES,
    GITHUB_ACTIONS_APP_ID,
    REQUIRED_CI_CHECK,
    ROLLBACK_REASON,
    SMOKE_CHECKS,
    PublicationError,
    approved_redis_reference,
    compare_bundles,
    generate_bundle_argv,
    native_arch,
    require_native_arch,
    run_smoke,
    select_candidate,
    smoke_command,
    verify_ci_evidence,
)
from scripts.candidate_publication import (
    main as publication_main,
)
from scripts.candidate_release import verify_bundle
from tests.candidate_publication_support import (
    CANDIDATE_ID,
    COMPONENTS,
    REPO_ROOT,
    RUN_ID,
    SELECT_ARGS,
    SOURCE_COMMIT,
    SOURCE_COMPOSE,
    SUPPORT_DIR,
    good_publication,
    redis_children,
    selection,
    smoke_for,
)

# --- strict v1 source rule and candidate_id ------------------------------------------


def test_candidate_id_is_derived_from_date_source_and_run() -> None:
    assert selection() == {
        "candidate_id": CANDIDATE_ID,
        "source_commit": SOURCE_COMMIT,
        "workflow_commit": SOURCE_COMMIT,
        "workflow_run": RUN_ID,
    }


@pytest.mark.parametrize("value", [None, ""])
def test_missing_source_commit_is_refused(value) -> None:
    with pytest.raises(PublicationError, match="source_commit is required"):
        select_candidate(**{**SELECT_ARGS, "source_commit": value})


@pytest.mark.parametrize(
    "value", ["86d7f16", SOURCE_COMMIT.upper(), SOURCE_COMMIT + "0", " " + SOURCE_COMMIT[1:], "main"]
)
def test_malformed_or_abbreviated_source_commit_is_refused(value: str) -> None:
    with pytest.raises(PublicationError, match="40-character"):
        select_candidate(**{**SELECT_ARGS, "source_commit": value})


@pytest.mark.parametrize("field", ["github_sha", "workflow_sha"])
def test_source_workflow_provenance_mismatch_is_refused(field: str) -> None:
    with pytest.raises(PublicationError, match="strict v1 source rule"):
        select_candidate(**{**SELECT_ARGS, field: "1" * 40})


def test_older_source_than_running_workflow_is_refused() -> None:
    """No candidate from an ancestor commit: exact current reviewed main only."""
    with pytest.raises(PublicationError, match="strict v1 source rule"):
        select_candidate(**{**SELECT_ARGS, "source_commit": "1" * 40})


@pytest.mark.parametrize("ref", ["refs/heads/feature", "refs/tags/v1", "main", ""])
def test_non_main_dispatch_is_refused(ref: str) -> None:
    with pytest.raises(PublicationError, match="refs/heads/main"):
        select_candidate(**{**SELECT_ARGS, "ref": ref})


@pytest.mark.parametrize(
    ("field", "value"),
    [("run_id", "0"), ("run_id", "12a"), ("date", "2026-12-06"), ("date", "20261332")],
)
def test_malformed_run_identity_or_date_is_refused(field: str, value: str) -> None:
    with pytest.raises(PublicationError):
        select_candidate(**{**SELECT_ARGS, field: value})


def test_distinct_runs_produce_distinct_candidate_ids() -> None:
    first = select_candidate(**SELECT_ARGS)["candidate_id"]
    second = select_candidate(**{**SELECT_ARGS, "run_id": "123456790"})["candidate_id"]
    assert first != second


def test_select_cli_writes_selection(tmp_path: Path) -> None:
    output = tmp_path / "selection.json"
    argv = ["select", "--output", str(output)]
    for key, value in SELECT_ARGS.items():
        argv += ["--" + key.replace("_", "-"), value]
    assert publication_main(argv) == 0
    assert json.loads(output.read_text())["candidate_id"] == CANDIDATE_ID


# --- exact-commit CI evidence (F4) ---------------------------------------------------


def check_run(**overrides) -> dict:
    run = {
        "id": 146364711112,
        "name": REQUIRED_CI_CHECK,
        "head_sha": SOURCE_COMMIT,
        "status": "completed",
        "conclusion": "success",
        "app": {"id": GITHUB_ACTIONS_APP_ID, "slug": "github-actions"},
    }
    run.update(overrides)
    return run


def check_runs(*runs: dict, total: int | None = None) -> dict:
    return {"total_count": len(runs) if total is None else total, "check_runs": list(runs)}


def test_required_ci_check_identity_matches_main_ruleset() -> None:
    assert (REQUIRED_CI_CHECK, GITHUB_ACTIONS_APP_ID) == ("Test and Lint", 15368)


def test_successful_exact_commit_ci_evidence_is_accepted() -> None:
    result = verify_ci_evidence(check_runs(check_run()), source_commit=SOURCE_COMMIT)
    assert result == {"check": "Test and Lint", "source_commit": SOURCE_COMMIT, "runs": 1}


def test_missing_ci_evidence_is_refused() -> None:
    with pytest.raises(PublicationError, match="no 'Test and Lint' check run exists"):
        verify_ci_evidence(check_runs(), source_commit=SOURCE_COMMIT)


@pytest.mark.parametrize("status", ["queued", "in_progress", "waiting", "requested", "pending"])
def test_pending_ci_evidence_is_refused(status: str) -> None:
    with pytest.raises(PublicationError, match="has not completed"):
        verify_ci_evidence(
            check_runs(check_run(status=status, conclusion=None)), source_commit=SOURCE_COMMIT
        )


@pytest.mark.parametrize(
    "conclusion",
    ["failure", "cancelled", "timed_out", "skipped", "neutral", "action_required", "stale", None],
)
def test_unsuccessful_ci_conclusion_is_refused(conclusion) -> None:
    with pytest.raises(PublicationError, match="a successful run is required"):
        verify_ci_evidence(
            check_runs(check_run(conclusion=conclusion)), source_commit=SOURCE_COMMIT
        )


def test_any_unsuccessful_latest_run_is_refused() -> None:
    evidence = check_runs(check_run(), check_run(id=2, conclusion="failure"))
    with pytest.raises(PublicationError, match="a successful run is required"):
        verify_ci_evidence(evidence, source_commit=SOURCE_COMMIT)


def test_ci_evidence_for_another_commit_is_refused() -> None:
    with pytest.raises(PublicationError, match="different commit"):
        verify_ci_evidence(check_runs(check_run(head_sha="1" * 40)), source_commit=SOURCE_COMMIT)


@pytest.mark.parametrize(
    "override",
    [{"name": "Test"}, {"app": {"id": 1, "slug": "spoof"}}, {"app": None}],
)
def test_ci_evidence_from_unexpected_check_or_app_is_refused(override: dict) -> None:
    with pytest.raises(PublicationError, match="unexpected check or app"):
        verify_ci_evidence(check_runs(check_run(**override)), source_commit=SOURCE_COMMIT)


@pytest.mark.parametrize(
    "document",
    [
        None,
        [],
        {"check_runs": []},
        {"total_count": 0},
        {"total_count": "1", "check_runs": [check_run()]},
        {"total_count": True, "check_runs": [check_run()]},
        {"total_count": 1, "check_runs": ["run"]},
    ],
)
def test_malformed_ci_evidence_is_refused(document) -> None:
    with pytest.raises(PublicationError):
        verify_ci_evidence(document, source_commit=SOURCE_COMMIT)


def test_truncated_ci_evidence_is_refused() -> None:
    with pytest.raises(PublicationError, match="incomplete"):
        verify_ci_evidence(check_runs(check_run(), total=2), source_commit=SOURCE_COMMIT)


@pytest.mark.parametrize("source", ["86d7f16", "", None])
def test_ci_evidence_requires_full_source_commit(source) -> None:
    with pytest.raises(PublicationError, match="40-character"):
        verify_ci_evidence(check_runs(check_run()), source_commit=source)


def test_verify_ci_cli_fails_closed(tmp_path: Path) -> None:
    path = tmp_path / "ci.json"
    path.write_text(json.dumps(check_runs(check_run(conclusion="cancelled"))))
    assert publication_main(
        ["verify-ci", "--check-runs", str(path), "--source-commit", SOURCE_COMMIT]
    ) == 1
    path.write_text(json.dumps(check_runs(check_run())))
    assert publication_main(
        ["verify-ci", "--check-runs", str(path), "--source-commit", SOURCE_COMMIT]
    ) == 0


# --- approved Redis identity ----------------------------------------------------------


def test_approved_redis_reference_comes_from_source_compose() -> None:
    assert approved_redis_reference(SOURCE_COMPOSE) == {
        "repository": "docker.io/library/redis",
        "tag": "7.4.12-alpine",
        "version": "7.4.12",
        "reference": "docker.io/library/redis:7.4.12-alpine",
    }


@pytest.mark.parametrize(
    "image", ["redis:7.4.13-alpine", "redis:latest", "valkey/valkey:8", "redis@sha256:" + "a" * 64]
)
def test_redis_version_change_fails_closed(tmp_path: Path, image: str) -> None:
    compose = yaml.safe_load(SOURCE_COMPOSE.read_text())
    compose["services"]["redis"]["image"] = image
    path = tmp_path / "compose.yaml"
    path.write_text(yaml.safe_dump(compose))
    with pytest.raises(PublicationError):
        approved_redis_reference(path)
    assert image != f"redis:{APPROVED_REDIS_TAG}"


# --- native architecture and smoke ---------------------------------------------------------


@pytest.mark.parametrize(
    ("machine", "arch"), [("x86_64", "amd64"), ("aarch64", "arm64"), ("arm64", "arm64")]
)
def test_native_arch_mapping(machine: str, arch: str) -> None:
    assert native_arch(machine) == arch


def test_emulated_build_is_refused() -> None:
    with pytest.raises(PublicationError, match="emulated builds are not permitted"):
        require_native_arch("arm64", machine="x86_64")


def test_smoke_checks_are_identical_to_ci_packaging_gate() -> None:
    ci = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text()
    for component, check in SMOKE_CHECKS.items():
        assert f'-c "{check}"' in ci, component


def test_dockerfiles_match_source_compose_build_contexts() -> None:
    compose = yaml.safe_load(SOURCE_COMPOSE.read_text())["services"]
    service_for = {"research_agent": "research-agent", "analysis_agent": "analysis-agent"}
    for component, dockerfile in DOCKERFILES.items():
        build = compose[service_for.get(component, component)]["build"]
        assert build == {"context": ".", "dockerfile": dockerfile}


def test_smoke_command_is_bounded_and_restricted() -> None:
    command = smoke_command(component="worker", image="img@sha256:" + "a" * 64, arch="amd64")
    joined = " ".join(command)
    assert "--user 10001:10001" in joined
    assert "--network none" in joined
    assert "--pull never" in joined
    assert "--platform linux/amd64" in joined
    assert "--privileged" not in joined


def test_smoke_evidence_records_exact_image_and_result(monkeypatch) -> None:
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    calls = []

    def runner(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, "", "")

    image = "ghcr.io/tiny-robot-lab/tiny-agent-lab-worker@sha256:" + "a" * 64
    evidence = run_smoke(component="worker", image=image, arch="amd64", runner=runner)
    assert evidence["image"] == image
    assert evidence["result"] == "passed"
    assert evidence["runner_arch"] == "amd64"
    assert calls and calls[0][-3] == image


def test_failed_smoke_is_recorded_as_failed(monkeypatch) -> None:
    monkeypatch.setattr("platform.machine", lambda: "x86_64")
    evidence = run_smoke(
        component="worker",
        image="img",
        arch="amd64",
        runner=lambda command, **kw: subprocess.CompletedProcess(command, 1, "", ""),
    )
    assert evidence["result"] == "failed"


def test_amd64_smoke_on_arm64_runner_is_refused(monkeypatch) -> None:
    monkeypatch.setattr("platform.machine", lambda: "aarch64")
    with pytest.raises(PublicationError, match="native amd64 runner"):
        run_smoke(component="worker", image="img", arch="amd64", runner=None)


# --- bundle generation through the Increment 1 tooling ---------------------------------------



def bundle_argv(output: Path, **overrides) -> list[str]:
    publication = overrides.pop("publication", good_publication())
    evidence = overrides.pop(
        "smoke_evidence", [smoke_for(publication, name) for name in COMPONENTS]
    )
    return generate_bundle_argv(
        selection=overrides.pop("selection", selection()),
        publication=publication,
        redis_reference=approved_redis_reference(SOURCE_COMPOSE),
        redis_children=overrides.pop("redis_children", redis_children()),
        smoke_evidence=evidence,
        output_dir=str(output),
        source_compose=str(SOURCE_COMPOSE),
        support_dir=str(SUPPORT_DIR),
    )


def generate(output: Path) -> Path:
    assert bundle_main(bundle_argv(output)) == 0
    return output


def test_generated_bundle_verifies_and_records_registry_evidence(tmp_path: Path) -> None:
    bundle = generate(tmp_path / "candidates" / CANDIDATE_ID)
    verified = verify_bundle(bundle)
    assert verified.candidate_id == CANDIDATE_ID
    manifest = load_manifest_file(bundle / "candidate-manifest.json")
    publication = good_publication()
    for name in COMPONENTS:
        image = manifest["images"][name]
        assert image["tag"] == CANDIDATE_ID
        for field in ("repository", "index_digest", "linux_amd64_digest", "linux_arm64_digest"):
            assert image[field] == publication["images"][name][field]
    assert manifest["source"] == {
        "commit": SOURCE_COMMIT,
        "workflow_run": RUN_ID,
        "workflow_commit": SOURCE_COMMIT,
    }
    assert manifest["redis"]["repository"] == "docker.io/library/redis"
    assert manifest["redis"]["index_digest"] == redis_children()["index_digest"]
    assert manifest["rollback"]["redis_state_rollback_safe"] is False
    assert manifest["rollback"]["reason"] == ROLLBACK_REASON
    assert "Increment" not in ROLLBACK_REASON
    compose = yaml.safe_load((bundle / "compose.release.yaml").read_text())
    assert compose["services"]["redis"]["image"] == (
        "docker.io/library/redis@" + redis_children()["index_digest"]
    )
    assert sorted(
        p.relative_to(bundle).as_posix() for p in bundle.rglob("*") if p.is_file()
    ) == sorted(GOVERNED_BUNDLE_FILES)


def test_repeated_generation_is_byte_identical(tmp_path: Path) -> None:
    first = generate(tmp_path / "a" / CANDIDATE_ID)
    second = generate(tmp_path / "b" / CANDIDATE_ID)
    compare_bundles(first, second)


def test_compare_bundles_detects_tampering(tmp_path: Path) -> None:
    first = generate(tmp_path / "a" / CANDIDATE_ID)
    second = generate(tmp_path / "b" / CANDIDATE_ID)
    (second / "runtime-support" / "redis-healthcheck.sh").write_text("#!/bin/sh\nexit 0\n")
    with pytest.raises(PublicationError, match="not byte-identical"):
        compare_bundles(first, second)


def test_compare_bundles_detects_extra_acceptance_file(tmp_path: Path) -> None:
    first = generate(tmp_path / "a" / CANDIDATE_ID)
    second = generate(tmp_path / "b" / CANDIDATE_ID)
    (second / "acceptance-record.json").write_text("{}\n")
    with pytest.raises(PublicationError, match="inventory differs"):
        compare_bundles(first, second)


def test_bundle_without_smoke_evidence_is_refused(tmp_path: Path) -> None:
    with pytest.raises(PublicationError, match="smoke evidence is missing"):
        bundle_argv(tmp_path / "x", smoke_evidence=[])


def test_bundle_with_mismatched_selection_is_refused(tmp_path: Path) -> None:
    other = {**selection(), "candidate_id": "20261206-86d7f16d35c9-r1"}
    with pytest.raises(PublicationError, match="candidate_id differs"):
        bundle_argv(tmp_path / "x", selection=other)
    other = {**selection(), "source_commit": "1" * 40}
    with pytest.raises(PublicationError, match="source commit differs"):
        bundle_argv(tmp_path / "x", selection=other)


def test_bundle_with_incomplete_redis_children_is_refused(tmp_path: Path) -> None:
    children = redis_children()
    del children["linux_arm64_digest"]
    with pytest.raises(PublicationError, match="redis children"):
        bundle_argv(tmp_path / "x", redis_children=children)


def test_bundle_with_tampered_publication_is_refused(tmp_path: Path) -> None:
    publication = good_publication()
    publication["images"]["worker"]["index_digest"] = publication["images"]["orchestrator"][
        "index_digest"
    ]
    with pytest.raises(PublicationError, match="pairwise distinct"):
        bundle_argv(tmp_path / "x", publication=publication)


def test_generate_never_emits_an_acceptance_record(tmp_path: Path) -> None:
    bundle = generate(tmp_path / CANDIDATE_ID)
    names = {p.name for p in bundle.rglob("*")}
    assert not any(re.search(r"accept", name) for name in names)
