"""ADR-0016 Increment 2 workflow-structure tests.

Static checks of the candidate-publication and CI workflow definitions. They
prove structure (triggers, permissions, pins, dry-run gating, forbidden
operations); they are not evidence that any workflow has run.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
CANDIDATE = WORKFLOWS / "candidate-publish.yml"
CI = WORKFLOWS / "ci.yml"

VERIFIED_PINS = {
    "actions/checkout": ("3d3c42e5aac5ba805825da76410c181273ba90b1", "v7.0.1"),
    "actions/setup-python": ("6d4fd22b20465ccc0f7354476588e8df7c9ca0e0", "v7.1.0"),
    "actions/upload-artifact": ("cf430e030ddbb5b0abf93d22962f4752f3646cd9", "v7.0.2"),
    "actions/download-artifact": ("9000827ccba6bdab643e8b6fd33ac0654aef8333", "v8.0.2"),
}
EXPECTED_PERMISSIONS = {
    "select": {"contents": "read", "checks": "read"},
    "build": {"contents": "read"},
    "dry-run-report": {},
    "publish": {"contents": "read", "packages": "write"},
    "smoke": {"contents": "read", "packages": "read"},
    "bundle": {"contents": "read"},
    "carrier": {"contents": "write"},
}
PUBLISHING_JOBS = ("publish", "smoke", "bundle", "carrier")
NON_PUBLISHING_JOBS = ("select", "build", "dry-run-report")


def load(path: Path) -> dict:
    document = yaml.safe_load(path.read_text())
    # PyYAML (YAML 1.1) parses the bare key ``on`` as boolean True.
    document["on"] = document.pop(True, document.get("on"))
    return document


@pytest.fixture(scope="module")
def workflow() -> dict:
    return load(CANDIDATE)


def all_steps(workflow: dict):
    for job_name, job in workflow["jobs"].items():
        for step in job.get("steps", []):
            yield job_name, step


def run_text(job: dict) -> str:
    return "\n".join(step.get("run", "") for step in job.get("steps", []))


# --- trigger and source authority ------------------------------------------------------


def test_candidate_workflow_is_dispatch_only(workflow: dict) -> None:
    assert set(workflow["on"]) == {"workflow_dispatch"}
    inputs = workflow["on"]["workflow_dispatch"]["inputs"]
    assert set(inputs) == {"source_commit", "dry_run"}
    assert inputs["source_commit"]["required"] is True
    assert inputs["dry_run"]["type"] == "boolean"
    assert inputs["dry_run"]["default"] is True


def test_strict_source_rule_is_enforced_before_any_build(workflow: dict) -> None:
    select = run_text(workflow["jobs"]["select"])
    assert "candidate_publication.py select" in select
    assert '--source-commit "$INPUT_SOURCE_COMMIT"' in select
    assert '--github-sha "$RUN_SHA"' in select
    assert '--workflow-sha "$RUN_WORKFLOW_SHA"' in select
    assert '--ref "$RUN_REF"' in select
    assert 'test "$(git rev-parse HEAD)" = "$INPUT_SOURCE_COMMIT"' in select
    env = workflow["jobs"]["select"]["steps"][3]["env"]
    assert env["INPUT_SOURCE_COMMIT"] == "${{ inputs.source_commit }}"
    assert env["RUN_WORKFLOW_SHA"] == "${{ github.workflow_sha }}"
    assert env["RUN_SHA"] == "${{ github.sha }}"
    assert env["RUN_REF"] == "${{ github.ref }}"
    assert workflow["jobs"]["select"]["steps"][0]["with"]["ref"] == "${{ github.sha }}"
    assert workflow["jobs"]["build"]["needs"] == "select"


def test_select_exposes_candidate_id_but_not_a_source_revision(workflow: dict) -> None:
    assert workflow["jobs"]["select"]["outputs"] == {
        "candidate_id": "${{ steps.select.outputs.candidate_id }}"
    }
    select = run_text(workflow["jobs"]["select"])
    output_lines = [line for line in select.splitlines() if "GITHUB_OUTPUT" in line]
    assert len(output_lines) == 1
    assert "candidate_id=" in output_lines[0]
    assert "source_commit=" not in output_lines[0]


def test_no_select_output_or_input_derived_revision_remains() -> None:
    text = CANDIDATE.read_text()
    assert "needs.select.outputs.source_commit" not in text
    assert "steps.select.outputs.source_commit" not in text
    assert text.count("${{ inputs.source_commit }}") == 1


def test_inputs_are_never_interpolated_into_shell(workflow: dict) -> None:
    for job_name, step in all_steps(workflow):
        assert "${{ inputs." not in step.get("run", ""), job_name
        assert "${{ github.event" not in step.get("run", ""), job_name


def test_every_checkout_uses_the_trusted_run_revision(workflow: dict) -> None:
    checkouts = 0
    for job_name, step in all_steps(workflow):
        if step.get("uses", "").startswith("actions/checkout@"):
            checkouts += 1
            assert step["with"]["ref"] == "${{ github.sha }}", job_name
    assert checkouts == 6
    for job_name in ("build", "publish", "smoke", "bundle", "carrier"):
        assert workflow["jobs"][job_name]["steps"][0]["uses"].startswith("actions/checkout@")


def test_downstream_source_commit_provenance_uses_github_sha(workflow: dict) -> None:
    found = []
    for job_name, job in workflow["jobs"].items():
        for scope in [job, *job.get("steps", [])]:
            value = (scope.get("env") or {}).get("SOURCE_COMMIT")
            if value is not None:
                found.append(job_name)
                assert value == "${{ github.sha }}", job_name
    assert sorted(found) == ["build", "publish", "select"]


def test_no_input_or_job_output_reaches_a_checkout_ref(workflow: dict) -> None:
    for job_name, step in all_steps(workflow):
        ref = (step.get("with") or {}).get("ref")
        if ref is not None:
            assert "inputs." not in ref and "outputs." not in ref, job_name


# --- permissions -----------------------------------------------------------------------


def test_workflow_default_permissions_deny_all(workflow: dict) -> None:
    assert workflow["permissions"] == {}


def test_job_permissions_are_minimal(workflow: dict) -> None:
    assert set(workflow["jobs"]) == set(EXPECTED_PERMISSIONS)
    for job_name, expected in EXPECTED_PERMISSIONS.items():
        assert workflow["jobs"][job_name]["permissions"] == expected, job_name


def test_no_write_all_environment_or_personal_credentials(workflow: dict) -> None:
    text = CANDIDATE.read_text()
    assert "write-all" not in text
    assert "secrets." not in text.replace("secrets.GITHUB_TOKEN", "")
    for job in workflow["jobs"].values():
        assert "environment" not in job


def test_only_non_dry_run_jobs_receive_the_token_for_registry_login(workflow: dict) -> None:
    for job_name, job in workflow["jobs"].items():
        logs_in = "docker login" in run_text(job)
        if job_name in NON_PUBLISHING_JOBS:
            assert not logs_in, job_name
        if logs_in:
            assert job_name in ("publish", "smoke")
    for job_name in ("build", "dry-run-report"):
        assert "secrets.GITHUB_TOKEN" not in yaml.safe_dump(workflow["jobs"][job_name])


def test_select_uses_the_token_only_to_read_exact_commit_ci_evidence(workflow: dict) -> None:
    select = workflow["jobs"]["select"]
    token_steps = [s for s in select["steps"] if "secrets.GITHUB_TOKEN" in yaml.safe_dump(s)]
    assert len(token_steps) == 1
    step = token_steps[0]
    assert step["env"]["GH_TOKEN"] == "${{ secrets.GITHUB_TOKEN }}"
    assert step["env"]["SOURCE_COMMIT"] == "${{ github.sha }}"
    command = step["run"]
    assert command.startswith("gh api --method GET ")
    assert '/commits/${SOURCE_COMMIT}/check-runs"' in command
    assert '-f check_name="Test and Lint"' in command
    assert "-F app_id=15368" in command
    assert "verify-ci" in command
    assert '--source-commit "$SOURCE_COMMIT"' in command


def test_ci_evidence_gate_runs_before_any_build(workflow: dict) -> None:
    names = [step.get("name", "") for step in workflow["jobs"]["select"]["steps"]]
    rule = names.index("Enforce strict source rule and derive candidate_id")
    ci = names.index("Require successful exact-commit Test and Lint CI evidence")
    assert rule < ci
    assert workflow["jobs"]["build"]["needs"] == "select"
    for job_name in EXPECTED_PERMISSIONS:
        if job_name != "select":
            assert "checks" not in workflow["jobs"][job_name]["permissions"], job_name


def test_only_carrier_persists_checkout_credentials(workflow: dict) -> None:
    for job_name, step in all_steps(workflow):
        if step.get("uses", "").startswith("actions/checkout@"):
            persisted = step.get("with", {}).get("persist-credentials", True)
            assert persisted is (job_name == "carrier"), job_name


# --- mechanically enforced dry run ---------------------------------------------------------


def test_publishing_jobs_never_run_in_dry_run(workflow: dict) -> None:
    for job_name in PUBLISHING_JOBS:
        assert workflow["jobs"][job_name]["if"] == "${{ !inputs.dry_run }}", job_name
    assert workflow["jobs"]["dry-run-report"]["if"] == "${{ inputs.dry_run }}"


def test_dry_run_copy_destination_parent_exists_before_skopeo_copy(workflow: dict) -> None:
    """The oci:<path>:<tag> parent must exist before Skopeo resolves it (run 47760905453)."""
    steps = [
        step
        for step in workflow["jobs"]["dry-run-report"]["steps"]
        if "skopeo copy" in step.get("run", "")
    ]
    assert len(steps) == 1
    lines = [line.strip() for line in steps[0]["run"].splitlines()]
    copy_lines = [i for i, line in enumerate(lines) if line.startswith("skopeo copy")]
    assert len(copy_lines) == 1
    copy_line = lines[copy_lines[0]]
    destination = re.search(r'"oci:([^"/]+)/\$name:check"', copy_line)
    assert destination, copy_line
    parent = destination.group(1)
    mkdir = lines.index(f"mkdir -p {parent}")
    loop = lines.index("for dir in oci/oci-*; do")
    assert mkdir < loop < copy_lines[0]
    assert "done" in lines[copy_lines[0]:]
    assert lines.index("done", copy_lines[0]) > copy_lines[0]


def test_dry_run_jobs_hold_no_write_or_package_scope(workflow: dict) -> None:
    for job_name in NON_PUBLISHING_JOBS:
        permissions = workflow["jobs"][job_name]["permissions"]
        assert "packages" not in permissions, job_name
        assert "write" not in permissions.values(), job_name


@pytest.mark.parametrize(
    "operation",
    ["docker login", "docker push", "imagetools create", "skopeo copy", "git push", "--push"],
)
def test_registry_and_branch_mutation_only_in_publishing_jobs(workflow: dict, operation) -> None:
    for job_name in NON_PUBLISHING_JOBS:
        text = run_text(workflow["jobs"][job_name])
        if operation == "skopeo copy" and job_name == "dry-run-report":
            assert 'docker://' not in text
            continue
        assert operation not in text, (job_name, operation)


def test_carrier_publication_is_serialized_and_last(workflow: dict) -> None:
    carrier = workflow["jobs"]["carrier"]
    assert carrier["concurrency"] == {
        "group": "release-candidates-carrier",
        "cancel-in-progress": False,
    }
    assert carrier["needs"] == ["select", "bundle"]
    assert workflow["jobs"]["bundle"]["needs"] == ["select", "publish", "smoke"]


# --- native builds ----------------------------------------------------------------------


def test_builds_use_native_runners_without_emulation(workflow: dict) -> None:
    matrix = workflow["jobs"]["build"]["strategy"]["matrix"]
    assert matrix["component"] == ["orchestrator", "worker", "research_agent", "analysis_agent"]
    assert matrix["arch"] == ["amd64", "arm64"]
    assert {"arch": "amd64", "runner": "ubuntu-24.04"} in matrix["include"]
    assert {"arch": "arm64", "runner": "ubuntu-24.04-arm"} in matrix["include"]
    text = CANDIDATE.read_text().lower()
    for forbidden in ("qemu", "binfmt", "setup-qemu", "--platform linux/amd64,linux/arm64"):
        assert forbidden not in text
    build = run_text(workflow["jobs"]["build"])
    assert 'require-native-arch "$ARCH"' in build
    assert '--platform "linux/$ARCH"' in build


def test_builds_disable_attestation_children(workflow: dict) -> None:
    build = run_text(workflow["jobs"]["build"])
    assert "--provenance=false" in build
    assert "--sbom=false" in build


def test_buildkit_image_is_digest_pinned(workflow: dict) -> None:
    assert re.fullmatch(
        r"docker\.io/moby/buildkit:v[0-9.]+@sha256:[0-9a-f]{64}", workflow["env"]["BUILDKIT_IMAGE"]
    )


def test_smoke_runs_natively_on_amd64_against_published_digests(workflow: dict) -> None:
    smoke = workflow["jobs"]["smoke"]
    assert smoke["runs-on"] == "ubuntu-24.04"
    text = run_text(smoke)
    assert "require-native-arch amd64" in text
    assert 'linux_amd64_digest' in text
    assert "docker pull --quiet --platform linux/amd64" in text


# --- tags, pins, and forbidden behavior ------------------------------------------------------


def test_no_deployment_authority_tags_are_published(workflow: dict) -> None:
    publish = run_text(workflow["jobs"]["publish"])
    assert "check-tag" in publish
    for tag in (":latest", ":dev", ":prod", "-t latest"):
        assert tag not in CANDIDATE.read_text()


@pytest.mark.parametrize("path", [CANDIDATE, CI])
def test_every_action_is_pinned_to_a_verified_full_sha(path: Path) -> None:
    uses = re.findall(r"uses:\s*([^\s#]+)(?:\s*#\s*(\S+))?", path.read_text())
    assert uses
    for reference, comment in uses:
        action, _, sha = reference.partition("@")
        assert action in VERIFIED_PINS, action
        assert (sha, comment) == VERIFIED_PINS[action], reference


def test_candidate_path_uses_no_third_party_docker_actions() -> None:
    assert "docker/" not in "".join(re.findall(r"uses:\s*(\S+)", CANDIDATE.read_text()))


@pytest.mark.parametrize(
    "forbidden",
    [
        "gh release",
        "git tag",
        "releases",
        "DELETE",
        "--method delete",
        "packages/container",
        "versions/",
        "ssh ",
        "scp ",
        "docker compose up",
        "compose.release.yaml up",
        "home-core",
        "cloudflare",
        "uptimerobot",
        "validate-acceptance",
        "acceptance-record",
        "deployment",
    ],
)
def test_no_deployment_acceptance_release_or_deletion_behavior(
    workflow: dict, forbidden: str
) -> None:
    """Executed commands and actions only; human-readable summary text is excluded."""
    executed = []
    for _, step in all_steps(workflow):
        executed.append(step.get("uses", ""))
        executed.extend(
            line
            for line in step.get("run", "").splitlines()
            if not line.strip().startswith("echo")
        )
    assert forbidden.lower() not in "\n".join(executed).lower()


@pytest.mark.parametrize(
    ("job_name", "python"), [("publish", "python3"), ("bundle", "python")]
)
def test_registry_reported_digest_is_validated_before_use(
    workflow: dict, job_name: str, python: str
) -> None:
    text = run_text(workflow["jobs"][job_name])
    extracted = text.index('reported="$(docker buildx imagetools inspect')
    gate = text.index(
        f'reported="$({python} scripts/candidate_registry.py check-digest "$reported")"'
    )
    first_use = text.index('@${reported}')
    assert extracted < gate < first_use
    assert text.count("check-digest") == 1
    assert "defaults" not in workflow  # default Linux run shell is ``bash -e``


def run_digest_gate(tmp_path: Path, reported: str) -> subprocess.CompletedProcess[str]:
    """Execute the workflow's gate line under ``bash -e`` (the default run shell)."""
    script = (
        'reported="$("$PYTHON" "$REGISTRY" check-digest "$reported")"\n'
        'echo "USED ghcr.io/x@${reported}"\n'
    )
    return subprocess.run(
        ["bash", "-e", "-c", script],
        env={
            "reported": reported,
            "PYTHON": sys.executable,
            "REGISTRY": str(REPO_ROOT / "scripts" / "candidate_registry.py"),
            "PATH": "/usr/bin:/bin",
        },
        capture_output=True,
        text=True,
        cwd=tmp_path,
        check=False,
    )


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash is required")
@pytest.mark.parametrize(
    "reported", ["sha256:" + "A" * 64, "sha256:abc", "sha256:" + "a" * 64 + ";touch x", ""]
)
def test_malformed_reported_digest_stops_bash_before_reference_use(
    tmp_path: Path, reported: str
) -> None:
    completed = run_digest_gate(tmp_path, reported)
    assert completed.returncode != 0
    assert "USED" not in completed.stdout
    assert not (tmp_path / "x").exists()


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash is required")
def test_valid_reported_digest_passes_bash_gate(tmp_path: Path) -> None:
    value = "sha256:" + "b" * 64
    completed = run_digest_gate(tmp_path, value)
    assert completed.returncode == 0
    assert completed.stdout == f"USED ghcr.io/x@{value}\n"


def test_ci_workflow_is_otherwise_unchanged_in_authority() -> None:
    ci = load(CI)
    assert ci["permissions"] == {"contents": "read"}
    assert set(ci["on"]) == {"push", "pull_request"}
    assert "packages" not in CI.read_text()
    # Exact commands: a Docker-backed suite that skips has proved nothing, so each one
    # must refuse skips. A new pytest step must be added here, guarded if it needs Docker.
    commands = [step.get("run", "") for step in ci["jobs"]["test"]["steps"]]
    assert [command for command in commands if "pytest" in command] == [
        "pytest -q --durations=25",
        *(
            f"pytest -q -m {marker} --fail-on-skip -rs --durations=25"
            for marker in ("redis", "live_redis_rotation", "live_redis_acl", "container_runtime")
        ),
    ]


# --- carrier failure propagation (run 47905503745 false-green) -------------------------------


def carrier_publish_step(workflow: dict) -> dict:
    steps = workflow["jobs"]["carrier"]["steps"]
    matches = [step for step in steps if "candidate_carrier.py publish" in step.get("run", "")]
    assert len(matches) == 1
    return matches[0]


def test_carrier_publisher_failure_fails_step_before_any_summary(workflow: dict) -> None:
    """The publisher pipeline must propagate failure; the evidence summary
    is written only after the publisher succeeds."""
    run = carrier_publish_step(workflow)["run"]
    lines = run.splitlines()
    pipefail = next(i for i, line in enumerate(lines) if "set -o pipefail" in line)
    publisher = next(
        i for i, line in enumerate(lines) if "candidate_carrier.py publish" in line
    )
    summary = next(i for i, line in enumerate(lines) if "GITHUB_STEP_SUMMARY" in line)
    assert pipefail < publisher < summary
    assert "tee carrier.txt" in lines[publisher]


def run_carrier_step_shape(tmp_path: Path, *, pipefail: bool) -> subprocess.CompletedProcess[str]:
    """Execute the workflow step shape: failing publisher piped to tee,
    then a success summary append (the default run shell is ``bash -e``)."""
    script_lines = []
    if pipefail:
        script_lines.append("set -o pipefail")
    script_lines.append(
        f'"{sys.executable}" -c "import sys; print(\'publisher output\'); sys.exit(1)"'
        " 2>&1 | tee carrier.txt"
    )
    script_lines.append('{ echo "## success evidence"; } >> "$SUMMARY"')
    return subprocess.run(
        ["bash", "-e", "-c", "\n".join(script_lines)],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env={"SUMMARY": str(tmp_path / "summary.md"), "PATH": "/usr/bin:/bin"},
        check=False,
    )


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash is required")
def test_carrier_pipeline_without_pipefail_is_false_green(tmp_path: Path) -> None:
    """Control: without pipefail the failed publisher is hidden by tee and
    the step wrongly reports success (the run 47905503745 defect)."""
    completed = run_carrier_step_shape(tmp_path, pipefail=False)
    assert completed.returncode == 0
    assert (tmp_path / "carrier.txt").read_text().strip() == "publisher output"
    assert "success evidence" in (tmp_path / "summary.md").read_text()


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash is required")
def test_carrier_pipeline_with_pipefail_reports_failure(tmp_path: Path) -> None:
    """Publisher failure fails the step and emits no success summary."""
    completed = run_carrier_step_shape(tmp_path, pipefail=True)
    assert completed.returncode != 0
    assert (tmp_path / "carrier.txt").read_text().strip() == "publisher output"
    summary = tmp_path / "summary.md"
    assert not summary.exists() or "success evidence" not in summary.read_text()
