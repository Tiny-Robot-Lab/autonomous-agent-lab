#!/usr/bin/env python3
"""Candidate selection, provenance, smoke, and bundle-generation orchestration.

ADR-0016 Increment 2: Native Multi-Platform GHCR Publication.

This module glues the candidate-publication workflow to the merged Increment 1
tooling. It does not implement a second manifest or bundle format: bundle
construction is delegated to ``scripts/candidate_bundle.py generate``.

Strict v1 source rule (approved by Tom): a candidate may only be built from
the exact current reviewed ``main`` commit, so the dispatched source commit,
``github.sha`` and ``github.workflow_sha`` must all be the same full SHA and the
dispatched ref must be ``refs/heads/main``. There is no implicit "latest main"
authority after selection.

Nothing here publishes, deploys, accepts, or tags anything. The selection,
native-architecture, Dockerfile and smoke subcommands are standard-library
only so they run on the native runners' system Python without extra installs.
"""

from __future__ import annotations

import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import argparse
import datetime
import json
import platform
import re
import subprocess
from collections.abc import Mapping, Sequence
from typing import Any

from scripts.candidate_manifest import (
    APP_IMAGE_NAMES,
    GOVERNED_BUNDLE_FILES,
    ManifestError,
    validate_candidate_id,
    validate_commit_sha,
)
from scripts.candidate_registry import (
    PLATFORM_FIELDS,
    REDIS_REPOSITORY,
    SMOKE_SCHEMA_VERSION,
    SMOKE_USER,
    RegistryError,
    validate_publication,
    validate_smoke_evidence,
)

MAIN_REF = "refs/heads/main"

# Exact-commit CI evidence (F4). The candidate depends on the repository's
# required status check rather than duplicating heavy CI gates. The check name
# and the GitHub Actions app id match the required check in the main-branch
# ruleset ("Test and Lint", integration 15368).
REQUIRED_CI_CHECK = "Test and Lint"
GITHUB_ACTIONS_APP_ID = 15368

# The approved Redis identity. A different tag in compose.yaml is a separate
# Redis compatibility decision (ADR-0016 section 13) and fails closed here.
APPROVED_REDIS_TAG = "7.4.12-alpine"
APPROVED_REDIS_VERSION = "7.4.12"

SECRET_CONTRACT_VERSION = 1
# Approved by Tom for Increment 2 candidates; a factual statement, not a
# reference to a later increment.
ROLLBACK_REASON = (
    "no previously accepted production candidate exists against which Redis "
    "state rollback compatibility can be established"
)

# Bounded import/runtime checks, identical to the CI packaging gate.
SMOKE_CHECKS = {
    "orchestrator": (
        "import agent_contracts; import orchestrator.presentation.api; "
        "open('/app/src/orchestrator/presentation/index.html', 'rb').read(1)"
    ),
    "worker": (
        "import agent_contracts; import agent_policy; import agent_infrastructure; "
        "import worker.main"
    ),
    "research_agent": (
        "import agent_contracts; import agent_policy; import agent_infrastructure; "
        "import research_agent.main"
    ),
    "analysis_agent": (
        "import agent_contracts; import agent_infrastructure; import analysis_agent.main"
    ),
}

DOCKERFILES = {
    "orchestrator": "services/orchestrator/Dockerfile",
    "worker": "services/worker/Dockerfile",
    "research_agent": "services/research_agent/Dockerfile",
    "analysis_agent": "services/analysis_agent/Dockerfile",
}

_MACHINE_TO_ARCH = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}
_RUN_ID_RE = re.compile(r"[1-9][0-9]{0,19}\Z")
_DATE_RE = re.compile(r"\d{8}\Z")


class PublicationError(ValueError):
    """Candidate selection or publication orchestration failed closed."""


def _commit(value: object, *, field: str) -> str:
    try:
        return validate_commit_sha(value, field=field)
    except ManifestError as exc:
        raise PublicationError(str(exc)) from exc


def select_candidate(
    *,
    source_commit: object,
    github_sha: object,
    workflow_sha: object,
    ref: object,
    run_id: object,
    date: object,
) -> dict[str, str]:
    """Apply the strict v1 source rule and derive the candidate_id."""
    if source_commit in (None, ""):
        raise PublicationError("source_commit is required")
    source = _commit(source_commit, field="source_commit")
    sha = _commit(github_sha, field="github.sha")
    workflow = _commit(workflow_sha, field="github.workflow_sha")
    if ref != MAIN_REF:
        raise PublicationError(f"candidates may only be dispatched from {MAIN_REF}")
    if not source == sha == workflow:
        raise PublicationError(
            "source_commit, github.sha and github.workflow_sha must be the same commit "
            "(strict v1 source rule: exact current reviewed main only)"
        )
    if not isinstance(run_id, str) or not _RUN_ID_RE.fullmatch(run_id):
        raise PublicationError("run_id must be a positive decimal workflow run identifier")
    if not isinstance(date, str) or not _DATE_RE.fullmatch(date):
        raise PublicationError("date must be a UTC YYYYMMDD value")
    try:
        datetime.datetime.strptime(date, "%Y%m%d")
    except ValueError as exc:
        raise PublicationError("date must be a real calendar date") from exc
    candidate_id = f"{date}-{source[:12]}-r{run_id}"
    try:
        validate_candidate_id(candidate_id)
    except ManifestError as exc:
        raise PublicationError(str(exc)) from exc
    return {
        "candidate_id": candidate_id,
        "source_commit": source,
        "workflow_commit": workflow,
        "workflow_run": run_id,
    }


def verify_ci_evidence(document: object, *, source_commit: object) -> dict[str, Any]:
    """Require a successful required CI check for exactly ``source_commit``.

    ``document`` is the GitHub "list check runs for a Git reference" response,
    queried with ``check_name`` and ``app_id``. Missing, pending, failed,
    cancelled, or otherwise unsuccessful evidence fails closed, as does a
    response that is incomplete or names another commit, check, or app.
    """
    source = _commit(source_commit, field="source_commit")
    if not isinstance(document, Mapping):
        raise PublicationError("CI evidence must be a JSON object")
    runs = document.get("check_runs")
    total = document.get("total_count")
    if not isinstance(runs, list) or not isinstance(total, int) or isinstance(total, bool):
        raise PublicationError("CI evidence is malformed (check_runs/total_count)")
    if total != len(runs):
        raise PublicationError("CI evidence is incomplete (paginated or truncated response)")
    if not runs:
        raise PublicationError(
            f"no {REQUIRED_CI_CHECK!r} check run exists for source commit {source}"
        )
    for run in runs:
        if not isinstance(run, Mapping):
            raise PublicationError("CI evidence check runs must be JSON objects")
        app = run.get("app")
        app_id = app.get("id") if isinstance(app, Mapping) else None
        if run.get("name") != REQUIRED_CI_CHECK or app_id != GITHUB_ACTIONS_APP_ID:
            raise PublicationError("CI evidence names an unexpected check or app")
        if run.get("head_sha") != source:
            raise PublicationError("CI evidence belongs to a different commit")
        if run.get("status") != "completed":
            raise PublicationError(
                f"{REQUIRED_CI_CHECK!r} has not completed for source commit {source}"
            )
        if run.get("conclusion") != "success":
            raise PublicationError(
                f"{REQUIRED_CI_CHECK!r} concluded {run.get('conclusion')!r} "
                f"for source commit {source}; a successful run is required"
            )
    return {"check": REQUIRED_CI_CHECK, "source_commit": source, "runs": len(runs)}


def approved_redis_reference(compose_path: Path) -> dict[str, str]:
    """Read the Redis reference from source Compose and require the approved tag."""
    import yaml  # bundle-job dependency only; native build jobs stay stdlib-only

    try:
        document = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise PublicationError(f"cannot read source Compose {compose_path}: {exc}") from exc
    try:
        image = document["services"]["redis"]["image"]
    except (KeyError, TypeError) as exc:
        raise PublicationError("source Compose has no services.redis.image") from exc
    if not isinstance(image, str) or image.count(":") != 1 or "@" in image:
        raise PublicationError("services.redis.image must be redis:<tag>")
    name, _, tag = image.partition(":")
    if name != "redis":
        raise PublicationError("services.redis.image must reference the official redis image")
    if tag != APPROVED_REDIS_TAG:
        raise PublicationError(
            f"source Compose Redis tag {tag!r} differs from the approved {APPROVED_REDIS_TAG!r}; "
            "a Redis change is a separate compatibility decision"
        )
    return {
        "repository": REDIS_REPOSITORY,
        "tag": APPROVED_REDIS_TAG,
        "version": APPROVED_REDIS_VERSION,
        "reference": f"{REDIS_REPOSITORY}:{APPROVED_REDIS_TAG}",
    }


def native_arch(machine: str | None = None) -> str:
    value = (machine or platform.machine()).lower()
    if value not in _MACHINE_TO_ARCH:
        raise PublicationError(f"unsupported runner machine architecture: {value!r}")
    return _MACHINE_TO_ARCH[value]


def require_native_arch(expected: str, *, machine: str | None = None) -> str:
    actual = native_arch(machine)
    if actual != expected:
        raise PublicationError(
            f"runner is {actual}, expected native {expected}; emulated builds are not permitted"
        )
    return actual


def smoke_command(*, component: str, image: str, arch: str) -> list[str]:
    if component not in SMOKE_CHECKS:
        raise PublicationError(f"unknown component: {component!r}")
    return [
        "docker",
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "none",
        "--platform",
        f"linux/{arch}",
        "--user",
        SMOKE_USER,
        "--entrypoint",
        "python",
        image,
        "-c",
        SMOKE_CHECKS[component],
    ]


def run_smoke(
    *, component: str, image: str, arch: str, runner=subprocess.run
) -> dict[str, Any]:
    """Run the bounded import/runtime check natively and return evidence."""
    runner_arch = native_arch()
    if runner_arch != arch:
        raise PublicationError(f"smoke for linux/{arch} must run on a native {arch} runner")
    completed = runner(
        smoke_command(component=component, image=image, arch=arch),
        check=False,
        capture_output=True,
        text=True,
        timeout=300,
    )
    return {
        "schema_version": SMOKE_SCHEMA_VERSION,
        "component": component,
        "image": image,
        "platform": f"linux/{arch}",
        "runner_arch": runner_arch,
        "user": SMOKE_USER,
        "result": "passed" if completed.returncode == 0 else "failed",
    }


def generate_bundle_argv(
    *,
    selection: Mapping[str, str],
    publication: Mapping[str, Any],
    redis_reference: Mapping[str, str],
    redis_children: Mapping[str, str],
    smoke_evidence: Sequence[Any],
    output_dir: str,
    source_compose: str,
    support_dir: str,
) -> list[str]:
    """Translate verified evidence into ``candidate_bundle.py generate`` arguments."""
    try:
        validated = validate_publication(publication)
        validate_smoke_evidence(smoke_evidence, publication=validated)
    except RegistryError as exc:
        raise PublicationError(str(exc)) from exc
    if validated["candidate_id"] != selection["candidate_id"]:
        raise PublicationError("publication candidate_id differs from the selected candidate")
    if validated["source_commit"] != selection["source_commit"]:
        raise PublicationError("publication source commit differs from the selected commit")
    if set(redis_children) != {"index_digest", *PLATFORM_FIELDS.values()}:
        raise PublicationError("redis children must name the index and both platform children")
    argv = [
        "generate",
        "--candidate-id",
        selection["candidate_id"],
        "--source-commit",
        selection["source_commit"],
        "--workflow-run",
        selection["workflow_run"],
        "--workflow-commit",
        selection["workflow_commit"],
    ]
    for name in APP_IMAGE_NAMES:
        image = validated["images"][name]
        argv += ["--app-image", f"{name}={image['repository']}@{image['index_digest']}"]
        argv += ["--app-platform", f"{name}/amd64={image['linux_amd64_digest']}"]
        argv += ["--app-platform", f"{name}/arm64={image['linux_arm64_digest']}"]
        argv += ["--app-tag", f"{name}={selection['candidate_id']}"]
    argv += [
        "--redis-image",
        f"{redis_reference['repository']}@{redis_children['index_digest']}",
        "--redis-platform",
        f"amd64={redis_children['linux_amd64_digest']}",
        "--redis-platform",
        f"arm64={redis_children['linux_arm64_digest']}",
        "--redis-version",
        redis_reference["version"],
        "--redis-tag",
        redis_reference["tag"],
        "--secret-contract-version",
        str(SECRET_CONTRACT_VERSION),
        "--rollback-safe",
        "false",
        "--rollback-reason",
        ROLLBACK_REASON,
        "--source-compose",
        source_compose,
        "--support-dir",
        support_dir,
        "--output-dir",
        output_dir,
    ]
    return argv


def compare_bundles(first: Path, second: Path) -> None:
    """Prove two independently generated bundles are byte-identical."""
    for root in (first, second):
        inventory = sorted(
            p.relative_to(root).as_posix() for p in root.rglob("*") if not p.is_dir()
        )
        if inventory != sorted(GOVERNED_BUNDLE_FILES):
            raise PublicationError(f"bundle inventory differs from the governed set: {root}")
    for relative in GOVERNED_BUNDLE_FILES:
        if (first / relative).read_bytes() != (second / relative).read_bytes():
            raise PublicationError(f"bundle regeneration is not byte-identical: {relative}")


def _read_json(path: str) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PublicationError(f"cannot read JSON {path}: {exc}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="candidate-publication",
        description="ADR-0016 Increment 2 candidate selection and bundle orchestration",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    select = sub.add_parser("select", help="apply the strict source rule; derive candidate_id")
    select.add_argument("--source-commit", required=True)
    select.add_argument("--github-sha", required=True)
    select.add_argument("--workflow-sha", required=True)
    select.add_argument("--ref", required=True)
    select.add_argument("--run-id", required=True)
    select.add_argument("--date", required=True)
    select.add_argument("--output", required=True, help="selection JSON output path")

    ci = sub.add_parser("verify-ci", help="require successful exact-commit CI evidence")
    ci.add_argument("--check-runs", required=True, help="check-runs API response JSON")
    ci.add_argument("--source-commit", required=True)

    redis = sub.add_parser("redis-reference", help="print the approved Redis tag reference")
    redis.add_argument("--source-compose", required=True)
    redis.add_argument("--output", required=True)

    arch = sub.add_parser("require-native-arch", help="refuse a non-native runner")
    arch.add_argument("arch", choices=("amd64", "arm64"))

    dockerfile = sub.add_parser("dockerfile", help="print a component Dockerfile path")
    dockerfile.add_argument("component", choices=APP_IMAGE_NAMES)

    smoke = sub.add_parser("smoke", help="run the bounded native import check")
    smoke.add_argument("--component", required=True, choices=APP_IMAGE_NAMES)
    smoke.add_argument("--image", required=True)
    smoke.add_argument("--arch", required=True, choices=("amd64", "arm64"))
    smoke.add_argument("--evidence-output", required=True)

    generate = sub.add_parser("generate", help="generate the Candidate Bundle from evidence")
    generate.add_argument("--selection", required=True)
    generate.add_argument("--publication", required=True)
    generate.add_argument("--redis-reference", required=True)
    generate.add_argument("--redis-children", required=True)
    generate.add_argument("--smoke-evidence", nargs="+", required=True)
    generate.add_argument("--source-compose", required=True)
    generate.add_argument("--support-dir", required=True)
    generate.add_argument("--output-dir", required=True)

    compare = sub.add_parser("compare-bundles", help="prove byte-identical regeneration")
    compare.add_argument("first")
    compare.add_argument("second")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "select":
            selection = select_candidate(
                source_commit=args.source_commit,
                github_sha=args.github_sha,
                workflow_sha=args.workflow_sha,
                ref=args.ref,
                run_id=args.run_id,
                date=args.date,
            )
            Path(args.output).write_text(
                json.dumps(selection, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            print(f"candidate_id: {selection['candidate_id']}")
            print(f"source_commit: {selection['source_commit']}")
        elif args.command == "verify-ci":
            result = verify_ci_evidence(
                _read_json(args.check_runs), source_commit=args.source_commit
            )
            print(
                f"ci: {result['check']} succeeded for {result['source_commit']} "
                f"({result['runs']} latest run(s))"
            )
        elif args.command == "redis-reference":
            reference = approved_redis_reference(Path(args.source_compose))
            Path(args.output).write_text(
                json.dumps(reference, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            print(reference["reference"])
        elif args.command == "require-native-arch":
            print(f"native runner architecture: {require_native_arch(args.arch)}")
        elif args.command == "dockerfile":
            print(DOCKERFILES[args.component])
        elif args.command == "smoke":
            evidence = run_smoke(component=args.component, image=args.image, arch=args.arch)
            Path(args.evidence_output).write_text(
                json.dumps(evidence, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            print(f"{args.component} linux/{args.arch} {args.image}: {evidence['result']}")
            if evidence["result"] != "passed":
                return 1
        elif args.command == "generate":
            bundle_argv = generate_bundle_argv(
                selection=_read_json(args.selection),
                publication=_read_json(args.publication),
                redis_reference=_read_json(args.redis_reference),
                redis_children=_read_json(args.redis_children),
                smoke_evidence=[_read_json(path) for path in args.smoke_evidence],
                output_dir=args.output_dir,
                source_compose=args.source_compose,
                support_dir=args.support_dir,
            )
            from scripts.candidate_bundle import main as candidate_bundle_main

            return candidate_bundle_main(bundle_argv)
        elif args.command == "compare-bundles":
            compare_bundles(Path(args.first), Path(args.second))
            print("bundle regeneration: byte-identical")
    except (PublicationError, RegistryError, ManifestError) as exc:
        print(f"candidate-publication: error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
