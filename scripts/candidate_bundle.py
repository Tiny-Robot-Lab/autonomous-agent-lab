#!/usr/bin/env python3
"""Deterministic local tooling for ADR-0016 Candidate Bundles (Increment 1).

Subcommands (all local, no network, no GHCR, no deployment):

- generate: build a Candidate Bundle from explicit inputs;
- validate-manifest: validate a candidate-manifest.json file;
- validate-acceptance: bind an acceptance record to a Candidate Manifest;
- validate-compose: validate a release Compose file against a manifest;
- verify-bundle: verify bundle hashes and the closed file inventory;
- check-carrier: check an append-only carrier update without remote writes.

Creating the real ``release-candidates`` branch, publishing images, creating
acceptance records for Tom, and deploying anywhere are Increment 2+ and are
not implemented here.
"""

from __future__ import annotations

import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import argparse
import hashlib
from collections.abc import Sequence

import yaml

from scripts.candidate_manifest import (
    ACL_TEMPLATE_BUNDLE_PATH,
    APP_IMAGE_NAMES,
    RUNTIME_SUPPORT_FILES,
    AcceptanceError,
    CarrierError,
    ManifestError,
    Sha256SumsError,
    compute_manifest_sha256,
    load_acceptance_file,
    load_manifest_file,
    validate_acceptance,
    validate_candidate_id,
    validate_digest,
)
from scripts.candidate_release import (
    BundleError,
    ReleaseComposeError,
    build_bundle,
    check_carrier_update,
    dump_release_compose,
    generate_release_compose,
    verify_bundle,
    verify_release_compose_file,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCE_COMPOSE = REPO_ROOT / "compose.yaml"
DEFAULT_SUPPORT_DIR = REPO_ROOT / "infrastructure" / "redis"

EXPECTED_ERRORS = (
    ManifestError,
    AcceptanceError,
    ReleaseComposeError,
    BundleError,
    CarrierError,
    Sha256SumsError,
)


def _fail(message: str) -> int:
    print(f"candidate-bundle: error: {message}", file=sys.stderr)
    return 1


def _parse_pinned_image(spec: str, *, option: str) -> tuple[str, str, str]:
    name, separator, reference = spec.partition("=")
    if not separator or not name:
        raise ManifestError(f"{option} must look like name=repository@sha256:<hex>")
    repository, at, digest = reference.rpartition("@")
    if not at or not repository:
        raise ManifestError(f"{option} must pin repository@sha256:<hex>: {spec}")
    validate_digest(digest, field=option)
    return name, repository, f"{repository}@{digest}"


def _parse_platform_digest(
    spec: str, *, option: str, names: tuple[str, ...] | None = None
) -> tuple[str, str, str]:
    name, separator, digest = spec.partition("=")
    if not separator or not name:
        raise ManifestError(f"{option} must look like name/arch=sha256:<hex>")
    if "/" not in name:
        raise ManifestError(f"{option} must look like name/arch=sha256:<hex>: {spec}")
    owner, _, arch = name.partition("/")
    if arch not in ("amd64", "arm64"):
        raise ManifestError(f"{option} platform must be amd64 or arm64: {spec}")
    if names is not None and owner not in names:
        raise ManifestError(f"{option} names an unknown component: {owner}")
    validate_digest(digest, field=option)
    return owner, f"linux/{arch}", digest


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="candidate-bundle",
        description="ADR-0016 Increment 1 local Candidate Bundle tooling",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    generate = subparsers.add_parser("generate", help="generate a Candidate Bundle")
    generate.add_argument("--candidate-id", required=True)
    generate.add_argument("--source-commit", required=True)
    generate.add_argument("--workflow-run", required=True)
    generate.add_argument("--workflow-commit", required=True)
    generate.add_argument(
        "--app-image",
        action="append",
        default=[],
        metavar="NAME=REPOSITORY@sha256:<hex>",
        help="pinned application index image (repeat for all four images)",
    )
    generate.add_argument(
        "--app-platform",
        action="append",
        default=[],
        metavar="NAME/ARCH=sha256:<hex>",
        help="platform-child digest with ARCH in {amd64, arm64}",
    )
    generate.add_argument("--app-tag", action="append", default=[], metavar="NAME=TAG")
    generate.add_argument("--redis-image", required=True, metavar="REPOSITORY@sha256:<hex>")
    generate.add_argument(
        "--redis-platform",
        action="append",
        default=[],
        metavar="ARCH=sha256:<hex>",
    )
    generate.add_argument("--redis-version", required=True)
    generate.add_argument("--redis-tag", required=True)
    generate.add_argument("--secret-contract-version", default="1")
    generate.add_argument("--rollback-safe", required=True, choices=("true", "false"))
    generate.add_argument("--rollback-reason", default=None)
    generate.add_argument("--rollback-procedure", default=None)
    generate.add_argument("--restore-rehearsed", action="store_true")
    generate.add_argument("--compatibility-statement", default=None)
    generate.add_argument("--source-compose", default=str(DEFAULT_SOURCE_COMPOSE))
    generate.add_argument("--support-dir", default=str(DEFAULT_SUPPORT_DIR))
    generate.add_argument("--output-dir", required=True)
    generate.add_argument(
        "--overwrite",
        action="store_true",
        help="replace an existing output directory (for tests and regeneration)",
    )

    validate_manifest = subparsers.add_parser(
        "validate-manifest", help="validate a candidate-manifest.json file"
    )
    validate_manifest.add_argument("manifest")

    validate_acceptance = subparsers.add_parser(
        "validate-acceptance", help="bind an acceptance record to a manifest"
    )
    validate_acceptance.add_argument("acceptance")
    validate_acceptance.add_argument("--manifest", required=True)

    validate_compose = subparsers.add_parser(
        "validate-compose", help="validate a release Compose file against a manifest"
    )
    validate_compose.add_argument("compose")
    validate_compose.add_argument("--manifest", required=True)
    validate_compose.add_argument("--bundle-root", default=None)

    verify = subparsers.add_parser("verify-bundle", help="verify a Candidate Bundle")
    verify.add_argument("bundle")

    carrier = subparsers.add_parser(
        "check-carrier", help="check an append-only carrier update (no remote writes)"
    )
    carrier.add_argument("--carrier-root", required=True)
    carrier.add_argument("--candidate-id", required=True)
    carrier.add_argument("--bundle-dir", required=True)
    return parser


def _load_source_compose(path: str) -> dict:
    try:
        document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise ManifestError(f"cannot read source Compose {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ManifestError(f"source Compose {path} is not valid YAML: {exc}") from exc
    if not isinstance(document, dict):
        raise ManifestError(f"source Compose {path} must be a mapping")
    return document


def run_generate(args: argparse.Namespace) -> int:
    try:
        candidate_id = validate_candidate_id(args.candidate_id)
        repositories: dict[str, str] = {}
        pinned: dict[str, str] = {}
        for spec in args.app_image:
            name, repository, reference = _parse_pinned_image(spec, option="--app-image")
            if name not in APP_IMAGE_NAMES:
                return _fail(f"--app-image names an unknown image: {name}")
            if name in pinned:
                return _fail(f"--app-image repeats image: {name}")
            repositories[name] = repository
            pinned[name] = reference
        if set(pinned) != set(APP_IMAGE_NAMES):
            return _fail(f"--app-image must pin exactly {sorted(APP_IMAGE_NAMES)}")
        children: dict[str, dict[str, str]] = {name: {} for name in APP_IMAGE_NAMES}
        for spec in args.app_platform:
            owner, platform, digest = _parse_platform_digest(
                spec, option="--app-platform", names=APP_IMAGE_NAMES
            )
            if platform in children[owner]:
                return _fail(f"--app-platform repeats {owner}/{platform}")
            children[owner][platform] = digest
        for name in APP_IMAGE_NAMES:
            if set(children[name]) != {"linux/amd64", "linux/arm64"}:
                return _fail(f"--app-platform must pin both platforms for {name}")
        tags: dict[str, str] = {}
        for spec in args.app_tag or []:
            name, separator, tag = spec.partition("=")
            if not separator or name not in APP_IMAGE_NAMES:
                return _fail(f"--app-tag must look like NAME=TAG with a known NAME: {spec}")
            tags[name] = tag
        redis_repo, _, redis_digest = args.redis_image.rpartition("@")
        if not redis_repo or args.redis_image.count("@") != 1:
            return _fail("--redis-image must look like REPOSITORY@sha256:<hex>")
        validate_digest(redis_digest, field="--redis-image")
        redis_children: dict[str, str] = {}
        for spec in args.redis_platform or []:
            arch, separator, digest = spec.partition("=")
            if not separator or arch not in ("amd64", "arm64"):
                return _fail(f"--redis-platform must look like ARCH=sha256:<hex>: {spec}")
            try:
                validate_digest(digest, field="--redis-platform")
            except ManifestError as exc:
                return _fail(str(exc))
            platform = f"linux/{arch}"
            if platform in redis_children:
                return _fail(f"--redis-platform repeats {platform}")
            redis_children[platform] = digest
        if set(redis_children) != {"linux/amd64", "linux/arm64"}:
            return _fail("--redis-platform must pin both linux/amd64 and linux/arm64")
        try:
            secret_contract_version = int(args.secret_contract_version)
        except ValueError:
            return _fail("--secret-contract-version must be an integer")
        support_dir = Path(args.support_dir)
        support_hashes: dict[str, str] = {}
        for relative in RUNTIME_SUPPORT_FILES:
            target = support_dir / relative.split("/", 1)[1]
            if target.is_symlink() or not target.is_file():
                return _fail(f"support directory is missing a regular file: {relative}")
            support_hashes[relative] = hashlib.sha256(target.read_bytes()).hexdigest()
        source_compose = _load_source_compose(args.source_compose)
        compose_document = generate_release_compose(
            source_compose, app_images=pinned, redis_image=args.redis_image
        )
        compose_text = dump_release_compose(compose_document)
        compose_sha256 = hashlib.sha256(compose_text.encode("utf-8")).hexdigest()
        rollback: dict[str, object] = {
            "redis_state_rollback_safe": args.rollback_safe == "true",
            "redis_version": args.redis_version,
            "redis_index_digest": redis_digest,
            "redis_linux_amd64_digest": redis_children["linux/amd64"],
            "redis_linux_arm64_digest": redis_children["linux/arm64"],
            "redis_acl_template_sha256": support_hashes[ACL_TEMPLATE_BUNDLE_PATH],
            "secret_contract_version": secret_contract_version,
            "reason": args.rollback_reason,
            "procedure": args.rollback_procedure,
            "restore_rehearsal": True if args.restore_rehearsed else None,
            "compatibility_statement": args.compatibility_statement,
        }
        rollback = {k: v for k, v in rollback.items() if v is not None}
        manifest = {
            "schema_version": 1,
            "candidate_id": candidate_id,
            "source": {
                "commit": args.source_commit,
                "workflow_run": args.workflow_run,
                "workflow_commit": args.workflow_commit,
            },
            "images": {
                name: {
                    **({"tag": tags[name]} if name in tags else {}),
                    "repository": repositories[name],
                    "index_digest": pinned[name].rpartition("@")[2],
                    "linux_amd64_digest": children[name]["linux/amd64"],
                    "linux_arm64_digest": children[name]["linux/arm64"],
                }
                for name in APP_IMAGE_NAMES
            },
            "redis": {
                "repository": redis_repo,
                "tag": args.redis_tag,
                "version": args.redis_version,
                "index_digest": redis_digest,
                "linux_amd64_digest": redis_children["linux/amd64"],
                "linux_arm64_digest": redis_children["linux/arm64"],
            },
            "release_compose_sha256": compose_sha256,
            "files": support_hashes,
            "rollback": rollback,
        }
        verified = build_bundle(
            output_dir=Path(args.output_dir),
            candidate_id=candidate_id,
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
            overwrite=args.overwrite,
        )
    except (ManifestError, ReleaseComposeError, BundleError) as exc:
        return _fail(str(exc))
    print(f"candidate_id: {verified.candidate_id}")
    print(f"manifest_sha256: {verified.manifest_sha256}")
    print(f"bundle: {verified.directory}")
    return 0


def run_validate_manifest(args: argparse.Namespace) -> int:
    try:
        manifest = load_manifest_file(Path(args.manifest))
        digest = compute_manifest_sha256(manifest)
    except ManifestError as exc:
        return _fail(str(exc))
    print(f"candidate_id: {manifest['candidate_id']}")
    print(f"manifest_sha256: {digest}")
    print("manifest: valid")
    return 0


def run_validate_acceptance(args: argparse.Namespace) -> int:
    try:
        manifest = load_manifest_file(Path(args.manifest))
        record = load_acceptance_file(Path(args.acceptance))
        accepted = validate_acceptance(record, manifest=manifest)
    except (ManifestError, AcceptanceError) as exc:
        return _fail(str(exc))
    print(f"candidate_id: {accepted.candidate_id}")
    print(f"manifest_sha256: {accepted.manifest_sha256}")
    print(f"accepted_by: {accepted.accepted_by}")
    print("acceptance: valid and bound")
    return 0


def run_validate_compose(args: argparse.Namespace) -> int:
    try:
        manifest = load_manifest_file(Path(args.manifest))
        verify_release_compose_file(
            Path(args.compose),
            manifest=manifest,
            bundle_root=Path(args.bundle_root) if args.bundle_root else None,
        )
    except (ManifestError, ReleaseComposeError) as exc:
        return _fail(str(exc))
    print("release-compose: valid")
    return 0


def run_verify_bundle(args: argparse.Namespace) -> int:
    try:
        verified = verify_bundle(Path(args.bundle))
    except BundleError as exc:
        return _fail(str(exc))
    print(f"candidate_id: {verified.candidate_id}")
    print(f"manifest_sha256: {verified.manifest_sha256}")
    print("bundle: valid")
    return 0


def run_check_carrier(args: argparse.Namespace) -> int:
    try:
        target = check_carrier_update(
            Path(args.carrier_root),
            candidate_id=args.candidate_id,
            bundle_dir=Path(args.bundle_dir),
        )
    except (CarrierError, BundleError, ManifestError) as exc:
        return _fail(str(exc))
    print(f"carrier-target: candidates/{validate_candidate_id(args.candidate_id)}")
    print(f"path: {target}")
    print("carrier-update: append-only check passed (no remote writes performed)")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    handlers = {
        "generate": run_generate,
        "validate-manifest": run_validate_manifest,
        "validate-acceptance": run_validate_acceptance,
        "validate-compose": run_validate_compose,
        "verify-bundle": run_verify_bundle,
        "check-carrier": run_check_carrier,
    }
    try:
        return handlers[args.command](args)
    except EXPECTED_ERRORS as exc:
        return _fail(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
