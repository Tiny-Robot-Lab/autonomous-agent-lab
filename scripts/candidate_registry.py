#!/usr/bin/env python3
"""Registry-backed OCI index, platform-child, and smoke-evidence contracts.

ADR-0016 Increment 2: Native Multi-Platform GHCR Publication.

This module interprets registry and build evidence. It never talks to a
registry itself: the candidate-publication workflow fetches raw manifests with
standard tooling (``docker buildx imagetools inspect --raw``) and passes the
bytes here, so every rule below is deterministic and testable offline.

Rules enforced here:

- the four application package repositories are fixed (no name drift);
- an application OCI index contains exactly one ``linux/amd64`` and exactly one
  ``linux/arm64`` child and nothing else (no attestation entries, no other
  platforms, no duplicates);
- the registry-reported digest of an index equals the SHA-256 of the raw bytes
  the registry served, and each child equals the digest the build produced;
- the four application index digests are pairwise distinct (accepted N4);
- tags are human navigation only: deployment-authoritative tags such as
  ``latest``, ``dev`` or ``prod`` are refused, and a convenience tag must be
  traceable to the candidate;
- Redis keeps its multi-platform upstream index, from which exactly one
  ``linux/amd64`` and one ``linux/arm64`` child are selected;
- AMD64 smoke evidence must cover the exact published AMD64 child digest of
  every application image.
"""

from __future__ import annotations

import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import argparse
import hashlib
import json
import re
import tarfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from scripts.candidate_manifest import (
    APP_IMAGE_NAMES,
    ManifestError,
    validate_candidate_id,
    validate_commit_sha,
    validate_digest,
)

GHCR_NAMESPACE = "ghcr.io/tiny-robot-lab"
PACKAGE_REPOSITORIES = {
    "orchestrator": f"{GHCR_NAMESPACE}/tiny-agent-lab-orchestrator",
    "worker": f"{GHCR_NAMESPACE}/tiny-agent-lab-worker",
    "research_agent": f"{GHCR_NAMESPACE}/tiny-agent-lab-research-agent",
    "analysis_agent": f"{GHCR_NAMESPACE}/tiny-agent-lab-analysis-agent",
}
REDIS_REPOSITORY = "docker.io/library/redis"

ARCHITECTURES = ("amd64", "arm64")
PLATFORM_FIELDS = {"amd64": "linux_amd64_digest", "arm64": "linux_arm64_digest"}
_ACCEPTED_VARIANTS = {"amd64": (None,), "arm64": (None, "v8")}

INDEX_MEDIA_TYPES = frozenset(
    {
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
    }
)
CHILD_MEDIA_TYPES = frozenset(
    {
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    }
)

# Tags that would read as deployment or environment authority. ADR-0016 section 4.
PROHIBITED_TAGS = frozenset(
    {
        "latest",
        "dev",
        "development",
        "prod",
        "production",
        "stable",
        "staging",
        "main",
        "home-core",
        "home-core-dev",
    }
)

SMOKE_SCHEMA_VERSION = 1
SMOKE_USER = "10001:10001"
PUBLICATION_SCHEMA_VERSION = 1

# Bounded secret indicators. Matches are reported by pattern name only, never
# by value, so a scan failure cannot itself disclose the secret.
SECRET_PATTERNS = {
    "github-token": re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,})"),
    "authorization-header": re.compile(r"(?i)\bauthorization\s*:\s*(?:bearer|basic|token)\s+\S"),
    "private-key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "aws-access-key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "credential-url": re.compile(r"\b[a-z][a-z0-9+.-]*://[^/\s:@]+:[^/\s@]+@"),
    # Upper-case env-style keys with a same-line literal value; references
    # (``$VAR``, ``/run/...`` paths, ``<placeholder>``, ``{...}``) are ignored.
    "assigned-secret": re.compile(
        r"\b[A-Z0-9_]*(?:PASSWORD|SECRET|TOKEN|API_KEY|PEPPER)[ \t]*[=:][ \t]*"
        r"(?![\"']?(?:\$|/|<|\{))[\"']?[^\s\"']{8,}"
    ),
}
_SECRET_ENV_NAME_RE = re.compile(r"(?i)(PASSWORD|SECRET|TOKEN|API_KEY|PEPPER|CREDENTIAL)")


class RegistryError(ValueError):
    """Registry or build evidence failed the Increment 2 publication contract."""


@dataclass(frozen=True)
class IndexRecord:
    component: str
    repository: str
    index_digest: str
    linux_amd64_digest: str
    linux_arm64_digest: str

    def as_dict(self) -> dict[str, str]:
        return {
            "repository": self.repository,
            "index_digest": self.index_digest,
            "linux_amd64_digest": self.linux_amd64_digest,
            "linux_arm64_digest": self.linux_arm64_digest,
        }


def _digest(value: object, *, field: str) -> str:
    try:
        return validate_digest(value, field=field)
    except ManifestError as exc:
        raise RegistryError(str(exc)) from exc


def sha256_digest(raw: bytes) -> str:
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def validate_component(component: object) -> str:
    if component not in APP_IMAGE_NAMES:
        raise RegistryError(f"unknown application component: {component!r}")
    return str(component)


def validate_package_repository(component: str, repository: object) -> str:
    """Refuse package-name drift: each component has exactly one repository."""
    expected = PACKAGE_REPOSITORIES[validate_component(component)]
    if repository != expected:
        raise RegistryError(
            f"{component} must publish to {expected}, not {repository!r} (package-name drift)"
        )
    return expected


def validate_convenience_tag(tag: object, *, candidate_id: str) -> str:
    """Allow only candidate-traceable convenience tags; never authority tags."""
    if not isinstance(tag, str) or not tag:
        raise RegistryError("convenience tag must be a non-empty string")
    if tag.lower() in PROHIBITED_TAGS:
        raise RegistryError(f"tag {tag!r} is a prohibited deployment-authority tag")
    allowed = {candidate_id, *(f"{candidate_id}-{arch}" for arch in ARCHITECTURES)}
    if tag not in allowed:
        raise RegistryError(
            f"convenience tag {tag!r} is not traceable to candidate {candidate_id}"
        )
    return tag


def validate_pinned_reference(reference: object, *, repository: str) -> str:
    """Accept only ``repository@sha256:<hex>``; tags never confer authority."""
    if not isinstance(reference, str) or reference.count("@") != 1:
        raise RegistryError(
            f"reference must pin {repository} by digest, not by mutable tag: {reference!r}"
        )
    name, _, digest = reference.partition("@")
    if name != repository:
        raise RegistryError(f"reference repository {name!r} differs from {repository!r}")
    _digest(digest, field="pinned reference digest")
    return reference


def _load_json_object(raw: bytes, *, kind: str) -> dict[str, Any]:
    try:
        document = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RegistryError(f"{kind} is not valid JSON") from exc
    if not isinstance(document, dict):
        raise RegistryError(f"{kind} must be a JSON object")
    return document


def _platform_of(entry: Mapping[str, Any]) -> tuple[str | None, str | None, str | None]:
    platform = entry.get("platform")
    if not isinstance(platform, Mapping):
        return None, None, None
    return platform.get("os"), platform.get("architecture"), platform.get("variant")


def _index_manifests(raw: bytes, *, reported_digest: str, kind: str) -> list[Mapping[str, Any]]:
    reported = _digest(reported_digest, field=f"{kind} reported digest")
    if sha256_digest(raw) != reported:
        raise RegistryError(
            f"{kind} raw bytes do not hash to the registry-reported digest"
        )
    document = _load_json_object(raw, kind=kind)
    if document.get("schemaVersion") != 2:
        raise RegistryError(f"{kind} must have schemaVersion 2")
    if document.get("mediaType") not in INDEX_MEDIA_TYPES:
        raise RegistryError(f"{kind} is not a multi-platform image index")
    manifests = document.get("manifests")
    if not isinstance(manifests, list) or not manifests:
        raise RegistryError(f"{kind} has no child manifests")
    for entry in manifests:
        if not isinstance(entry, Mapping):
            raise RegistryError(f"{kind} child entries must be objects")
        _digest(entry.get("digest"), field=f"{kind} child digest")
    return manifests


def parse_application_index(
    raw: bytes,
    *,
    component: str,
    repository: str,
    reported_digest: str,
    expected_children: Mapping[str, str],
) -> IndexRecord:
    """Validate a published application index against its pushed children."""
    validate_package_repository(component, repository)
    kind = f"{component} index"
    manifests = _index_manifests(raw, reported_digest=reported_digest, kind=kind)
    found: dict[str, str] = {}
    for entry in manifests:
        os_name, arch, variant = _platform_of(entry)
        if os_name != "linux" or arch not in ARCHITECTURES:
            raise RegistryError(
                f"{kind} contains an unexpected platform entry: {os_name}/{arch}"
            )
        if variant not in _ACCEPTED_VARIANTS[arch]:
            raise RegistryError(f"{kind} contains an unexpected linux/{arch} variant")
        if entry.get("mediaType") not in CHILD_MEDIA_TYPES:
            raise RegistryError(f"{kind} linux/{arch} child is not an image manifest")
        if arch in found:
            raise RegistryError(f"{kind} contains duplicate linux/{arch} entries")
        found[arch] = entry["digest"]
    missing = [arch for arch in ARCHITECTURES if arch not in found]
    if missing:
        raise RegistryError(f"{kind} is missing platforms: {['linux/' + a for a in missing]}")
    if set(expected_children) != set(ARCHITECTURES):
        raise RegistryError(f"{kind} expected children must name exactly amd64 and arm64")
    for arch in ARCHITECTURES:
        expected = _digest(expected_children[arch], field=f"{component} {arch} build digest")
        if found[arch] != expected:
            raise RegistryError(
                f"{kind} linux/{arch} child differs from the natively built digest"
            )
    if found["amd64"] == found["arm64"]:
        raise RegistryError(f"{kind} maps both platforms to the same child")
    return IndexRecord(
        component=component,
        repository=repository,
        index_digest=reported_digest,
        linux_amd64_digest=found["amd64"],
        linux_arm64_digest=found["arm64"],
    )


def select_redis_children(raw: bytes, *, reported_digest: str) -> dict[str, str]:
    """Select the linux/amd64 and linux/arm64 children of the upstream Redis index.

    Upstream Redis publishes many platforms plus attestation entries; only the
    two governed platforms are selected, and each must appear exactly once.
    """
    manifests = _index_manifests(raw, reported_digest=reported_digest, kind="redis index")
    found: dict[str, str] = {}
    for entry in manifests:
        os_name, arch, variant = _platform_of(entry)
        if os_name != "linux" or arch not in ARCHITECTURES:
            continue
        if variant not in _ACCEPTED_VARIANTS[arch]:
            continue
        if arch in found:
            raise RegistryError(f"redis index contains duplicate linux/{arch} entries")
        if entry.get("mediaType") not in CHILD_MEDIA_TYPES:
            raise RegistryError(f"redis linux/{arch} child is not an image manifest")
        found[arch] = entry["digest"]
    missing = [arch for arch in ARCHITECTURES if arch not in found]
    if missing:
        raise RegistryError(f"redis index is missing platforms: {['linux/' + a for a in missing]}")
    return {"index_digest": reported_digest, **{PLATFORM_FIELDS[a]: found[a] for a in found}}


def read_oci_archive(path: Path, *, expected_arch: str) -> str:
    """Return the single image-manifest digest stored in a native OCI archive.

    Verifies blob integrity for the manifest and config, and that the image
    config declares ``linux/<expected_arch>``: the build is native evidence,
    not an assumption.
    """
    if expected_arch not in ARCHITECTURES:
        raise RegistryError(f"unsupported architecture: {expected_arch!r}")
    try:
        with tarfile.open(path, mode="r:*") as archive:

            def blob(name: str) -> bytes:
                try:
                    member = archive.getmember(name)
                except KeyError as exc:
                    raise RegistryError(f"OCI archive is missing {name}") from exc
                if not member.isfile():
                    raise RegistryError(f"OCI archive entry is not a regular file: {name}")
                handle = archive.extractfile(member)
                if handle is None:
                    raise RegistryError(f"OCI archive entry is unreadable: {name}")
                return handle.read()

            def content(digest: str) -> bytes:
                data = blob("blobs/sha256/" + digest.removeprefix("sha256:"))
                if sha256_digest(data) != digest:
                    raise RegistryError("OCI archive blob does not match its digest")
                return data

            index = _load_json_object(blob("index.json"), kind="OCI archive index.json")
            manifests = index.get("manifests")
            if not isinstance(manifests, list) or len(manifests) != 1:
                raise RegistryError(
                    "OCI archive must contain exactly one image manifest "
                    "(provenance and SBOM attestations disabled)"
                )
            entry = manifests[0]
            if not isinstance(entry, Mapping) or entry.get("mediaType") not in CHILD_MEDIA_TYPES:
                raise RegistryError("OCI archive entry is not a single-platform image manifest")
            digest = _digest(entry.get("digest"), field="OCI archive manifest digest")
            manifest = _load_json_object(content(digest), kind="OCI image manifest")
            config_ref = manifest.get("config")
            if not isinstance(config_ref, Mapping):
                raise RegistryError("OCI image manifest has no config")
            config_digest = _digest(config_ref.get("digest"), field="OCI config digest")
            config = _load_json_object(content(config_digest), kind="OCI image config")
    except (OSError, tarfile.TarError) as exc:
        raise RegistryError(f"cannot read OCI archive {path}: {exc}") from exc
    if config.get("os") != "linux" or config.get("architecture") != expected_arch:
        raise RegistryError(
            f"OCI image config declares {config.get('os')}/{config.get('architecture')}, "
            f"expected linux/{expected_arch}"
        )
    if config.get("variant") not in _ACCEPTED_VARIANTS[expected_arch]:
        raise RegistryError(f"OCI image config declares an unexpected {expected_arch} variant")
    return digest


def assemble_publication(
    *,
    candidate_id: str,
    source_commit: str,
    records: Sequence[IndexRecord],
) -> dict[str, Any]:
    """Combine the four index records into one publication record (N4 enforced)."""
    try:
        validate_candidate_id(candidate_id)
        validate_commit_sha(source_commit, field="source_commit")
    except ManifestError as exc:
        raise RegistryError(str(exc)) from exc
    by_component: dict[str, IndexRecord] = {}
    for record in records:
        validate_package_repository(record.component, record.repository)
        if record.component in by_component:
            raise RegistryError(f"duplicate index record for {record.component}")
        by_component[record.component] = record
    missing = sorted(set(APP_IMAGE_NAMES) - set(by_component))
    if missing:
        raise RegistryError(f"publication is missing components: {missing}")
    index_digests = [by_component[name].index_digest for name in APP_IMAGE_NAMES]
    if len(set(index_digests)) != len(index_digests):
        raise RegistryError(
            "application index digests must be pairwise distinct (accepted N4)"
        )
    children = [
        getattr(by_component[name], field)
        for name in APP_IMAGE_NAMES
        for field in PLATFORM_FIELDS.values()
    ]
    if len(set(children)) != len(children):
        raise RegistryError("application platform-child digests must not be shared")
    return {
        "schema_version": PUBLICATION_SCHEMA_VERSION,
        "candidate_id": candidate_id,
        "source_commit": source_commit,
        "images": {name: by_component[name].as_dict() for name in APP_IMAGE_NAMES},
    }


def validate_publication(publication: Any) -> dict[str, Any]:
    """Re-validate a persisted publication record before it feeds a bundle."""
    if not isinstance(publication, Mapping):
        raise RegistryError("publication record must be a JSON object")
    if publication.get("schema_version") != PUBLICATION_SCHEMA_VERSION:
        raise RegistryError("publication record has an unsupported schema_version")
    images = publication.get("images")
    if not isinstance(images, Mapping) or set(images) != set(APP_IMAGE_NAMES):
        raise RegistryError(f"publication images must be exactly {sorted(APP_IMAGE_NAMES)}")
    records = []
    for name in APP_IMAGE_NAMES:
        image = images[name]
        if not isinstance(image, Mapping) or set(image) != {
            "repository",
            "index_digest",
            *PLATFORM_FIELDS.values(),
        }:
            raise RegistryError(f"publication image {name} has unexpected fields")
        records.append(
            IndexRecord(
                component=name,
                repository=image["repository"],
                index_digest=_digest(image["index_digest"], field=f"{name} index"),
                linux_amd64_digest=_digest(image["linux_amd64_digest"], field=f"{name} amd64"),
                linux_arm64_digest=_digest(image["linux_arm64_digest"], field=f"{name} arm64"),
            )
        )
    return assemble_publication(
        candidate_id=publication.get("candidate_id"),
        source_commit=publication.get("source_commit"),
        records=records,
    )


def validate_smoke_evidence(
    evidence: Sequence[Any], *, publication: Mapping[str, Any]
) -> list[dict[str, str]]:
    """Require passed native AMD64 smoke evidence for every published AMD64 child."""
    validated = validate_publication(publication)
    by_component: dict[str, dict[str, str]] = {}
    for item in evidence:
        if not isinstance(item, Mapping):
            raise RegistryError("smoke evidence entries must be JSON objects")
        if item.get("schema_version") != SMOKE_SCHEMA_VERSION:
            raise RegistryError("smoke evidence has an unsupported schema_version")
        component = validate_component(item.get("component"))
        if component in by_component:
            raise RegistryError(f"duplicate smoke evidence for {component}")
        image = validated["images"][component]
        expected_reference = f"{image['repository']}@{image['linux_amd64_digest']}"
        if item.get("image") != expected_reference:
            raise RegistryError(
                f"{component} smoke evidence does not name the published AMD64 child digest"
            )
        if item.get("platform") != "linux/amd64":
            raise RegistryError(f"{component} smoke evidence is not linux/amd64")
        if item.get("runner_arch") != "amd64":
            raise RegistryError(f"{component} smoke evidence did not run on a native AMD64 runner")
        if item.get("user") != SMOKE_USER:
            raise RegistryError(f"{component} smoke evidence did not run as {SMOKE_USER}")
        if item.get("result") != "passed":
            raise RegistryError(f"{component} smoke evidence did not pass")
        by_component[component] = dict(item)
    missing = sorted(set(APP_IMAGE_NAMES) - set(by_component))
    if missing:
        raise RegistryError(f"native AMD64 smoke evidence is missing for: {missing}")
    return [by_component[name] for name in APP_IMAGE_NAMES]


def scan_text_for_secrets(text: str) -> list[str]:
    """Return the names of secret indicators found in ``text`` (never the values)."""
    return sorted(name for name, pattern in SECRET_PATTERNS.items() if pattern.search(text))


def scan_image_config(inspect: Any) -> list[str]:
    """Scan ``docker image inspect`` output: env values, labels, and history."""
    findings: set[str] = set()
    entries = inspect if isinstance(inspect, list) else [inspect]
    for entry in entries:
        if not isinstance(entry, Mapping):
            raise RegistryError("image inspect output must contain objects")
        config = entry.get("Config") or {}
        for variable in config.get("Env") or []:
            name, _, value = str(variable).partition("=")
            if _SECRET_ENV_NAME_RE.search(name) and value:
                findings.add(f"secret-like-env:{name}")
        findings.update(scan_text_for_secrets(json.dumps(entry, sort_keys=True)))
    return sorted(findings)


def _read(path: str) -> bytes:
    try:
        return Path(path).read_bytes()
    except OSError as exc:
        raise RegistryError(f"cannot read {path}: {exc}") from exc


def _read_json(path: str) -> Any:
    try:
        return json.loads(_read(path))
    except json.JSONDecodeError as exc:
        raise RegistryError(f"{path} is not valid JSON") from exc


def _write_json(path: str, document: Any) -> None:
    Path(path).write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="candidate-registry",
        description="ADR-0016 Increment 2 registry and evidence contracts (offline)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    archive = sub.add_parser("archive-digest", help="read a native OCI archive digest")
    archive.add_argument("archive")
    archive.add_argument("--arch", required=True, choices=ARCHITECTURES)

    check = sub.add_parser(
        "check-digest", help="validate a registry-reported digest before it is used"
    )
    check.add_argument("digest")

    repo = sub.add_parser("repository", help="print the governed repository of a component")
    repo.add_argument("component")

    tag = sub.add_parser("check-tag", help="refuse non-traceable or authority tags")
    tag.add_argument("tag")
    tag.add_argument("--candidate-id", required=True)

    index = sub.add_parser("record-index", help="validate a published application index")
    index.add_argument("--component", required=True)
    index.add_argument("--repository", required=True)
    index.add_argument("--raw", required=True)
    index.add_argument("--reported-digest", required=True)
    index.add_argument("--amd64", required=True)
    index.add_argument("--arm64", required=True)
    index.add_argument("--output", required=True)

    assemble = sub.add_parser("assemble", help="combine four index records (N4 enforced)")
    assemble.add_argument("--candidate-id", required=True)
    assemble.add_argument("--source-commit", required=True)
    assemble.add_argument("--output", required=True)
    assemble.add_argument("records", nargs="+")

    redis = sub.add_parser("redis-children", help="select Redis platform children")
    redis.add_argument("--raw", required=True)
    redis.add_argument("--reported-digest", required=True)
    redis.add_argument("--output", required=True)

    smoke = sub.add_parser("verify-smoke", help="require native AMD64 smoke evidence")
    smoke.add_argument("--publication", required=True)
    smoke.add_argument("evidence", nargs="*")

    scan = sub.add_parser("scan-secrets", help="bounded secret scan of files")
    scan.add_argument("paths", nargs="+")

    image = sub.add_parser("scan-image", help="bounded secret scan of docker image inspect")
    image.add_argument("inspect")
    return parser


def _scan_paths(paths: Sequence[str]) -> list[str]:
    findings = []
    for raw in paths:
        root = Path(raw)
        files = sorted(p for p in root.rglob("*") if p.is_file()) if root.is_dir() else [root]
        for path in files:
            try:
                text = path.read_bytes().decode("utf-8", errors="replace")
            except OSError as exc:
                raise RegistryError(f"cannot read {path}: {exc}") from exc
            findings.extend(f"{path}: {name}" for name in scan_text_for_secrets(text))
    return findings


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "archive-digest":
            print(read_oci_archive(Path(args.archive), expected_arch=args.arch))
        elif args.command == "check-digest":
            print(_digest(args.digest, field="registry-reported digest"))
        elif args.command == "repository":
            print(PACKAGE_REPOSITORIES[validate_component(args.component)])
        elif args.command == "check-tag":
            validate_convenience_tag(args.tag, candidate_id=args.candidate_id)
            print(f"tag: {args.tag} (convenience only, never authority)")
        elif args.command == "record-index":
            record = parse_application_index(
                _read(args.raw),
                component=args.component,
                repository=args.repository,
                reported_digest=args.reported_digest,
                expected_children={"amd64": args.amd64, "arm64": args.arm64},
            )
            _write_json(args.output, {"component": record.component, **record.as_dict()})
            print(f"{record.component}: index {record.index_digest} verified")
        elif args.command == "assemble":
            records = []
            for path in args.records:
                document = _read_json(path)
                if not isinstance(document, Mapping):
                    raise RegistryError(f"{path} must contain a JSON object")
                records.append(
                    IndexRecord(
                        component=validate_component(document.get("component")),
                        repository=document.get("repository"),
                        index_digest=_digest(document.get("index_digest"), field="index"),
                        linux_amd64_digest=_digest(
                            document.get("linux_amd64_digest"), field="amd64"
                        ),
                        linux_arm64_digest=_digest(
                            document.get("linux_arm64_digest"), field="arm64"
                        ),
                    )
                )
            publication = assemble_publication(
                candidate_id=args.candidate_id,
                source_commit=args.source_commit,
                records=records,
            )
            _write_json(args.output, publication)
            print("publication: four indexes verified, index digests pairwise distinct")
        elif args.command == "redis-children":
            _write_json(
                args.output,
                select_redis_children(_read(args.raw), reported_digest=args.reported_digest),
            )
            print("redis: linux/amd64 and linux/arm64 children selected")
        elif args.command == "verify-smoke":
            evidence = [_read_json(path) for path in args.evidence]
            validate_smoke_evidence(evidence, publication=_read_json(args.publication))
            print("smoke: native AMD64 evidence covers every published AMD64 child")
        elif args.command == "scan-secrets":
            findings = _scan_paths(args.paths)
            if findings:
                raise RegistryError("secret indicators found: " + "; ".join(findings))
            print("secret-scan: no indicators found")
        elif args.command == "scan-image":
            findings = scan_image_config(_read_json(args.inspect))
            if findings:
                raise RegistryError("image secret indicators found: " + ", ".join(findings))
            print("image-scan: no indicators found")
    except (RegistryError, ManifestError) as exc:
        print(f"candidate-registry: error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
