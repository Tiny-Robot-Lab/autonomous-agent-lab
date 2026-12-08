"""Shared deterministic helpers for ADR-0016 Increment 2 tests.

Synthesizes registry-shaped evidence (OCI indexes, publication records, smoke
evidence) and the strict selection inputs. Offline only: no registry, Docker,
network, or live publication.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from scripts.candidate_publication import select_candidate
from scripts.candidate_registry import (
    PACKAGE_REPOSITORIES,
    IndexRecord,
    assemble_publication,
    parse_application_index,
    select_redis_children,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "candidate_publication"
OCI_INDEX = "application/vnd.oci.image.index.v1+json"
OCI_MANIFEST = "application/vnd.oci.image.manifest.v1+json"
CANDIDATE_ID = "20261206-86d7f16d35c9-r123456789"
SOURCE_COMMIT = "86d7f16d35c98acc735ce22424f54b2cfc6c7b69"
COMPONENTS = ("orchestrator", "worker", "research_agent", "analysis_agent")


def digest(seed: str) -> str:
    return "sha256:" + hashlib.sha256(seed.encode()).hexdigest()


def child(arch: str, value: str, *, variant: str | None = None, media=OCI_MANIFEST) -> dict:
    platform = {"architecture": arch, "os": "linux"}
    if variant is not None:
        platform["variant"] = variant
    return {"mediaType": media, "digest": value, "size": 1234, "platform": platform}


def index_bytes(manifests: list[dict], *, media=OCI_INDEX) -> tuple[bytes, str]:
    raw = json.dumps({"schemaVersion": 2, "mediaType": media, "manifests": manifests}).encode()
    return raw, "sha256:" + hashlib.sha256(raw).hexdigest()


def children_for(component: str) -> dict[str, str]:
    return {"amd64": digest(f"{component}-amd64"), "arm64": digest(f"{component}-arm64")}


def parse(component: str, manifests: list[dict], *, expected=None, reported=None, repo=None):
    raw, actual = index_bytes(manifests)
    return parse_application_index(
        raw,
        component=component,
        repository=repo or PACKAGE_REPOSITORIES[component],
        reported_digest=reported or actual,
        expected_children=expected or children_for(component),
    )


def good_manifests(component: str, *, arm_variant: str | None = "v8") -> list[dict]:
    kids = children_for(component)
    return [child("amd64", kids["amd64"]), child("arm64", kids["arm64"], variant=arm_variant)]


def good_record(component: str) -> IndexRecord:
    return parse(component, good_manifests(component))


def good_publication() -> dict:
    return assemble_publication(
        candidate_id=CANDIDATE_ID,
        source_commit=SOURCE_COMMIT,
        records=[good_record(name) for name in COMPONENTS],
    )


def smoke_for(publication: dict, component: str, **overrides) -> dict:
    image = publication["images"][component]
    entry = {
        "schema_version": 1,
        "component": component,
        "image": f"{image['repository']}@{image['linux_amd64_digest']}",
        "platform": "linux/amd64",
        "runner_arch": "amd64",
        "user": "10001:10001",
        "result": "passed",
    }
    entry.update(overrides)
    return entry


def load_redis_fixture() -> tuple[bytes, str]:
    document = json.loads((FIXTURES / "redis-7.4.12-alpine-index.fixture.json").read_text())
    return document["raw"].encode("ascii"), document["reported_digest"]


REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_COMPOSE = REPO_ROOT / "compose.yaml"
SUPPORT_DIR = REPO_ROOT / "infrastructure" / "redis"
RUN_ID = "123456789"
SELECT_ARGS = {
    "source_commit": SOURCE_COMMIT,
    "github_sha": SOURCE_COMMIT,
    "workflow_sha": SOURCE_COMMIT,
    "ref": "refs/heads/main",
    "run_id": RUN_ID,
    "date": "20261206",
}


def selection() -> dict[str, str]:
    return select_candidate(**SELECT_ARGS)


def redis_children() -> dict[str, str]:
    raw, reported = load_redis_fixture()
    return select_redis_children(raw, reported_digest=reported)


def downgrade_bundle_to_historical_mounts(bundle: Path) -> None:
    """Rewrite a bundle to the pre-correction unprefixed mount form in place.

    Produces an internally consistent historical bundle: the release
    Compose uses ``runtime-support/...`` sources, and the manifest digest
    and SHA256SUMS are recomputed to match. Current admission must reject
    the result; historical preservation must accept it byte-identically.
    """
    from scripts.candidate_manifest import GOVERNED_BUNDLE_FILES, format_sha256sums

    compose_path = bundle / "compose.release.yaml"
    text = compose_path.read_text(encoding="utf-8")
    old_text = text.replace("./runtime-support/", "runtime-support/")
    if old_text == text:
        raise AssertionError("bundle has no bundle-relative mounts to downgrade")
    compose_path.write_text(old_text, encoding="utf-8")
    manifest_path = bundle / "candidate-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["release_compose_sha256"] = hashlib.sha256(old_text.encode("utf-8")).hexdigest()
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    entries = {
        relative: hashlib.sha256((bundle / relative).read_bytes()).hexdigest()
        for relative in GOVERNED_BUNDLE_FILES
        if relative != "SHA256SUMS"
    }
    (bundle / "SHA256SUMS").write_text(format_sha256sums(entries), encoding="utf-8")
