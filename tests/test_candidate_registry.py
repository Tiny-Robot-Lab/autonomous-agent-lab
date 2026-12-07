"""ADR-0016 Increment 2 registry, OCI index, and evidence contract tests.

Deterministic and offline: indexes are synthesized in-process or loaded from a
captured raw-bytes fixture. No registry, network, Docker, or native ARM64.
"""

from __future__ import annotations

import hashlib
import io
import json
import tarfile
from pathlib import Path

import pytest

from scripts.candidate_registry import (
    PACKAGE_REPOSITORIES,
    IndexRecord,
    RegistryError,
    assemble_publication,
    parse_application_index,
    read_oci_archive,
    scan_image_config,
    scan_text_for_secrets,
    select_redis_children,
    validate_convenience_tag,
    validate_package_repository,
    validate_pinned_reference,
    validate_publication,
    validate_smoke_evidence,
)
from scripts.candidate_registry import (
    main as registry_main,
)
from tests.candidate_publication_support import (
    CANDIDATE_ID,
    COMPONENTS,
    OCI_MANIFEST,
    SOURCE_COMMIT,
    child,
    children_for,
    digest,
    good_manifests,
    good_publication,
    good_record,
    index_bytes,
    load_redis_fixture,
    parse,
    smoke_for,
)

# --- package identity ---------------------------------------------------------


def test_package_repositories_are_the_four_approved_names() -> None:
    assert PACKAGE_REPOSITORIES == {
        "orchestrator": "ghcr.io/tiny-robot-lab/tiny-agent-lab-orchestrator",
        "worker": "ghcr.io/tiny-robot-lab/tiny-agent-lab-worker",
        "research_agent": "ghcr.io/tiny-robot-lab/tiny-agent-lab-research-agent",
        "analysis_agent": "ghcr.io/tiny-robot-lab/tiny-agent-lab-analysis-agent",
    }
    for repository in PACKAGE_REPOSITORIES.values():
        for environment in ("dev", "prod", "home-core"):
            assert environment not in repository.rsplit("/", 1)[1]


@pytest.mark.parametrize(
    "repository",
    [
        "ghcr.io/tiny-robot-lab/tiny-agent-lab-orchestrator-dev",
        "ghcr.io/tinyrobotlab/tiny-agent-lab-orchestrator",
        "ghcr.io/tiny-robot-lab/orchestrator",
        "ghcr.io/tiny-robot-lab/tiny-agent-lab-worker",
    ],
)
def test_package_name_drift_is_refused(repository: str) -> None:
    with pytest.raises(RegistryError, match="package-name drift"):
        validate_package_repository("orchestrator", repository)


def test_unknown_component_is_refused() -> None:
    with pytest.raises(RegistryError, match="unknown application component"):
        validate_package_repository("research-agent-2", PACKAGE_REPOSITORIES["research_agent"])


# --- tags and references --------------------------------------------------------


@pytest.mark.parametrize("tag", ["latest", "dev", "prod", "LATEST", "production", "home-core"])
def test_deployment_authority_tags_are_refused(tag: str) -> None:
    with pytest.raises(RegistryError, match="prohibited deployment-authority tag"):
        validate_convenience_tag(tag, candidate_id=CANDIDATE_ID)


@pytest.mark.parametrize("tag", ["v1.0.0", "20261206", "86d7f16d35c9", f"{CANDIDATE_ID}-s390x"])
def test_untraceable_convenience_tags_are_refused(tag: str) -> None:
    with pytest.raises(RegistryError, match="not traceable"):
        validate_convenience_tag(tag, candidate_id=CANDIDATE_ID)


@pytest.mark.parametrize("tag", [CANDIDATE_ID, f"{CANDIDATE_ID}-amd64", f"{CANDIDATE_ID}-arm64"])
def test_candidate_traceable_tags_are_allowed(tag: str) -> None:
    assert validate_convenience_tag(tag, candidate_id=CANDIDATE_ID) == tag


@pytest.mark.parametrize(
    "reference",
    [
        "ghcr.io/tiny-robot-lab/tiny-agent-lab-worker:latest",
        f"ghcr.io/tiny-robot-lab/tiny-agent-lab-worker:{CANDIDATE_ID}",
        "ghcr.io/tiny-robot-lab/tiny-agent-lab-worker@sha256:abc",
        "ghcr.io/tiny-robot-lab/tiny-agent-lab-orchestrator@" + digest("x"),
    ],
)
def test_mutable_or_mismatched_references_never_confer_authority(reference: str) -> None:
    with pytest.raises(RegistryError):
        validate_pinned_reference(reference, repository=PACKAGE_REPOSITORIES["worker"])


def test_pinned_reference_is_accepted() -> None:
    reference = PACKAGE_REPOSITORIES["worker"] + "@" + digest("w")
    assert validate_pinned_reference(reference, repository=PACKAGE_REPOSITORIES["worker"])


# --- application OCI index ----------------------------------------------------------


@pytest.mark.parametrize("arm_variant", ["v8", None])
def test_application_index_maps_exactly_two_native_children(arm_variant) -> None:
    record = parse("worker", good_manifests("worker", arm_variant=arm_variant))
    assert record.linux_amd64_digest == children_for("worker")["amd64"]
    assert record.linux_arm64_digest == children_for("worker")["arm64"]


def test_missing_platform_is_refused() -> None:
    kids = children_for("worker")
    with pytest.raises(RegistryError, match="missing platforms"):
        parse("worker", [child("amd64", kids["amd64"])])


def test_duplicate_platform_entry_is_refused() -> None:
    kids = children_for("worker")
    manifests = [child("amd64", kids["amd64"]), child("amd64", kids["amd64"])]
    manifests.append(child("arm64", kids["arm64"]))
    with pytest.raises(RegistryError, match="duplicate linux/amd64"):
        parse("worker", manifests)


@pytest.mark.parametrize(
    "extra",
    [
        child("s390x", digest("s390x")),
        child("arm", digest("armv7"), variant="v7"),
        {"mediaType": OCI_MANIFEST, "digest": digest("att"), "platform": {
            "architecture": "unknown", "os": "unknown"}},
        {"mediaType": OCI_MANIFEST, "digest": digest("no-platform")},
    ],
)
def test_unexpected_accepted_platform_is_refused(extra: dict) -> None:
    with pytest.raises(RegistryError, match="unexpected platform"):
        parse("worker", [*good_manifests("worker"), extra])


def test_unexpected_arm64_variant_is_refused() -> None:
    with pytest.raises(RegistryError, match="unexpected linux/arm64 variant"):
        parse("worker", good_manifests("worker", arm_variant="v9"))


def test_index_child_mapping_mismatch_is_refused() -> None:
    kids = children_for("worker")
    swapped = [child("amd64", kids["arm64"]), child("arm64", kids["amd64"])]
    with pytest.raises(RegistryError, match="differs from the natively built digest"):
        parse("worker", swapped)


def test_registry_reported_digest_must_match_served_bytes() -> None:
    with pytest.raises(RegistryError, match="do not hash to the registry-reported digest"):
        parse("worker", good_manifests("worker"), reported=digest("not-the-index"))


@pytest.mark.parametrize("bad", ["sha256:ABC", "sha256:" + "g" * 64, "md5:" + "a" * 64, ""])
def test_malformed_digest_is_refused(bad: str) -> None:
    kids = children_for("worker")
    with pytest.raises(RegistryError, match="sha256 digest"):
        parse("worker", [child("amd64", bad), child("arm64", kids["arm64"])])
    with pytest.raises(RegistryError, match="sha256 digest"):
        parse("worker", good_manifests("worker"), expected={"amd64": bad, "arm64": kids["arm64"]})


def test_inconsistent_repository_is_refused() -> None:
    with pytest.raises(RegistryError, match="package-name drift"):
        parse("worker", good_manifests("worker"), repo=PACKAGE_REPOSITORIES["orchestrator"])


def test_single_platform_manifest_is_not_an_index() -> None:
    raw = json.dumps({"schemaVersion": 2, "mediaType": OCI_MANIFEST, "layers": []}).encode()
    with pytest.raises(RegistryError, match="not a multi-platform image index"):
        parse_application_index(
            raw,
            component="worker",
            repository=PACKAGE_REPOSITORIES["worker"],
            reported_digest="sha256:" + hashlib.sha256(raw).hexdigest(),
            expected_children=children_for("worker"),
        )


# --- publication record and accepted N4 ---------------------------------------------------


def test_publication_assembles_four_components() -> None:
    publication = good_publication()
    assert set(publication["images"]) == set(COMPONENTS)
    assert validate_publication(publication) == publication


def test_missing_component_is_refused() -> None:
    with pytest.raises(RegistryError, match="missing components"):
        assemble_publication(
            candidate_id=CANDIDATE_ID,
            source_commit=SOURCE_COMMIT,
            records=[good_record(name) for name in COMPONENTS[:3]],
        )


def test_duplicate_application_index_digest_is_refused_under_n4() -> None:
    records = [good_record(name) for name in COMPONENTS]
    duplicate = IndexRecord(
        component="analysis_agent",
        repository=PACKAGE_REPOSITORIES["analysis_agent"],
        index_digest=records[0].index_digest,
        linux_amd64_digest=records[3].linux_amd64_digest,
        linux_arm64_digest=records[3].linux_arm64_digest,
    )
    with pytest.raises(RegistryError, match="pairwise distinct"):
        assemble_publication(
            candidate_id=CANDIDATE_ID,
            source_commit=SOURCE_COMMIT,
            records=[*records[:3], duplicate],
        )


@pytest.mark.parametrize("commit", ["86d7f16", "", None, "X" * 40])
def test_publication_requires_full_source_commit(commit) -> None:
    with pytest.raises(RegistryError, match="40-character"):
        assemble_publication(
            candidate_id=CANDIDATE_ID,
            source_commit=commit,
            records=[good_record(name) for name in COMPONENTS],
        )


def test_tampered_publication_record_is_refused() -> None:
    publication = good_publication()
    publication["images"]["worker"]["repository"] = "ghcr.io/someone/worker"
    with pytest.raises(RegistryError, match="package-name drift"):
        validate_publication(publication)
    publication = good_publication()
    publication["images"]["worker"]["tag"] = "latest"
    with pytest.raises(RegistryError, match="unexpected fields"):
        validate_publication(publication)


# --- Redis ---------------------------------------------------------------------------



def test_real_redis_index_selects_governed_children() -> None:
    raw, reported = load_redis_fixture()
    assert reported == (
        "sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe"
    )
    assert select_redis_children(raw, reported_digest=reported) == {
        "index_digest": reported,
        "linux_amd64_digest": (
            "sha256:e4ee3e03ce8f75471f40937a7c6b2b0e500390b6812fcdf5cb32c01295ded446"
        ),
        "linux_arm64_digest": (
            "sha256:52d1ea8a654b10f06af3ecda4e9dbcd035c7868b5c49ee7975de917f81de13db"
        ),
    }


def test_redis_index_digest_must_match_served_bytes() -> None:
    raw, _ = load_redis_fixture()
    with pytest.raises(RegistryError, match="registry-reported digest"):
        select_redis_children(raw, reported_digest=digest("other"))


def test_redis_index_missing_arm64_is_refused() -> None:
    raw, reported = index_bytes([child("amd64", digest("r-amd64")), child("386", digest("r386"))])
    with pytest.raises(RegistryError, match="missing platforms"):
        select_redis_children(raw, reported_digest=reported)


def test_redis_index_duplicate_amd64_is_refused() -> None:
    raw, reported = index_bytes(
        [child("amd64", digest("a")), child("amd64", digest("b")), child("arm64", digest("c"))]
    )
    with pytest.raises(RegistryError, match="duplicate linux/amd64"):
        select_redis_children(raw, reported_digest=reported)


# --- native OCI archive -----------------------------------------------------------------------


def write_oci_archive(path: Path, *, arch: str, manifests: int = 1, tamper: bool = False) -> str:
    config = json.dumps({"architecture": arch, "os": "linux", "config": {}}).encode()
    config_digest = "sha256:" + hashlib.sha256(config).hexdigest()
    manifest = json.dumps(
        {
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST,
            "config": {"mediaType": "application/vnd.oci.image.config.v1+json",
                       "digest": config_digest, "size": len(config)},
            "layers": [],
        }
    ).encode()
    manifest_digest = "sha256:" + hashlib.sha256(manifest).hexdigest()
    entry = {"mediaType": OCI_MANIFEST, "digest": manifest_digest, "size": len(manifest)}
    index = json.dumps({"schemaVersion": 2, "manifests": [entry] * manifests}).encode()
    files = {
        "index.json": index,
        "blobs/sha256/" + config_digest[7:]: config,
        "blobs/sha256/" + manifest_digest[7:]: manifest + (b" " if tamper else b""),
    }
    with tarfile.open(path, "w") as archive:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return manifest_digest


def test_oci_archive_digest_is_read_and_platform_verified(tmp_path: Path) -> None:
    archive = tmp_path / "image.oci.tar"
    expected = write_oci_archive(archive, arch="arm64")
    assert read_oci_archive(archive, expected_arch="arm64") == expected


def test_oci_archive_with_wrong_architecture_is_refused(tmp_path: Path) -> None:
    archive = tmp_path / "image.oci.tar"
    write_oci_archive(archive, arch="amd64")
    with pytest.raises(RegistryError, match="expected linux/arm64"):
        read_oci_archive(archive, expected_arch="arm64")


def test_oci_archive_with_attestation_entries_is_refused(tmp_path: Path) -> None:
    archive = tmp_path / "image.oci.tar"
    write_oci_archive(archive, arch="amd64", manifests=2)
    with pytest.raises(RegistryError, match="exactly one image manifest"):
        read_oci_archive(archive, expected_arch="amd64")


def test_oci_archive_blob_tampering_is_refused(tmp_path: Path) -> None:
    archive = tmp_path / "image.oci.tar"
    write_oci_archive(archive, arch="amd64", tamper=True)
    with pytest.raises(RegistryError, match="does not match its digest"):
        read_oci_archive(archive, expected_arch="amd64")


# --- native AMD64 smoke evidence --------------------------------------------------------------


def test_complete_native_amd64_smoke_evidence_is_accepted() -> None:
    publication = good_publication()
    evidence = [smoke_for(publication, name) for name in COMPONENTS]
    assert len(validate_smoke_evidence(evidence, publication=publication)) == 4


def test_missing_native_amd64_smoke_evidence_is_refused() -> None:
    publication = good_publication()
    evidence = [smoke_for(publication, name) for name in COMPONENTS[:3]]
    with pytest.raises(RegistryError, match="smoke evidence is missing"):
        validate_smoke_evidence(evidence, publication=publication)


@pytest.mark.parametrize(
    ("override", "message"),
    [
        ({"result": "failed"}, "did not pass"),
        ({"runner_arch": "arm64"}, "native AMD64 runner"),
        ({"platform": "linux/arm64"}, "not linux/amd64"),
        ({"user": "0:0"}, "10001:10001"),
        ({"image": "ghcr.io/tiny-robot-lab/tiny-agent-lab-worker:" + CANDIDATE_ID},
         "published AMD64 child digest"),
    ],
)
def test_invalid_smoke_evidence_is_refused(override: dict, message: str) -> None:
    publication = good_publication()
    evidence = [smoke_for(publication, name) for name in COMPONENTS]
    evidence[1] = smoke_for(publication, "worker", **override)
    with pytest.raises(RegistryError, match=message):
        validate_smoke_evidence(evidence, publication=publication)


def test_smoke_evidence_for_arm64_child_is_refused() -> None:
    publication = good_publication()
    evidence = [smoke_for(publication, name) for name in COMPONENTS]
    image = publication["images"]["worker"]
    evidence[1]["image"] = f"{image['repository']}@{image['linux_arm64_digest']}"
    with pytest.raises(RegistryError, match="published AMD64 child digest"):
        validate_smoke_evidence(evidence, publication=publication)


# --- secret scan ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "name"),
    [
        ("token ghp_" + "A" * 36, "github-token"),
        ("Authorization: Bearer abc.def", "authorization-header"),
        ("-----BEGIN OPENSSH PRIVATE KEY-----", "private-key"),
        ("REDIS_PASSWORD=hunter2hunter2", "assigned-secret"),
        ("redis://user:s3cretpass@redis:6379/0", "credential-url"),
    ],
)
def test_secret_indicators_are_detected_by_name_only(text: str, name: str) -> None:
    assert name in scan_text_for_secrets(text)


@pytest.mark.parametrize(
    "text",
    [
        "REDIS_PASSWORD_FILE: /run/redis-auth/password",
        "TAVILY_API_KEY: ${TAVILY_API_KEY:-}",
        "RUNTIME_CREDENTIAL_PEPPER:",
        "redis://redis:6379/0",
        "user orchestrator on #@@ORCHESTRATOR_SHA256@@ resetkeys",
        "password=\nresponse_file=\nwindow=",
        'uses_token = "secrets.GITHUB_TOKEN" in text',
    ],
)
def test_secret_references_are_not_false_positives(text: str) -> None:
    assert scan_text_for_secrets(text) == []


def test_image_config_with_secret_env_value_is_flagged() -> None:
    inspect = [{"Config": {"Env": ["PATH=/usr/bin", "API_TOKEN=abc"], "Labels": {}}}]
    assert scan_image_config(inspect) == ["secret-like-env:API_TOKEN"]


def test_clean_image_config_passes() -> None:
    inspect = [{"Config": {"Env": ["PYTHONPATH=/app/src"], "Labels": {
        "org.opencontainers.image.source": "https://github.com/Tiny-Robot-Lab/autonomous-agent-lab"}}}]
    assert scan_image_config(inspect) == []


def test_scan_secrets_cli_reports_pattern_name_not_value(tmp_path: Path, capsys) -> None:
    secret_value = "ghp_" + "Z" * 36
    (tmp_path / "leak.txt").write_text(f"token {secret_value}\n")
    assert registry_main(["scan-secrets", str(tmp_path)]) == 1
    captured = capsys.readouterr()
    assert "github-token" in captured.err
    assert secret_value not in captured.err + captured.out


# --- registry-reported digest gate (M1) -------------------------------------------


@pytest.mark.parametrize(
    "value",
    [
        "",
        "sha256:",
        "sha256:" + "A" * 64,
        "sha256:" + "a" * 63,
        "sha256:" + "a" * 65,
        "sha512:" + "a" * 64,
        "sha256:" + "a" * 64 + "\n",
        "sha256:" + "a" * 64 + " ",
        "sha256:" + "a" * 64 + ";id",
        "../other@sha256:" + "a" * 64,
        "null",
    ],
)
def test_malformed_registry_reported_digest_is_rejected(value: str, capsys) -> None:
    assert registry_main(["check-digest", value]) == 1
    assert capsys.readouterr().out == ""


def test_valid_registry_reported_digest_is_echoed_unchanged(capsys) -> None:
    value = "sha256:" + "a" * 64
    assert registry_main(["check-digest", value]) == 0
    assert capsys.readouterr().out == value + "\n"
