"""ADR-0016 Increment 1 contract and validation tests.

Covers the Candidate Manifest, acceptance record, standalone release Compose,
Candidate Bundle layout and SHA256SUMS, rollback metadata, carrier contract,
and the local CLI. All tests are deterministic and offline: no GHCR, no
network, no branch-graph mutation, no deployment, no secrets.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts.candidate_bundle import main as cli_main
from scripts.candidate_manifest import (
    APP_IMAGE_NAMES,
    AcceptanceError,
    CarrierError,
    ManifestError,
    Sha256SumsError,
    candidate_directory_name,
    canonical_manifest_bytes,
    compute_manifest_sha256,
    format_sha256sums,
    load_manifest_file,
    parse_sha256sums,
    validate_acceptance,
    validate_candidate_directory_update,
    validate_manifest,
    verify_manifest_digest,
)
from scripts.candidate_release import (
    BundleError,
    ReleaseComposeError,
    build_bundle,
    check_carrier_update,
    dump_release_compose,
    generate_release_compose,
    validate_release_compose_document,
    verify_bundle,
    verify_bundle_for_current_admission,
    verify_existing_carrier_entry,
    verify_release_compose_file,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_COMPOSE = REPO_ROOT / "compose.yaml"
SUPPORT_DIR = REPO_ROOT / "infrastructure" / "redis"
SUPPORT_FILENAMES = (
    "redis-acl-entrypoint.sh",
    "redis-healthcheck.sh",
    "redis-mountinfo.sh",
    "users.acl.template",
)

ORCHESTRATOR_INDEX = "sha256:" + "1" * 64
WORKER_INDEX = "sha256:" + "2" * 64
RESEARCH_INDEX = "sha256:" + "3" * 64
ANALYSIS_INDEX = "sha256:" + "4" * 64
CHILD_AMD64 = "sha256:" + "a" * 64
CHILD_ARM64 = "sha256:" + "b" * 64
REDIS_INDEX = "sha256:" + "c" * 64
REDIS_AMD64 = "sha256:" + "d" * 64
REDIS_ARM64 = "sha256:" + "e" * 64
SOURCE_COMMIT = "8" * 40
WORKFLOW_COMMIT = "9" * 40
FILE_HASH = "f" * 64


def make_manifest(**overrides):
    manifest = {
        "schema_version": 1,
        "candidate_id": "20261207-823663b-smoke",
        "source": {
            "commit": SOURCE_COMMIT,
            "workflow_run": "123456789",
            "workflow_commit": WORKFLOW_COMMIT,
        },
        "images": {
            "orchestrator": {
                "repository": "example.com/tal/orchestrator",
                "tag": "candidate-20261207",
                "index_digest": ORCHESTRATOR_INDEX,
                "linux_amd64_digest": CHILD_AMD64,
                "linux_arm64_digest": CHILD_ARM64,
            },
            "worker": {
                "repository": "example.com/tal/worker",
                "index_digest": WORKER_INDEX,
                "linux_amd64_digest": CHILD_AMD64,
                "linux_arm64_digest": CHILD_ARM64,
            },
            "research_agent": {
                "repository": "example.com/tal/research-agent",
                "index_digest": RESEARCH_INDEX,
                "linux_amd64_digest": CHILD_AMD64,
                "linux_arm64_digest": CHILD_ARM64,
            },
            "analysis_agent": {
                "repository": "example.com/tal/analysis-agent",
                "index_digest": ANALYSIS_INDEX,
                "linux_amd64_digest": CHILD_AMD64,
                "linux_arm64_digest": CHILD_ARM64,
            },
        },
        "redis": {
            "repository": "redis",
            "tag": "7.4.12-alpine",
            "version": "7.4.12",
            "index_digest": REDIS_INDEX,
            "linux_amd64_digest": REDIS_AMD64,
            "linux_arm64_digest": REDIS_ARM64,
        },
        "release_compose_sha256": FILE_HASH,
        "files": {
            f"runtime-support/{name}": FILE_HASH for name in SUPPORT_FILENAMES
        },
        "rollback": {
            "redis_state_rollback_safe": False,
            "redis_version": "7.4.12",
            "redis_index_digest": REDIS_INDEX,
            "redis_linux_amd64_digest": REDIS_AMD64,
            "redis_linux_arm64_digest": REDIS_ARM64,
            "redis_acl_template_sha256": FILE_HASH,
            "secret_contract_version": 1,
            "reason": "first governed candidate; no prior accepted candidate exists",
        },
    }
    for key, value in overrides.items():
        manifest[key] = value
    return manifest


def make_safe_rollback_manifest():
    manifest = make_manifest()
    manifest["rollback"] = {
        "redis_state_rollback_safe": True,
        "redis_version": "7.4.12",
        "redis_index_digest": REDIS_INDEX,
        "redis_linux_amd64_digest": REDIS_AMD64,
        "redis_linux_arm64_digest": REDIS_ARM64,
        "redis_acl_template_sha256": FILE_HASH,
        "secret_contract_version": 1,
        "restore_rehearsal": True,
    }
    return manifest


def make_acceptance(manifest, **overrides):
    record = {
        "schema_version": 1,
        "candidate_id": manifest["candidate_id"],
        "manifest_sha256": compute_manifest_sha256(manifest),
        "carrier_commit": "0" * 40,
        "source_commit": manifest["source"]["commit"],
        "validation_evidence": ["pre-production smoke: PASS (home-core-dev)"],
        "accepted_by": "Tom Halsan",
        "accepted_at": "2026-12-07",
        "status": "accepted",
    }
    record.update(overrides)
    return record


def app_images_for(manifest):
    return {
        name: f"{manifest['images'][name]['repository']}@"
        f"{manifest['images'][name]['index_digest']}"
        for name in APP_IMAGE_NAMES
    }


@pytest.fixture()
def support_dir(tmp_path):
    target = tmp_path / "support"
    target.mkdir()
    for name in SUPPORT_FILENAMES:
        (target / name).write_bytes(f"# fixture {name}\n".encode())
    return target


@pytest.fixture()
def source_compose():
    return yaml.safe_load(SOURCE_COMPOSE.read_text(encoding="utf-8"))


@pytest.fixture()
def manifest():
    return make_manifest()


@pytest.fixture()
def manifest_with_compose(source_compose, support_dir):
    manifest = make_manifest()
    images = app_images_for(manifest)
    redis_image = f"{manifest['redis']['repository']}@{manifest['redis']['index_digest']}"
    document = generate_release_compose(
        source_compose, app_images=images, redis_image=redis_image
    )
    compose_text = dump_release_compose(document)
    manifest["release_compose_sha256"] = hashlib.sha256(
        compose_text.encode("utf-8")
    ).hexdigest()
    files = {}
    for name in SUPPORT_FILENAMES:
        digest = hashlib.sha256((support_dir / name).read_bytes()).hexdigest()
        files[f"runtime-support/{name}"] = digest
    manifest["files"] = files
    manifest["rollback"]["redis_acl_template_sha256"] = files[
        "runtime-support/users.acl.template"
    ]
    return manifest, compose_text


class TestCandidateManifest:
    def test_valid_complete_manifest(self):
        validated = validate_manifest(make_manifest())
        assert validated["candidate_id"] == "20261207-823663b-smoke"
        digest = compute_manifest_sha256(make_manifest())
        assert len(digest) == 64

    def test_deterministic_canonicalization(self):
        first = make_manifest()
        reordered = json.loads(json.dumps(first))
        reordered["images"] = dict(reversed(list(reordered["images"].items())))
        assert compute_manifest_sha256(first) == compute_manifest_sha256(reordered)
        expected = json.dumps(first, sort_keys=True, separators=(",", ":")).encode("ascii")
        assert canonical_manifest_bytes(validate_manifest(first)) == expected

    def test_manifest_sha256_mismatch_fails_closed(self):
        manifest = make_manifest()
        with pytest.raises(ManifestError):
            verify_manifest_digest(manifest, expected_sha256="0" * 64)
        digest = compute_manifest_sha256(manifest)
        assert verify_manifest_digest(manifest, expected_sha256=digest) == digest

    def test_embedded_manifest_sha256_rejected(self):
        manifest = make_manifest()
        manifest["manifest_sha256"] = "0" * 64
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_unsupported_schema_version(self):
        with pytest.raises(ManifestError):
            validate_manifest(make_manifest(schema_version=2))

    def test_unexpected_extra_field_rejected(self):
        manifest = make_manifest()
        manifest["extra"] = "nope"
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_missing_application(self):
        manifest = make_manifest()
        del manifest["images"]["worker"]
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_missing_redis(self):
        manifest = make_manifest()
        del manifest["redis"]
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    @pytest.mark.parametrize(
        "digest",
        [
            "sha256:" + "A" * 64,
            "SHA256:" + "a" * 64,
            "a" * 64,
            "sha256:" + "a" * 63,
            "sha256:" + "a" * 65,
            "sha256:" + "g" * 64,
            "latest",
            "",
            None,
        ],
    )
    def test_malformed_index_digest_rejected(self, digest):
        manifest = make_manifest()
        manifest["images"]["orchestrator"]["index_digest"] = digest
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    @pytest.mark.parametrize("digest", ["sha256:" + "a" * 63, "not-a-digest", None, 42])
    def test_malformed_child_digest_rejected(self, digest):
        manifest = make_manifest()
        manifest["images"]["worker"]["linux_arm64_digest"] = digest
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_missing_required_platform(self):
        manifest = make_manifest()
        del manifest["images"]["research_agent"]["linux_arm64_digest"]
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_duplicate_index_digests_rejected(self):
        manifest = make_manifest()
        manifest["images"]["worker"]["index_digest"] = ORCHESTRATOR_INDEX
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    @pytest.mark.parametrize(
        "candidate_id",
        ["../evil", "..", ".", "/absolute", "has/slash", "has space", "trail.", "", "a$b",
         "semi;colon", "star*wars", "back\\slash", "dot..dot", "-leading-dash", ".leading"],
    )
    def test_candidate_id_traversal_and_shape_rejected(self, candidate_id):
        with pytest.raises(ManifestError):
            validate_manifest(make_manifest(candidate_id=candidate_id))

    @pytest.mark.parametrize("commit", ["abc123", "8" * 39, "8" * 41, "G" * 40, "", None])
    def test_source_commit_format_failure(self, commit):
        manifest = make_manifest()
        manifest["source"]["commit"] = commit
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_tag_supplied_where_digest_required_is_manifest_error(self):
        manifest = make_manifest()
        manifest["images"]["orchestrator"]["index_digest"] = "example.com/tal/o:latest"
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_repository_with_tag_rejected(self):
        manifest = make_manifest()
        manifest["images"]["orchestrator"]["repository"] = "example.com/tal/orchestrator:v1"
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_load_manifest_file_round_trip(self, tmp_path):
        manifest = make_manifest()
        path = tmp_path / "candidate-manifest.json"
        path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        assert load_manifest_file(path)["candidate_id"] == manifest["candidate_id"]


class TestAcceptanceRecord:
    def test_valid_exact_binding(self):
        manifest = make_manifest()
        record = validate_acceptance(make_acceptance(manifest), manifest=manifest)
        assert record.candidate_id == manifest["candidate_id"]
        assert record.accepted_by == "Tom Halsan"

    def test_wrong_candidate_id(self):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(
                make_acceptance(manifest, candidate_id="20990101-deadbeef-other"),
                manifest=manifest,
            )

    def test_wrong_manifest_sha256(self):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(
                make_acceptance(manifest, manifest_sha256="0" * 64), manifest=manifest
            )

    def test_wrong_source_commit(self):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(
                make_acceptance(manifest, source_commit="1" * 40), manifest=manifest
            )

    def test_missing_carrier_commit(self):
        manifest = make_manifest()
        record = make_acceptance(manifest)
        del record["carrier_commit"]
        with pytest.raises(AcceptanceError):
            validate_acceptance(record, manifest=manifest)

    def test_malformed_carrier_commit(self):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(
                make_acceptance(manifest, carrier_commit="short"), manifest=manifest
            )

    def test_missing_evidence(self):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(
                make_acceptance(manifest, validation_evidence=[]), manifest=manifest
            )

    def test_missing_authority(self):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(
                make_acceptance(manifest, accepted_by="   "), manifest=manifest
            )

    @pytest.mark.parametrize("status", ["pending", "approved", "ACCEPTED", "", None])
    def test_non_accepted_state_rejected(self, status):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(make_acceptance(manifest, status=status), manifest=manifest)

    def test_unsupported_schema_version(self):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(make_acceptance(manifest, schema_version=7), manifest=manifest)

    @pytest.mark.parametrize("date", ["2026-13-01", "2026-12-32", "12/07/2026", "not-a-date", ""])
    def test_malformed_acceptance_date_rejected(self, date):
        manifest = make_manifest()
        with pytest.raises(AcceptanceError):
            validate_acceptance(make_acceptance(manifest, accepted_at=date), manifest=manifest)

    def test_extra_field_rejected(self):
        manifest = make_manifest()
        record = make_acceptance(manifest)
        record["approved_by_committee"] = True
        with pytest.raises(AcceptanceError):
            validate_acceptance(record, manifest=manifest)


class TestSha256Sums:
    def test_format_is_sorted_deterministic(self):
        entries = {"b.txt": "b" * 64, "a.txt": "a" * 64}
        first = format_sha256sums(entries)
        assert first == f"{'a' * 64}  a.txt\n{'b' * 64}  b.txt\n"
        assert format_sha256sums(dict(reversed(list(entries.items())))) == first

    def test_round_trip(self):
        entries = {"runtime-support/users.acl.template": "f" * 64}
        assert parse_sha256sums(format_sha256sums(entries)) == entries

    def test_duplicate_path_rejected(self):
        text = f"{'a' * 64}  a.txt\n{'b' * 64}  a.txt\n"
        with pytest.raises(Sha256SumsError):
            parse_sha256sums(text)

    @pytest.mark.parametrize(
        "text",
        [
            f"{'a' * 63}  a.txt\n",
            "not-a-line\n",
            f"{'A' * 64}  a.txt\n",
            f"{'a' * 64} a.txt\n",
            f"{'a' * 64}  /absolute.txt\n",
            f"{'a' * 64}  ../escape.txt\n",
            "line-without-newline",
            f"{'a' * 64}  a.txt\r\n",
        ],
    )
    def test_malformed_documents_rejected(self, text):
        with pytest.raises(Sha256SumsError):
            parse_sha256sums(text)

    def test_blank_line_rejected(self):
        with pytest.raises(Sha256SumsError):
            parse_sha256sums(f"{'a' * 64}  a.txt\n\n")


def generated_document(source_compose, manifest):
    images = app_images_for(manifest)
    redis_image = f"{manifest['redis']['repository']}@{manifest['redis']['index_digest']}"
    return generate_release_compose(source_compose, app_images=images, redis_image=redis_image)


class TestReleaseCompose:
    def test_valid_generated_document(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        validate_manifest(manifest)
        validate_release_compose_document(document, manifest=manifest)
        assert set(document["services"]) == {
            "redis",
            "orchestrator",
            "worker",
            "research-agent",
            "research-agent-2",
            "analysis-agent",
        }
        assert document["services"]["research-agent"]["image"] == (
            document["services"]["research-agent-2"]["image"]
        )

    def test_deterministic_repeated_generation(self, source_compose, support_dir):
        manifest = make_manifest()
        first = dump_release_compose(generated_document(source_compose, manifest))
        second = dump_release_compose(generated_document(source_compose, manifest))
        assert first == second
        assert first.startswith("# Standalone Tiny Agent Lab release Compose")
        assert first.endswith("\n") and not first.endswith("\n\n")

    def test_generation_omits_cloudflared_and_build_keys(self, source_compose):
        manifest = make_manifest()
        text = dump_release_compose(generated_document(source_compose, manifest))
        body = "\n".join(line for line in text.splitlines() if not line.startswith("#"))
        document = yaml.safe_load(body)
        assert "cloudflared" not in document["services"]
        for service, definition in document["services"].items():
            assert "build" not in definition, service

    def test_generation_uses_real_source_topology(self, source_compose):
        manifest = make_manifest()
        document = generated_document(source_compose, manifest)
        assert document["services"]["redis"]["healthcheck"]["test"][0] == "CMD"
        assert document["networks"]["agent_net"]["driver"] == "bridge"
        assert "redis_data" in document["volumes"]
        assert document["services"]["orchestrator"]["environment"]["REDIS_URL"] == (
            "redis://redis:6379/0"
        )

    def test_build_key_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["worker"]["build"] = {"context": "."}
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_nested_build_key_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["worker"]["environment"]["BUILD"] = {"build": True}
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_cloudflared_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["cloudflared"] = {"image": "cloudflare/cloudflared:latest"}
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_mutable_image_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["orchestrator"]["image"] = "example.com/tal/orchestrator:latest"
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_missing_digest_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["redis"]["image"] = "redis:7.4.12-alpine"
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_image_manifest_mismatch_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        other = "example.com/tal/worker@sha256:" + "0" * 64
        document["services"]["worker"]["image"] = other
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_missing_service_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        del document["services"]["analysis-agent"]
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_inconsistent_research_image_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["research-agent-2"]["image"] = (
            "example.com/tal/research-agent@sha256:" + "0" * 64
        )
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_ambient_checkout_bind_mount_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["redis"]["volumes"].append(
            "./infrastructure/redis/users.acl.template:/usr/local/bin/users.acl.template:ro"
        )
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_absolute_path_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["redis"]["volumes"].append("/etc/passwd:/etc/passwd:ro")
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_parent_traversal_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["redis"]["volumes"].append(
            "runtime-support/../evil.sh:/usr/local/bin/evil.sh:ro"
        )
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_malformed_secrets_mapping_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["orchestrator"]["secrets"] = [{"source": "redis_generation"}]
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_missing_secrets_rejected(self, source_compose, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        del document["services"]["orchestrator"]["secrets"]
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_compose_hash_mismatch_rejected(self, tmp_path, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        compose_path = tmp_path / "compose.release.yaml"
        compose_path.write_text(compose_text + "# drift\n", encoding="utf-8")
        with pytest.raises(ReleaseComposeError):
            verify_release_compose_file(compose_path, manifest=manifest, bundle_root=tmp_path)

    def test_missing_bundle_support_file_rejected(self, tmp_path, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        compose_path = tmp_path / "compose.release.yaml"
        compose_path.write_text(compose_text, encoding="utf-8")
        with pytest.raises(ReleaseComposeError):
            verify_release_compose_file(compose_path, manifest=manifest, bundle_root=tmp_path)

    def test_generated_compose_passes_real_compose_config(
        self, tmp_path, source_compose
    ):
        """Run the generated document through the real Docker Compose parser.

        Guards the Increment 3 correction: the corrected
        ``./runtime-support/...`` bind sources must pass
        ``docker compose config --quiet`` from an isolated bundle root, while
        the old unprefixed form must fail it as an undefined volume. Only
        parsing is exercised: no containers, image pulls, builds, networks,
        or volumes are created. The top-level secrets carry the required
        host-secret-root variable, so a synthetic absolute root is supplied;
        secret mappings remain host-owned references and ``config`` does not
        require their files.
        """
        docker_bin = shutil.which("docker")
        if docker_bin is None:
            pytest.skip("Docker CLI not available for Compose parser regression")
        probe = subprocess.run(
            [docker_bin, "compose", "version"],
            capture_output=True,
            text=True,
            check=False,
        )
        if probe.returncode != 0:
            pytest.skip(
                "Docker Compose not functional in this environment: "
                f"{probe.stderr.strip()}"
            )
        manifest = make_manifest()
        compose_text = dump_release_compose(generated_document(source_compose, manifest))
        assert "./runtime-support/redis-acl-entrypoint.sh" in compose_text
        assert "./runtime-support/redis-healthcheck.sh" in compose_text
        assert "./runtime-support/redis-mountinfo.sh" in compose_text
        assert "./runtime-support/users.acl.template" in compose_text

        def write_parser_bundle(root: Path, text: str) -> Path:
            root.mkdir(parents=True, exist_ok=True)
            compose_path = root / "compose.release.yaml"
            compose_path.write_text(text, encoding="utf-8")
            support_dir = root / "runtime-support"
            support_dir.mkdir(exist_ok=True)
            for name in SUPPORT_FILENAMES:
                (support_dir / name).write_bytes(
                    f"# test-only parser fixture: {name}\n".encode()
                )
            return compose_path

        def run_config(bundle_root: Path, compose_path: Path) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [
                    docker_bin,
                    "compose",
                    "--project-directory",
                    str(bundle_root),
                    "--file",
                    str(compose_path),
                    "config",
                    "--quiet",
                ],
                capture_output=True,
                text=True,
                check=False,
                env={
                    **os.environ,
                    "TINY_AGENT_LAB_REDIS_SECRET_ROOT": str(
                        bundle_root / "synth-secret-root"
                    ),
                },
            )

        bundle_root = tmp_path / "bundle"
        completed = run_config(
            bundle_root, write_parser_bundle(bundle_root, compose_text)
        )
        assert completed.returncode == 0, (
            "docker compose config rejected the generated release Compose: "
            f"{completed.stderr}"
        )
        legacy_root = tmp_path / "legacy-bundle"
        legacy_text = compose_text.replace("./runtime-support/", "runtime-support/")
        legacy = run_config(
            legacy_root, write_parser_bundle(legacy_root, legacy_text)
        )
        assert legacy.returncode != 0, (
            "expected the real Compose parser to reject the old unprefixed "
            "support-mount form"
        )
        assert "undefined volume" in legacy.stderr


class TestReleaseServiceKeyGovernance:
    APP_SERVICES = (
        "orchestrator",
        "worker",
        "research-agent",
        "research-agent-2",
        "analysis-agent",
    )
    FORBIDDEN_APP_KEYS = (
        "volumes",
        "env_file",
        "configs",
        "privileged",
        "devices",
        "pid",
        "ipc",
        "network_mode",
        "cap_add",
        "security_opt",
    )

    @pytest.mark.parametrize("service", APP_SERVICES)
    @pytest.mark.parametrize("key", FORBIDDEN_APP_KEYS)
    def test_app_services_reject_forbidden_keys(
        self, source_compose, manifest_with_compose, service, key
    ):
        manifest, _ = manifest_with_compose
        document = generated_document(source_compose, manifest)
        document["services"][service][key] = "S3CR3T-SENTINEL"
        with pytest.raises(ReleaseComposeError) as excinfo:
            validate_release_compose_document(document, manifest=manifest)
        message = str(excinfo.value)
        assert service in message
        assert key in message
        assert "S3CR3T-SENTINEL" not in message

    @pytest.mark.parametrize("key", ["privileged", "network_mode", "env_file", "configs"])
    def test_redis_rejects_noncontract_keys(
        self, source_compose, manifest_with_compose, key
    ):
        manifest, _ = manifest_with_compose
        document = generated_document(source_compose, manifest)
        document["services"]["redis"][key] = "S3CR3T-SENTINEL"
        with pytest.raises(ReleaseComposeError) as excinfo:
            validate_release_compose_document(document, manifest=manifest)
        assert "redis" in str(excinfo.value)
        assert "S3CR3T-SENTINEL" not in str(excinfo.value)

    def test_generator_rejects_unsupported_app_source_key(self, source_compose, manifest):
        source_compose["services"]["worker"]["privileged"] = True
        with pytest.raises(ReleaseComposeError) as excinfo:
            generated_document(source_compose, manifest)
        message = str(excinfo.value)
        assert "worker" in message and "privileged" in message

    def test_generator_rejects_unsupported_redis_source_key(self, source_compose, manifest):
        source_compose["services"]["redis"]["network_mode"] = "host"
        with pytest.raises(ReleaseComposeError) as excinfo:
            generated_document(source_compose, manifest)
        message = str(excinfo.value)
        assert "redis" in message and "network_mode" in message

    def test_generated_document_mounts_are_governed_binds_only(
        self, source_compose, manifest_with_compose
    ):
        manifest, _ = manifest_with_compose
        document = generated_document(source_compose, manifest)
        redis_volumes = document["services"]["redis"]["volumes"]
        assert redis_volumes == [
            "redis_data:/data",
            "./runtime-support/redis-acl-entrypoint.sh:/usr/local/bin/redis-acl-entrypoint.sh:ro",
            "./runtime-support/redis-healthcheck.sh:/usr/local/bin/redis-healthcheck.sh:ro",
            "./runtime-support/redis-mountinfo.sh:/usr/local/bin/redis-mountinfo.sh:ro",
            "./runtime-support/users.acl.template:/usr/local/bin/users.acl.template:ro",
        ]
        for service, definition in document["services"].items():
            for entry in definition.get("volumes", []):
                source = entry.partition(":")[0] if isinstance(entry, str) else ""
                assert not source.startswith(("/", "../")), service
                assert not source.startswith("runtime-support/"), service

    def test_unprefixed_support_mount_rejected(
        self, source_compose, manifest_with_compose
    ):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(
            compose_text.replace("./runtime-support/", "runtime-support/")
        )
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_leading_parent_traversal_rejected(
        self, source_compose, manifest_with_compose
    ):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["redis"]["volumes"].append(
            "../evil.sh:/usr/local/bin/evil.sh:ro"
        )
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_unrelated_bind_source_rejected(
        self, source_compose, manifest_with_compose
    ):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["redis"]["volumes"].append(
            "./scripts/candidate_release.py:/tmp/probe.py:ro"
        )
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    @pytest.mark.parametrize(
        "mount",
        [
            "./runtime-support/redis-acl-entrypoint.sh:/usr/local/bin/redis-acl-entrypoint.sh:rw",
            "./runtime-support/redis-healthcheck.sh:/usr/local/bin/redis-healthcheck.sh",
        ],
    )
    def test_writable_support_mount_rejected(
        self, source_compose, manifest_with_compose, mount
    ):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        volumes = document["services"]["redis"]["volumes"]
        basename = mount.partition(":")[0].rsplit("/", 1)[-1]
        volumes[:] = [
            entry
            for entry in volumes
            if not entry.startswith(f"./runtime-support/{basename}:")
        ]
        volumes.append(mount)
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)


class TestSchemaV1FileClosure:
    def test_manifest_missing_support_file_fails(self):
        manifest = make_manifest()
        del manifest["files"]["runtime-support/redis-healthcheck.sh"]
        with pytest.raises(ManifestError) as excinfo:
            validate_manifest(manifest)
        assert "closed" in str(excinfo.value)

    def test_manifest_fifth_support_file_fails(self):
        manifest = make_manifest()
        manifest["files"]["runtime-support/extra.sh"] = FILE_HASH
        with pytest.raises(ManifestError) as excinfo:
            validate_manifest(manifest)
        assert "closed" in str(excinfo.value)

    def test_bundle_fifth_support_file_rejected(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        (built.directory / "runtime-support" / "extra.sh").write_bytes(b"# extra\n")
        with pytest.raises(BundleError):
            verify_bundle(built.directory)

    def test_compose_fifth_bundle_file_rejected(self, source_compose, manifest_with_compose):
        manifest, _ = manifest_with_compose
        document = generated_document(source_compose, manifest)
        document["services"]["redis"]["volumes"].append(
            "./runtime-support/extra.sh:/usr/local/bin/extra.sh:ro"
        )
        with pytest.raises(ReleaseComposeError) as excinfo:
            validate_release_compose_document(document, manifest=manifest)
        assert "closed" in str(excinfo.value)

    def test_source_fifth_bind_mount_fails_generation(self, source_compose, manifest):
        source_compose["services"]["redis"]["volumes"].append(
            "./infrastructure/redis/extra.sh:/usr/local/bin/extra.sh:ro"
        )
        with pytest.raises(ReleaseComposeError) as excinfo:
            generated_document(source_compose, manifest)
        assert "closed" in str(excinfo.value)

    def test_unapproved_file_never_copied(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        (support_dir / "extra.sh").write_bytes(b"# unapproved\n")
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        assert not (built.directory / "runtime-support" / "extra.sh").exists()
        verify_bundle(built.directory)


class TestCandidateBundle:
    def test_valid_deterministic_bundle(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        first = build_bundle(
            output_dir=tmp_path / "first",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        second = build_bundle(
            output_dir=tmp_path / "second",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        assert first.manifest_sha256 == second.manifest_sha256
        for relative in (
            "candidate-manifest.json",
            "compose.release.yaml",
            "SHA256SUMS",
            "runtime-support/redis-acl-entrypoint.sh",
            "runtime-support/redis-healthcheck.sh",
            "runtime-support/redis-mountinfo.sh",
            "runtime-support/users.acl.template",
        ):
            assert (tmp_path / "first" / relative).read_bytes() == (
                tmp_path / "second" / relative
            ).read_bytes()

    def test_sha256sums_covers_governed_files(self, tmp_path, manifest_with_compose, support_dir):
        manifest, _ = manifest_with_compose
        bundle = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=manifest_with_compose[1],
            support_dir=support_dir,
        )
        entries = parse_sha256sums((bundle.directory / "SHA256SUMS").read_text())
        assert set(entries) == {
            "candidate-manifest.json",
            "compose.release.yaml",
            "runtime-support/redis-acl-entrypoint.sh",
            "runtime-support/redis-healthcheck.sh",
            "runtime-support/redis-mountinfo.sh",
            "runtime-support/users.acl.template",
        }

    def test_verify_bundle_round_trip(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        verified = verify_bundle(tmp_path / "bundle")
        assert verified.candidate_id == built.candidate_id
        assert verified.manifest_sha256 == compute_manifest_sha256(manifest)

    def test_modified_compose_detected(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        path = built.directory / "compose.release.yaml"
        path.write_text(path.read_text() + "# tampered\n", encoding="utf-8")
        with pytest.raises((BundleError, ReleaseComposeError)):
            verify_bundle(built.directory)

    def test_modified_support_file_detected(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        target = built.directory / "runtime-support" / "users.acl.template"
        target.write_bytes(target.read_bytes() + b"# tampered\n")
        with pytest.raises((BundleError, ReleaseComposeError)):
            verify_bundle(built.directory)

    def test_modified_manifest_detected(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        path = built.directory / "candidate-manifest.json"
        raw = json.loads(path.read_text())
        raw["source"]["workflow_run"] = "tampered"
        path.write_text(json.dumps(raw, indent=2, sort_keys=True) + "\n")
        with pytest.raises((BundleError, ReleaseComposeError, ManifestError)):
            verify_bundle(built.directory)

    def test_missing_governed_file_rejected(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        (built.directory / "runtime-support" / "redis-healthcheck.sh").unlink()
        with pytest.raises(BundleError):
            verify_bundle(built.directory)

    def test_unexpected_file_rejected(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        (built.directory / "extra.txt").write_text("unexpected\n")
        with pytest.raises(BundleError):
            verify_bundle(built.directory)

    def test_symlink_attack_rejected(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        target = built.directory / "runtime-support" / "redis-mountinfo.sh"
        content = target.read_bytes()
        target.unlink()
        target.symlink_to(tmp_path / "outside.txt")
        (tmp_path / "outside.txt").write_bytes(content)
        with pytest.raises(BundleError):
            verify_bundle(built.directory)

    def test_secret_file_exclusion(self, tmp_path, manifest_with_compose, support_dir):
        (support_dir / "redis_password").write_bytes(b"s" * 48)
        (support_dir / "generation.json").write_bytes(b"{}")
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        names = {child.name for child in built.directory.rglob("*") if child.is_file()}
        assert "redis_password" not in names
        assert "generation.json" not in names
        verify_bundle(built.directory)

    def test_symlinked_support_file_refused(self, tmp_path, manifest_with_compose, support_dir):
        real = tmp_path / "real-acl.sh"
        real.write_bytes(b"# real\n")
        victim = support_dir / "redis-acl-entrypoint.sh"
        victim.unlink()
        victim.symlink_to(real)
        manifest, compose_text = manifest_with_compose
        with pytest.raises(BundleError):
            build_bundle(
                output_dir=tmp_path / "bundle",
                candidate_id=manifest["candidate_id"],
                manifest=manifest,
                release_compose_text=compose_text,
                support_dir=support_dir,
            )

    def test_rerun_against_existing_output_dir(self, tmp_path, manifest_with_compose, support_dir):
        manifest, compose_text = manifest_with_compose
        kwargs = {
            "candidate_id": manifest["candidate_id"],
            "manifest": manifest,
            "release_compose_text": compose_text,
            "support_dir": support_dir,
        }
        build_bundle(output_dir=tmp_path / "bundle", **kwargs)
        with pytest.raises(BundleError):
            build_bundle(output_dir=tmp_path / "bundle", **kwargs)
        rebuilt = build_bundle(output_dir=tmp_path / "bundle", overwrite=True, **kwargs)
        assert rebuilt.candidate_id == manifest["candidate_id"]


class TestRollbackMetadata:
    def test_valid_unsafe_declaration(self):
        assert validate_manifest(make_manifest())["rollback"]["redis_state_rollback_safe"] is False

    def test_valid_safe_with_rehearsal(self):
        assert validate_manifest(make_safe_rollback_manifest())["rollback"][
            "redis_state_rollback_safe"
        ] is True

    def test_valid_safe_with_statement(self):
        manifest = make_safe_rollback_manifest()
        del manifest["rollback"]["restore_rehearsal"]
        manifest["rollback"]["compatibility_statement"] = "reviewed: identical Redis and ACL"
        assert validate_manifest(manifest)["rollback"]["redis_state_rollback_safe"] is True

    def test_safe_with_mismatched_redis_version_rejected(self):
        manifest = make_safe_rollback_manifest()
        manifest["rollback"]["redis_version"] = "9.9.9"
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_safe_with_mismatched_index_digest_rejected(self):
        manifest = make_safe_rollback_manifest()
        manifest["rollback"]["redis_index_digest"] = "sha256:" + "0" * 64
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_safe_with_mismatched_acl_sha_rejected(self):
        manifest = make_safe_rollback_manifest()
        manifest["rollback"]["redis_acl_template_sha256"] = "0" * 64
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_safe_without_evidence_rejected(self):
        manifest = make_safe_rollback_manifest()
        del manifest["rollback"]["restore_rehearsal"]
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_unsafe_without_reason_rejected(self):
        manifest = make_manifest()
        del manifest["rollback"]["reason"]
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_unsafe_with_reason_and_procedure_accepted(self):
        manifest = make_manifest()
        manifest["rollback"]["procedure"] = "docs/runbooks/redis-restore.md#restore"
        assert validate_manifest(manifest)["rollback"]["procedure"].startswith("docs/")

    def test_absent_rollback_metadata_rejected(self):
        manifest = make_manifest()
        del manifest["rollback"]
        with pytest.raises(ManifestError):
            validate_manifest(manifest)

    def test_rollback_is_descriptive_only(self):
        manifest = make_safe_rollback_manifest()
        validated = validate_manifest(manifest)
        assert validated["rollback"]["redis_state_rollback_safe"] is True
        assert "execute" not in json.dumps(validated["rollback"])


class TestCarrierContract:
    def test_valid_candidate_path(self):
        assert candidate_directory_name("20261207-abc123") == "candidates/20261207-abc123"

    @pytest.mark.parametrize("candidate_id", ["../evil", "a/b", "", ".", "has space"])
    def test_invalid_candidate_path_rejected(self, candidate_id):
        with pytest.raises(ManifestError):
            candidate_directory_name(candidate_id)

    def test_rewrite_existing_content_rejected(self):
        existing = {"candidate-manifest.json": b"v1"}
        with pytest.raises(CarrierError):
            validate_candidate_directory_update(existing, {"candidate-manifest.json": b"v2"})

    def test_added_file_to_existing_candidate_rejected(self):
        existing = {"candidate-manifest.json": b"v1"}
        with pytest.raises(CarrierError):
            validate_candidate_directory_update(
                existing, {"candidate-manifest.json": b"v1", "extra.txt": b"new"}
            )

    def test_identical_representation_accepted(self):
        files = {"candidate-manifest.json": b"v1"}
        validate_candidate_directory_update(files, dict(files))

    def test_check_carrier_update_reports_target(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        manifest, compose_text = manifest_with_compose
        bundle_dir = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        ).directory
        target = check_carrier_update(
            tmp_path / "carrier", candidate_id=manifest["candidate_id"], bundle_dir=bundle_dir
        )
        assert target == tmp_path / "carrier" / "candidates" / manifest["candidate_id"]

    def test_check_carrier_update_rejects_rewrite(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        manifest, compose_text = manifest_with_compose
        bundle_dir = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        ).directory
        carrier = tmp_path / "carrier"
        first = carrier / "candidates" / manifest["candidate_id"]
        first.mkdir(parents=True)
        (first / "candidate-manifest.json").write_bytes(b"stale")
        with pytest.raises(CarrierError):
            check_carrier_update(
                carrier, candidate_id=manifest["candidate_id"], bundle_dir=bundle_dir
            )


def cli_generate_args(
    tmp_path,
    *,
    candidate_id="20261207-823663b-cli",
    rollback_safe="false",
    output="bundle",
    extra=(),
):
    args = [
        "generate",
        "--candidate-id",
        candidate_id,
        "--source-commit",
        SOURCE_COMMIT,
        "--workflow-run",
        "123456789",
        "--workflow-commit",
        WORKFLOW_COMMIT,
        "--app-image",
        f"orchestrator=example.com/tal/orchestrator@{ORCHESTRATOR_INDEX}",
        "--app-image",
        f"worker=example.com/tal/worker@{WORKER_INDEX}",
        "--app-image",
        f"research_agent=example.com/tal/research-agent@{RESEARCH_INDEX}",
        "--app-image",
        f"analysis_agent=example.com/tal/analysis-agent@{ANALYSIS_INDEX}",
        "--app-platform",
        f"orchestrator/amd64={CHILD_AMD64}",
        "--app-platform",
        f"orchestrator/arm64={CHILD_ARM64}",
        "--app-platform",
        f"worker/amd64={CHILD_AMD64}",
        "--app-platform",
        f"worker/arm64={CHILD_ARM64}",
        "--app-platform",
        f"research_agent/amd64={CHILD_AMD64}",
        "--app-platform",
        f"research_agent/arm64={CHILD_ARM64}",
        "--app-platform",
        f"analysis_agent/amd64={CHILD_AMD64}",
        "--app-platform",
        f"analysis_agent/arm64={CHILD_ARM64}",
        "--redis-image",
        f"redis@{REDIS_INDEX}",
        "--redis-platform",
        f"amd64={REDIS_AMD64}",
        "--redis-platform",
        f"arm64={REDIS_ARM64}",
        "--redis-version",
        "7.4.12",
        "--redis-tag",
        "7.4.12-alpine",
        "--rollback-safe",
        rollback_safe,
        "--source-compose",
        str(SOURCE_COMPOSE),
        "--support-dir",
        str(SUPPORT_DIR),
        "--output-dir",
        str(tmp_path / output),
        *extra,
    ]
    if rollback_safe == "false":
        args.extend(["--rollback-reason", "first candidate: no prior accepted candidate"])
    return args


class TestCandidateBundleCli:
    def test_generate_validates_and_verifies(self, tmp_path):
        assert cli_main(cli_generate_args(tmp_path)) == 0
        assert cli_main(["verify-bundle", str(tmp_path / "bundle")]) == 0
        manifest_path = tmp_path / "bundle" / "candidate-manifest.json"
        assert cli_main(["validate-manifest", str(manifest_path)]) == 0
        assert (
            cli_main(
                [
                    "validate-compose",
                    str(tmp_path / "bundle" / "compose.release.yaml"),
                    "--manifest",
                    str(manifest_path),
                    "--bundle-root",
                    str(tmp_path / "bundle"),
                ]
            )
            == 0
        )

    def test_generate_is_deterministic(self, tmp_path):
        assert cli_main(cli_generate_args(tmp_path, output="a")) == 0
        assert cli_main(cli_generate_args(tmp_path, output="b")) == 0
        digest_a = compute_manifest_sha256(
            load_manifest_file(tmp_path / "a" / "candidate-manifest.json")
        )
        digest_b = compute_manifest_sha256(
            load_manifest_file(tmp_path / "b" / "candidate-manifest.json")
        )
        assert digest_a == digest_b
        assert (tmp_path / "a" / "compose.release.yaml").read_bytes() == (
            tmp_path / "b" / "compose.release.yaml"
        ).read_bytes()

    def test_generate_safe_true_with_rehearsal(self, tmp_path):
        args = cli_generate_args(tmp_path, rollback_safe="true", extra=["--restore-rehearsed"])
        assert cli_main(args) == 0

    def test_generate_refuses_existing_output(self, tmp_path):
        assert cli_main(cli_generate_args(tmp_path)) == 0
        assert cli_main(cli_generate_args(tmp_path)) == 1

    def test_generate_overwrite_replaces(self, tmp_path):
        assert cli_main(cli_generate_args(tmp_path)) == 0
        args = cli_generate_args(tmp_path)
        args.append("--overwrite")
        assert cli_main(args) == 0

    def test_generate_rejects_bad_digest(self, tmp_path, capsys):
        args = cli_generate_args(tmp_path)
        args[args.index("--redis-image") + 1] = "redis:not-a-digest"
        assert cli_main(args) == 1
        assert "error" in capsys.readouterr().err

    def test_validate_manifest_rejects_tampered(self, tmp_path):
        bad = tmp_path / "bad-manifest.json"
        bad.write_text('{"schema_version": 99}\n', encoding="utf-8")
        assert cli_main(["validate-manifest", str(bad)]) == 1

    def test_acceptance_round_trip(self, tmp_path):
        assert cli_main(cli_generate_args(tmp_path)) == 0
        manifest_path = tmp_path / "bundle" / "candidate-manifest.json"
        manifest = load_manifest_file(manifest_path)
        acceptance_path = tmp_path / "acceptance.json"
        acceptance_path.write_text(
            json.dumps(make_acceptance(manifest), indent=2, sort_keys=True) + "\n"
        )
        assert (
            cli_main(["validate-acceptance", str(acceptance_path), "--manifest", str(manifest_path)])
            == 0
        )

    def test_acceptance_binding_mismatch_fails(self, tmp_path):
        assert cli_main(cli_generate_args(tmp_path)) == 0
        manifest_path = tmp_path / "bundle" / "candidate-manifest.json"
        other = make_manifest()
        acceptance_path = tmp_path / "acceptance.json"
        acceptance_path.write_text(
            json.dumps(make_acceptance(other), indent=2, sort_keys=True) + "\n"
        )
        assert (
            cli_main(["validate-acceptance", str(acceptance_path), "--manifest", str(manifest_path)])
            == 1
        )

    def test_check_carrier(self, tmp_path):
        assert cli_main(cli_generate_args(tmp_path)) == 0
        assert (
            cli_main(
                [
                    "check-carrier",
                    "--carrier-root",
                    str(tmp_path / "carrier"),
                    "--candidate-id",
                    "20261207-823663b-cli",
                    "--bundle-dir",
                    str(tmp_path / "bundle"),
                ]
            )
            == 0
        )

    def test_usage_error_exits_nonzero(self, tmp_path):
        with pytest.raises(SystemExit) as excinfo:
            cli_main(["generate", "--candidate-id", "x"])
        assert excinfo.value.code == 2


def historical_bundle(tmp_path, manifest_with_compose, support_dir):
    """Build a current bundle, downgrade it to the historical mount form.

    Returns the downgraded bundle and a snapshot of its historical bytes,
    so tests can prove preservation leaves every byte identical.
    """
    from tests.candidate_publication_support import downgrade_bundle_to_historical_mounts

    manifest, compose_text = manifest_with_compose
    built = build_bundle(
        output_dir=tmp_path / "bundle",
        candidate_id=manifest["candidate_id"],
        manifest=manifest,
        release_compose_text=compose_text,
        support_dir=support_dir,
    )
    downgrade_bundle_to_historical_mounts(built.directory)
    snapshot = {
        relative: (built.directory / relative).read_bytes()
        for relative in (
            "candidate-manifest.json",
            "compose.release.yaml",
            "SHA256SUMS",
            "runtime-support/redis-acl-entrypoint.sh",
            "runtime-support/redis-healthcheck.sh",
            "runtime-support/redis-mountinfo.sh",
            "runtime-support/users.acl.template",
        )
    }
    return built, snapshot


class TestAdmissionVersusPreservation:
    def test_current_bundle_passes_both_paths(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        manifest, compose_text = manifest_with_compose
        built = build_bundle(
            output_dir=tmp_path / "bundle",
            candidate_id=manifest["candidate_id"],
            manifest=manifest,
            release_compose_text=compose_text,
            support_dir=support_dir,
        )
        admitted = verify_bundle_for_current_admission(built.directory)
        preserved = verify_existing_carrier_entry(
            built.directory, expected_candidate_id=manifest["candidate_id"]
        )
        assert admitted.manifest_sha256 == preserved.manifest_sha256 == built.manifest_sha256

    def test_historical_mount_form_rejected_for_current_admission(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        with pytest.raises(ReleaseComposeError, match="bundle-relative bind form"):
            verify_bundle_for_current_admission(built.directory)

    def test_verify_bundle_alias_remains_strict(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        with pytest.raises(ReleaseComposeError, match="bundle-relative bind form"):
            verify_bundle(built.directory)

    def test_new_candidate_with_old_mount_form_is_rejected(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        """An old-form bundle submitted as a new candidate fails admission."""
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        with pytest.raises((BundleError, ReleaseComposeError)):
            verify_bundle_for_current_admission(built.directory)

    def test_historical_bundle_preserved_byte_identical(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, snapshot = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        preserved = verify_existing_carrier_entry(
            built.directory, expected_candidate_id=built.candidate_id
        )
        assert preserved.candidate_id == built.candidate_id
        assert preserved.manifest_sha256 == compute_manifest_sha256(
            load_manifest_file(built.directory / "candidate-manifest.json")
        )
        for relative, content in snapshot.items():
            assert (built.directory / relative).read_bytes() == content

    def test_preservation_does_not_retroactively_admit(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        preserved = verify_existing_carrier_entry(
            built.directory, expected_candidate_id=built.candidate_id
        )
        assert preserved.candidate_id == built.candidate_id
        with pytest.raises(ReleaseComposeError, match="bundle-relative bind form"):
            verify_bundle_for_current_admission(built.directory)

    def test_preservation_rejects_candidate_id_mismatch(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        with pytest.raises(BundleError, match="differs from the recorded manifest"):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id="20260101-000000000000-r1"
            )

    def test_preservation_rejects_malformed_expected_id(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        with pytest.raises(ManifestError):
            verify_existing_carrier_entry(built.directory, expected_candidate_id="../escape")

    def test_preservation_rejects_changed_contents(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        target = built.directory / "runtime-support" / "redis-healthcheck.sh"
        target.write_bytes(target.read_bytes() + b"# tampered\n")
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )

    def test_preservation_rejects_changed_sha256sums(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        path = built.directory / "SHA256SUMS"
        lines = path.read_text().splitlines(keepends=True)
        digest, _, rest = lines[0].partition("  ")
        assert len(digest) == 64
        lines[0] = f"{'0' * 64}  {rest}"
        path.write_text("".join(lines))
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )

    def test_preservation_rejects_compose_hash_mismatch(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        path = built.directory / "compose.release.yaml"
        path.write_text(path.read_text() + "# tampered\n", encoding="utf-8")
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )

    def test_preservation_rejects_manifest_support_hash_mismatch(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        """Support bytes fixed in SHA256SUMS but not in the manifest still fail."""
        from scripts.candidate_manifest import format_sha256sums

        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        target = built.directory / "runtime-support" / "users.acl.template"
        target.write_bytes(target.read_bytes() + b"# tampered\n")
        entries = parse_sha256sums((built.directory / "SHA256SUMS").read_text())
        entries["runtime-support/users.acl.template"] = hashlib.sha256(
            target.read_bytes()
        ).hexdigest()
        (built.directory / "SHA256SUMS").write_text(format_sha256sums(entries))
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )

    def test_preservation_rejects_missing_governed_file(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        (built.directory / "runtime-support" / "redis-healthcheck.sh").unlink()
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )

    def test_preservation_rejects_additional_file(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        (built.directory / "acceptance-record.json").write_text("{}\n")
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )

    def test_preservation_rejects_symlink(
        self, tmp_path, manifest_with_compose, support_dir
    ):
        built, _ = historical_bundle(tmp_path, manifest_with_compose, support_dir)
        target = built.directory / "runtime-support" / "redis-mountinfo.sh"
        content = target.read_bytes()
        target.unlink()
        target.symlink_to(tmp_path / "outside.txt")
        (tmp_path / "outside.txt").write_bytes(content)
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )
