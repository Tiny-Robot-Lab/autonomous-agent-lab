"""ADR-0016 Increment 4 Stage 0 Work Package 0A: host secret-root contract.

New Candidate Bundles must carry exactly the required
``TINY_AGENT_LAB_REDIS_SECRET_ROOT`` top-level secret file expressions as
literal unresolved Compose bytes. Historical carrier entries keep
preservation semantics and are never reinterpreted through the new rules.

All fixtures are synthetic; no real secrets are used anywhere.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
import yaml

from scripts.candidate_manifest import (
    GOVERNED_BUNDLE_FILES,
    compute_manifest_sha256,
    format_sha256sums,
    load_manifest_file,
    parse_sha256sums,
)
from scripts.candidate_registry import main as registry_main
from scripts.candidate_release import (
    EXPECTED_RELEASE_SECRET_FILES,
    REDIS_SECRET_LEAVES,
    REDIS_SECRET_ROOT_ENV_VAR,
    REDIS_SECRET_ROOT_EXPRESSION,
    RELEASE_SERVICE_SECRETS,
    BundleError,
    ReleaseComposeError,
    build_bundle,
    dump_release_compose,
    generate_release_compose,
    validate_release_compose_document,
    verify_bundle_for_current_admission,
    verify_existing_carrier_entry,
)
from tests.test_candidate_bundle_contracts import app_images_for, make_manifest

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_COMPOSE = REPO_ROOT / "compose.yaml"
SUPPORT_DIR = REPO_ROOT / "infrastructure" / "redis"
SUPPORT_FILENAMES = (
    "redis-acl-entrypoint.sh",
    "redis-healthcheck.sh",
    "redis-mountinfo.sh",
    "users.acl.template",
)

OLD_LEAF_BY_SECRET = {
    "redis_generation": ".secrets/redis/current/generation.json",
    "redis_orchestrator": ".secrets/redis/current/orchestrator",
    "redis_worker_1": ".secrets/redis/current/worker-1",
    "redis_research_agent_1": ".secrets/redis/current/research-agent-1",
    "redis_research_agent_2": ".secrets/redis/current/research-agent-2",
    "redis_analysis_agent_1": ".secrets/redis/current/analysis-agent-1",
    "redis_healthcheck": ".secrets/redis/current/healthcheck",
}


@pytest.fixture()
def source_compose():
    return yaml.safe_load(SOURCE_COMPOSE.read_text(encoding="utf-8"))


@pytest.fixture()
def support_dir(tmp_path):
    target = tmp_path / "support"
    target.mkdir()
    for name in SUPPORT_FILENAMES:
        (target / name).write_bytes(f"# fixture {name}\n".encode())
    return target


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


def generated_document(source_compose, manifest):
    images = app_images_for(manifest)
    redis_image = f"{manifest['redis']['repository']}@{manifest['redis']['index_digest']}"
    return generate_release_compose(
        source_compose, app_images=images, redis_image=redis_image
    )


class TestRequiredSecretRootExpression:
    def test_generated_compose_carries_exact_required_expressions(
        self, source_compose, manifest_with_compose
    ):
        _, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        assert set(document["secrets"]) == set(EXPECTED_RELEASE_SECRET_FILES)
        for name, expected in EXPECTED_RELEASE_SECRET_FILES.items():
            assert document["secrets"][name] == {"file": expected}
        for name, leaf in REDIS_SECRET_LEAVES.items():
            literal = (
                "${TINY_AGENT_LAB_REDIS_SECRET_ROOT:"
                "?TINY_AGENT_LAB_REDIS_SECRET_ROOT is required}"
                f"/{leaf}"
            )
            assert literal in compose_text, name
        assert compose_text.count(REDIS_SECRET_ROOT_EXPRESSION) == len(
            EXPECTED_RELEASE_SECRET_FILES
        )

    def test_top_level_secret_inventory_is_exact(
        self, source_compose, manifest_with_compose
    ):
        _, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        assert set(document["secrets"]) == set(REDIS_SECRET_LEAVES)
        assert set(EXPECTED_RELEASE_SECRET_FILES) == set(REDIS_SECRET_LEAVES)

    def test_source_compose_uses_centralized_expression(self, source_compose):
        assert set(source_compose["secrets"]) == set(EXPECTED_RELEASE_SECRET_FILES)
        for name, expected in EXPECTED_RELEASE_SECRET_FILES.items():
            assert source_compose["secrets"][name] == {"file": expected}

    def test_generation_rejects_old_source_secrets_block(
        self, source_compose, manifest_with_compose
    ):
        manifest, _ = manifest_with_compose
        source_compose["secrets"] = {
            name: {"file": OLD_LEAF_BY_SECRET[name]} for name in OLD_LEAF_BY_SECRET
        }
        with pytest.raises(ReleaseComposeError):
            generated_document(source_compose, manifest)

    def test_generation_rejects_missing_source_secrets_block(
        self, source_compose, manifest_with_compose
    ):
        manifest, _ = manifest_with_compose
        del source_compose["secrets"]
        with pytest.raises(ReleaseComposeError):
            generated_document(source_compose, manifest)


class TestTopLevelSecretAdmission:
    def _document(self, manifest_with_compose):
        return yaml.safe_load(manifest_with_compose[1])

    def test_old_checkout_relative_paths_rejected(self, manifest_with_compose):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        for name, old_file in OLD_LEAF_BY_SECRET.items():
            document["secrets"][name] = {"file": old_file}
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_single_old_checkout_relative_path_rejected(
        self, manifest_with_compose
    ):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {
            "file": ".secrets/redis/current/orchestrator"
        }
        with pytest.raises(ReleaseComposeError, match="redis_orchestrator"):
            validate_release_compose_document(document, manifest=manifest)

    def test_hardcoded_absolute_path_rejected(self, manifest_with_compose):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {
            "file": "/synth/host-secrets/orchestrator"
        }
        with pytest.raises(ReleaseComposeError, match="absolute"):
            validate_release_compose_document(document, manifest=manifest)

    @pytest.mark.parametrize(
        "path",
        [
            "secrets/redis/current/orchestrator",
            "./secrets/redis/current/orchestrator",
            "current/orchestrator",
        ],
    )
    def test_relative_path_rejected(self, manifest_with_compose, path):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {"file": path}
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    @pytest.mark.parametrize(
        "expression",
        [
            "${TINY_AGENT_LAB_REDIS_SECRET_ROOT:-/synth}/current/orchestrator",
            "${TINY_AGENT_LAB_REDIS_SECRET_ROOT-/synth}/current/orchestrator",
        ],
    )
    def test_fallback_expression_rejected(self, manifest_with_compose, expression):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {"file": expression}
        with pytest.raises(ReleaseComposeError, match="fallback"):
            validate_release_compose_document(document, manifest=manifest)

    @pytest.mark.parametrize(
        "expression",
        [
            "${WRONG_SECRET_ROOT:?required}/current/orchestrator",
            "${REDIS_SECRET_ROOT:?required}/current/orchestrator",
            "${TINY_AGENT_LAB_REDIS_SECRET_ROO:?required}/current/orchestrator",
        ],
    )
    def test_wrong_variable_name_rejected(self, manifest_with_compose, expression):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {"file": expression}
        with pytest.raises(
            ReleaseComposeError, match=REDIS_SECRET_ROOT_ENV_VAR
        ):
            validate_release_compose_document(document, manifest=manifest)

    @pytest.mark.parametrize(
        "expression",
        [
            f"{REDIS_SECRET_ROOT_EXPRESSION}/wrong-leaf",
            f"{REDIS_SECRET_ROOT_EXPRESSION}/orchestrator",
            "${TINY_AGENT_LAB_REDIS_SECRET_ROOT:?other message}/current/orchestrator",
        ],
    )
    def test_wrong_leaf_rejected(self, manifest_with_compose, expression):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {"file": expression}
        with pytest.raises(ReleaseComposeError, match="redis_orchestrator"):
            validate_release_compose_document(document, manifest=manifest)

    def test_missing_secrets_block_rejected(self, manifest_with_compose):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        del document["secrets"]
        with pytest.raises(ReleaseComposeError):
            validate_release_compose_document(document, manifest=manifest)

    def test_extra_top_level_secret_rejected(self, manifest_with_compose):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_extra"] = {
            "file": f"{REDIS_SECRET_ROOT_EXPRESSION}/current/extra"
        }
        with pytest.raises(ReleaseComposeError, match="redis_extra"):
            validate_release_compose_document(document, manifest=manifest)

    def test_missing_top_level_secret_rejected(self, manifest_with_compose):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        del document["secrets"]["redis_healthcheck"]
        with pytest.raises(ReleaseComposeError, match="redis_healthcheck"):
            validate_release_compose_document(document, manifest=manifest)

    @pytest.mark.parametrize(
        "definition",
        [
            "just-a-string",
            ["file"],
            {},
            {"external": True},
            {"file": f"{REDIS_SECRET_ROOT_EXPRESSION}/current/orchestrator",
             "name": "orchestrator"},
        ],
    )
    def test_malformed_secret_definition_rejected(
        self, manifest_with_compose, definition
    ):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = definition
        with pytest.raises(ReleaseComposeError, match="redis_orchestrator"):
            validate_release_compose_document(document, manifest=manifest)

    @pytest.mark.parametrize("value", ["", "   ", None, 42])
    def test_missing_or_blank_file_rejected(self, manifest_with_compose, value):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {"file": value}
        with pytest.raises(ReleaseComposeError, match="redis_orchestrator"):
            validate_release_compose_document(document, manifest=manifest)

    def test_parent_traversal_rejected(self, manifest_with_compose):
        manifest, _ = manifest_with_compose
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {
            "file": f"{REDIS_SECRET_ROOT_EXPRESSION}/current/../orchestrator"
        }
        with pytest.raises(ReleaseComposeError, match="travers"):
            validate_release_compose_document(document, manifest=manifest)

    def test_error_messages_never_echo_values(self, manifest_with_compose):
        manifest, _ = manifest_with_compose
        sentinel = "/synth-sentinel-0A-marker/orchestrator"
        document = self._document(manifest_with_compose)
        document["secrets"]["redis_orchestrator"] = {"file": sentinel}
        with pytest.raises(ReleaseComposeError) as excinfo:
            validate_release_compose_document(document, manifest=manifest)
        assert "synth-sentinel-0A-marker" not in str(excinfo.value)


class TestServiceSecretConsistency:
    def test_service_mappings_are_exact(
        self, source_compose, manifest_with_compose
    ):
        _, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        for service, expected in RELEASE_SERVICE_SECRETS.items():
            actual = {
                entry["source"]: entry["target"]
                for entry in document["services"][service]["secrets"]
            }
            assert actual == expected, service

    def test_wrong_container_target_rejected(self, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["worker"]["secrets"][1]["target"] = "worker-1"
        with pytest.raises(ReleaseComposeError, match="worker"):
            validate_release_compose_document(document, manifest=manifest)

    def test_unknown_secret_source_rejected(self, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["worker"]["secrets"].append(
            {"source": "redis_undeclared", "target": "redis_password"}
        )
        with pytest.raises(ReleaseComposeError, match="worker"):
            validate_release_compose_document(document, manifest=manifest)

    def test_extra_service_secret_mapping_rejected(self, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["orchestrator"]["secrets"].append(
            {"source": "redis_healthcheck", "target": "healthcheck"}
        )
        with pytest.raises(ReleaseComposeError, match="orchestrator"):
            validate_release_compose_document(document, manifest=manifest)

    def test_missing_service_secret_mapping_rejected(self, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["redis"]["secrets"] = [
            entry
            for entry in document["services"]["redis"]["secrets"]
            if entry["source"] != "redis_healthcheck"
        ]
        with pytest.raises(ReleaseComposeError, match="redis"):
            validate_release_compose_document(document, manifest=manifest)

    def test_service_secret_entry_with_extra_key_rejected(
        self, manifest_with_compose
    ):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["worker"]["secrets"][1]["mode"] = "0400"
        with pytest.raises(ReleaseComposeError, match="worker"):
            validate_release_compose_document(document, manifest=manifest)

    def test_duplicate_service_secret_source_rejected(self, manifest_with_compose):
        manifest, compose_text = manifest_with_compose
        document = yaml.safe_load(compose_text)
        document["services"]["worker"]["secrets"].append(
            {"source": "redis_worker_1", "target": "redis_password"}
        )
        with pytest.raises(ReleaseComposeError, match="more than once"):
            validate_release_compose_document(document, manifest=manifest)


class TestBundleInventoryAndDeterminism:
    def test_bundle_inventory_is_closed_and_secret_free(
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
        actual = {
            child.relative_to(built.directory).as_posix()
            for child in sorted(built.directory.rglob("*"))
            if not child.is_dir()
        }
        assert actual == set(GOVERNED_BUNDLE_FILES)
        assert not any(".secrets" in part for part in actual)
        assert not any(part.endswith(".env") for part in actual)

    def test_new_bundle_generation_is_deterministic(
        self, source_compose, support_dir
    ):
        manifest = make_manifest()
        first = dump_release_compose(generated_document(source_compose, manifest))
        second = dump_release_compose(generated_document(source_compose, manifest))
        assert first == second
        assert hashlib.sha256(first.encode("utf-8")).hexdigest() == hashlib.sha256(
            second.encode("utf-8")
        ).hexdigest()

    def test_new_bundle_passes_current_admission_and_preservation(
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
        assert admitted.manifest_sha256 == preserved.manifest_sha256
        assert preserved.manifest_sha256 == compute_manifest_sha256(
            load_manifest_file(built.directory / "candidate-manifest.json")
        )


def downgrade_bundle_secrets_to_checkout_relative(bundle_dir: Path) -> None:
    """Rewrite a bundle to the pre-0A checkout-relative secrets form in place.

    Produces an internally consistent historical bundle: the release Compose
    uses ``.secrets/redis/current/...`` files, and the manifest digest and
    SHA256SUMS are recomputed to match. Current admission must reject the
    result; historical preservation must accept it byte-identically.
    """
    compose_path = bundle_dir / "compose.release.yaml"
    text = compose_path.read_text(encoding="utf-8")
    old_text = text
    for name, expected in EXPECTED_RELEASE_SECRET_FILES.items():
        old_text = old_text.replace(expected, OLD_LEAF_BY_SECRET[name])
    assert old_text != text
    assert REDIS_SECRET_ROOT_EXPRESSION not in old_text
    compose_path.write_text(old_text, encoding="utf-8")
    manifest_path = bundle_dir / "candidate-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["release_compose_sha256"] = hashlib.sha256(
        old_text.encode("utf-8")
    ).hexdigest()
    manifest_path.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    entries = {
        relative: hashlib.sha256((bundle_dir / relative).read_bytes()).hexdigest()
        for relative in GOVERNED_BUNDLE_FILES
        if relative != "SHA256SUMS"
    }
    (bundle_dir / "SHA256SUMS").write_text(format_sha256sums(entries))


class TestHistoricalSecretsPreservation:
    def test_old_secrets_form_preserved_byte_identical_but_not_admitted(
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
        downgrade_bundle_secrets_to_checkout_relative(built.directory)
        snapshot = {
            relative: (built.directory / relative).read_bytes()
            for relative in GOVERNED_BUNDLE_FILES
        }
        preserved = verify_existing_carrier_entry(
            built.directory, expected_candidate_id=built.candidate_id
        )
        assert preserved.candidate_id == built.candidate_id
        for relative, content in snapshot.items():
            assert (built.directory / relative).read_bytes() == content
        with pytest.raises(ReleaseComposeError):
            verify_bundle_for_current_admission(built.directory)

    def test_preservation_rejects_tampered_old_secrets_bundle(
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
        downgrade_bundle_secrets_to_checkout_relative(built.directory)
        path = built.directory / "compose.release.yaml"
        path.write_text(path.read_text() + "# tampered\n", encoding="utf-8")
        with pytest.raises(BundleError):
            verify_existing_carrier_entry(
                built.directory, expected_candidate_id=built.candidate_id
            )


class TestSecretScanning:
    def test_secret_scan_passes_for_generated_bundle(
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
        assert registry_main(["scan-secrets", str(built.directory)]) == 0

    def test_no_secret_contents_in_generated_bundle(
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
        document = yaml.safe_load(
            (built.directory / "compose.release.yaml").read_text(encoding="utf-8")
        )
        for name, entry in document["secrets"].items():
            assert entry["file"].startswith("${"), name
            assert ".secrets/" not in entry["file"], name
        entries = parse_sha256sums(
            (built.directory / "SHA256SUMS").read_text(encoding="utf-8")
        )
        assert set(entries) == set(GOVERNED_BUNDLE_FILES) - {"SHA256SUMS"}
