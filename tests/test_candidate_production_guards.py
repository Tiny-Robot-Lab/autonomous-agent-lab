"""ADR-0016 Increment 4 Stage 0 Work Package 0B: host-neutral preflight contracts.

Validates deterministic, host-neutral, non-mutating contracts in
``scripts/candidate_production_guards.py``:

- host-owned Redis secret-root structural validation;
- resolved release-model validation (environment-specific preflight evidence);
- Redis single-writer/volume assessment over supplied facts;
- Docker command-policy validation over structured operations;
- SAFE-ABORT versus POST-WRITE promotion-safety predicates.

All fixtures are synthetic temporary directories and synthetic secret
values. No real host path is inspected, no Docker/SSH/Cloudflare/GitHub
call is made, and no secret value may appear in any error or result.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import pytest

from scripts.candidate_production_guards import (
    AUTHORITATIVE_REDIS_IDENTITIES,
    EXPECTED_RESOLVED_SECRET_LEAVES,
    PREFLIGHT_EVIDENCE_LABEL,
    CommandPolicyAssessment,
    DockerOperation,
    GuardError,
    RedisSingleWriterAssessment,
    ResolvedReleaseAssessment,
    SecretRootAssessment,
    assess_docker_command,
    assess_host_secret_root,
    assess_promotion_safety,
    assess_redis_single_writer,
    assess_resolved_release_model,
    check_ownership_evidence,
)

# Critical contract literals anchored independently here (not imported) so
# the tests do not merely repeat implementation constants.
ANCHORED_PROJECT = "autonomous-agent-lab"
ANCHORED_VOLUME = "autonomous-agent-lab_redis_data"
ANCHORED_NETWORK = "autonomous-agent-lab_agent_net"
ANCHORED_IDENTITIES = (
    "orchestrator",
    "worker-1",
    "research-agent-1",
    "research-agent-2",
    "analysis-agent-1",
    "healthcheck",
)
ANCHORED_GENERATION_ID = "0123456789abcdef0123456789abcdef"
OTHER_GENERATION_ID = "fedcba9876543210fedcba9876543210"

# Valid-format synthetic secret bytes that double as a disclosure sentinel:
# any appearance in an error or result is a failure.
SENTINEL = b"0B-SENTINEL-synthetic-secret-0123456789"


def _write_private(path: Path, content: bytes) -> None:
    path.write_bytes(content)
    os.chmod(path, 0o600)


def build_secret_root(
    base: Path,
    *,
    generation_id: str = ANCHORED_GENERATION_ID,
    secret_value: bytes = SENTINEL,
) -> Path:
    """Create a valid synthetic secret root under ``base`` and return it."""
    root = base / "secret-root"
    generations = root / "generations"
    generation_dir = generations / generation_id
    generation_dir.mkdir(mode=0o700, parents=True)
    os.chmod(generations, 0o700)
    os.chmod(generation_dir, 0o700)
    metadata = {
        "generation_id": generation_id,
        "identity_generations": {
            identity: OTHER_GENERATION_ID for identity in ANCHORED_IDENTITIES
        },
    }
    _write_private(
        generation_dir / "generation.json",
        json.dumps(metadata, sort_keys=True).encode("ascii"),
    )
    for identity in ANCHORED_IDENTITIES:
        _write_private(generation_dir / identity, secret_value)
    os.symlink(f"generations/{generation_id}", root / "current")
    return root


def _generation_dir(root: Path, generation_id: str = ANCHORED_GENERATION_ID) -> Path:
    return root / "generations" / generation_id


class TestSecretRootHappyPath:
    def test_valid_root_passes(self, tmp_path):
        root = build_secret_root(tmp_path)
        assessment = assess_host_secret_root(root, bundle_root=tmp_path / "bundle")
        assert isinstance(assessment, SecretRootAssessment)
        assert assessment.secret_root == str(root)
        assert assessment.generation_id == ANCHORED_GENERATION_ID
        assert assessment.identities == ANCHORED_IDENTITIES
        assert assessment.identities == tuple(AUTHORITATIVE_REDIS_IDENTITIES)

    def test_previous_pointer_is_out_of_scope_and_allowed(self, tmp_path):
        root = build_secret_root(tmp_path)
        os.symlink(f"generations/{ANCHORED_GENERATION_ID}", root / "previous")
        assessment = assess_host_secret_root(root)
        assert assessment.generation_id == ANCHORED_GENERATION_ID

    def test_expected_ownership_accepted(self, tmp_path):
        root = build_secret_root(tmp_path)
        leaf_stat = os.lstat(_generation_dir(root) / "orchestrator")
        assessment = assess_host_secret_root(
            root, expected_uid=leaf_stat.st_uid, expected_gid=leaf_stat.st_gid
        )
        assert assessment.generation_id == ANCHORED_GENERATION_ID

    def test_secret_value_never_appears_in_result(self, tmp_path):
        root = build_secret_root(tmp_path)
        assessment = assess_host_secret_root(root)
        assert SENTINEL.decode("ascii") not in repr(assessment)
        assert SENTINEL.decode("ascii") not in assessment.detail


class TestSecretRootInputShape:
    @pytest.mark.parametrize("value", ["", "   ", None, 42, b"/synth/root"])
    def test_missing_or_blank_or_typed_root_refused(self, tmp_path, value):
        with pytest.raises(GuardError):
            assess_host_secret_root(value)

    def test_relative_root_refused(self):
        with pytest.raises(GuardError, match="absolute"):
            assess_host_secret_root("relative/synth/root")

    def test_missing_directory_refused(self, tmp_path):
        with pytest.raises(GuardError, match="not a real directory"):
            assess_host_secret_root(tmp_path / "does-not-exist")

    def test_file_root_refused(self, tmp_path):
        target = tmp_path / "file-root"
        target.write_bytes(b"synthetic")
        with pytest.raises(GuardError, match="not a real directory"):
            assess_host_secret_root(target)

    def test_symlink_root_refused(self, tmp_path):
        real = tmp_path / "real-root"
        real.mkdir()
        link = tmp_path / "link-root"
        os.symlink(str(real), link)
        with pytest.raises(GuardError, match="must not be a symlink"):
            assess_host_secret_root(link)

    def test_half_supplied_ownership_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        with pytest.raises(GuardError, match="both uid and gid"):
            assess_host_secret_root(root, expected_uid=0)

    def test_non_integer_ownership_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        with pytest.raises(GuardError, match="must be integers"):
            assess_host_secret_root(root, expected_uid="0", expected_gid=0)

    def test_bogus_expected_ownership_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        with pytest.raises(GuardError, match="mismatch"):
            assess_host_secret_root(
                root, expected_uid=2**30, expected_gid=2**30
            )

    def test_relative_bundle_root_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        with pytest.raises(GuardError, match="bundle root must be an absolute path"):
            assess_host_secret_root(root, bundle_root="relative/bundle")

    def test_root_inside_bundle_refused(self, tmp_path):
        bundle = tmp_path / "bundle"
        bundle.mkdir()
        root = build_secret_root(bundle)
        with pytest.raises(GuardError, match="outside the Candidate Bundle root"):
            assess_host_secret_root(root, bundle_root=bundle)

    def test_root_equal_to_bundle_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        with pytest.raises(GuardError, match="outside the Candidate Bundle root"):
            assess_host_secret_root(root, bundle_root=root)


class TestSecretRootStructure:
    def test_missing_generations_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        shutil.rmtree(root / "generations")
        (root / "current").unlink()
        with pytest.raises(GuardError, match="generations"):
            assess_host_secret_root(root)

    def test_symlink_generations_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        generations = root / "generations"
        staged = tmp_path / "staged-generations"
        os.rename(generations, staged)
        os.symlink(str(staged), generations)
        with pytest.raises(GuardError, match="must not be a symlink"):
            assess_host_secret_root(root)

    def test_file_generations_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        generations = root / "generations"
        for child in sorted(generations.rglob("*"), reverse=True):
            if child.is_symlink() or child.is_file():
                child.unlink()
            elif child.is_dir():
                child.rmdir()
        generations.rmdir()
        generations.write_bytes(b"synthetic")
        with pytest.raises(GuardError, match="not a directory"):
            assess_host_secret_root(root)

    def test_world_readable_generations_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        os.chmod(root / "generations", 0o755)
        with pytest.raises(GuardError, match="not private"):
            assess_host_secret_root(root)

    def test_missing_current_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        (root / "current").unlink()
        with pytest.raises(GuardError, match="current pointer"):
            assess_host_secret_root(root)

    def test_non_symlink_current_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        (root / "current").unlink()
        (root / "current").write_bytes(b"synthetic")
        with pytest.raises(GuardError, match="must be a symlink"):
            assess_host_secret_root(root)

    def test_absolute_current_target_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        (root / "current").unlink()
        os.symlink(str(_generation_dir(root)), root / "current")
        with pytest.raises(GuardError, match="absolute target"):
            assess_host_secret_root(root)

    def test_traversal_current_target_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        (root / "current").unlink()
        os.symlink("generations/../escape", root / "current")
        with pytest.raises(GuardError, match=r"\.\."):
            assess_host_secret_root(root)

    @pytest.mark.parametrize(
        "target",
        [
            "generations/xyz",
            "generations/0123456789ABCDEF0123456789ABCDEF",
            "current",
            "generations",
            "other/0123456789abcdef0123456789abcdef",
        ],
    )
    def test_wrong_format_current_target_refused(self, tmp_path, target):
        root = build_secret_root(tmp_path)
        (root / "current").unlink()
        os.symlink(target, root / "current")
        with pytest.raises(GuardError, match="exactly"):
            assess_host_secret_root(root)

    def test_missing_generation_directory_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        (root / "current").unlink()
        missing = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        os.symlink(f"generations/{missing}", root / "current")
        with pytest.raises(GuardError, match="missing or unreadable"):
            assess_host_secret_root(root)

    def test_symlink_generation_directory_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        generation_dir = _generation_dir(root)
        staged = tmp_path / "staged-generation"
        os.rename(generation_dir, staged)
        os.symlink(str(staged), generation_dir)
        with pytest.raises(GuardError, match="must not be a symlink"):
            assess_host_secret_root(root)

    def test_world_readable_generation_directory_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        os.chmod(_generation_dir(root), 0o755)
        with pytest.raises(GuardError, match="not private"):
            assess_host_secret_root(root)

    def test_extra_leaf_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        _write_private(_generation_dir(root) / "redis_extra", SENTINEL)
        with pytest.raises(GuardError, match="principal inventory"):
            assess_host_secret_root(root)


def _rewrite_metadata(root: Path, document: object) -> None:
    path = _generation_dir(root) / "generation.json"
    os.chmod(path, 0o600)
    if isinstance(document, bytes):
        path.write_bytes(document)
    else:
        path.write_bytes(json.dumps(document, sort_keys=True).encode("ascii"))
    os.chmod(path, 0o600)


class TestSecretRootMetadata:
    def test_missing_metadata_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        (_generation_dir(root) / "generation.json").unlink()
        with pytest.raises(GuardError, match="missing or unreadable"):
            assess_host_secret_root(root)

    def test_symlink_metadata_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        metadata = _generation_dir(root) / "generation.json"
        staged = tmp_path / "staged-metadata.json"
        os.rename(metadata, staged)
        os.symlink(str(staged), metadata)
        with pytest.raises(GuardError, match="must not be a symlink"):
            assess_host_secret_root(root)

    def test_directory_metadata_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        metadata = _generation_dir(root) / "generation.json"
        metadata.unlink()
        metadata.mkdir()
        with pytest.raises(GuardError, match="not a regular file"):
            assess_host_secret_root(root)

    def test_group_readable_metadata_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        os.chmod(_generation_dir(root) / "generation.json", 0o640)
        with pytest.raises(GuardError, match="not private"):
            assess_host_secret_root(root)

    def test_oversized_metadata_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        _rewrite_metadata(root, b"{" + b" " * 4096 + b"}")
        with pytest.raises(GuardError, match="exceeds the accepted bound"):
            assess_host_secret_root(root)

    def test_invalid_json_metadata_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        _rewrite_metadata(root, b"not-json-synthetic")
        with pytest.raises(GuardError, match="not valid JSON"):
            assess_host_secret_root(root)

    @pytest.mark.parametrize(
        "document",
        [
            {"generation_id": ANCHORED_GENERATION_ID},
            {"identity_generations": {}},
            {
                "generation_id": ANCHORED_GENERATION_ID,
                "identity_generations": {},
                "extra": "synthetic",
            },
            ["generation_id"],
        ],
    )
    def test_wrong_schema_metadata_refused(self, tmp_path, document):
        root = build_secret_root(tmp_path)
        _rewrite_metadata(root, document)
        with pytest.raises(GuardError, match="exactly"):
            assess_host_secret_root(root)

    def test_wrong_generation_id_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        _rewrite_metadata(
            root,
            {
                "generation_id": OTHER_GENERATION_ID,
                "identity_generations": {
                    identity: OTHER_GENERATION_ID
                    for identity in ANCHORED_IDENTITIES
                },
            },
        )
        with pytest.raises(GuardError, match="does not match"):
            assess_host_secret_root(root)

    def test_missing_identity_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        generations = {
            identity: OTHER_GENERATION_ID for identity in ANCHORED_IDENTITIES
        }
        del generations["healthcheck"]
        _rewrite_metadata(
            root,
            {"generation_id": ANCHORED_GENERATION_ID, "identity_generations": generations},
        )
        with pytest.raises(GuardError, match="authoritative identity set"):
            assess_host_secret_root(root)

    def test_extra_identity_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        generations = {
            identity: OTHER_GENERATION_ID for identity in ANCHORED_IDENTITIES
        }
        generations["redis_extra"] = OTHER_GENERATION_ID
        _rewrite_metadata(
            root,
            {"generation_id": ANCHORED_GENERATION_ID, "identity_generations": generations},
        )
        with pytest.raises(GuardError, match="authoritative identity set"):
            assess_host_secret_root(root)

    @pytest.mark.parametrize("value", ["xyz", "", None, 42, "0123456789ABCDEF0123456789ABCDEF"])
    def test_malformed_identity_generation_refused(self, tmp_path, value):
        root = build_secret_root(tmp_path)
        generations = {
            identity: OTHER_GENERATION_ID for identity in ANCHORED_IDENTITIES
        }
        generations["orchestrator"] = value
        _rewrite_metadata(
            root,
            {"generation_id": ANCHORED_GENERATION_ID, "identity_generations": generations},
        )
        with pytest.raises(GuardError, match="malformed identity generation"):
            assess_host_secret_root(root)


class TestSecretRootLeaves:
    def test_symlink_leaf_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        leaf = _generation_dir(root) / "orchestrator"
        staged = tmp_path / "staged-secret"
        os.rename(leaf, staged)
        os.symlink(str(staged), leaf)
        with pytest.raises(GuardError, match="must not be a symlink"):
            assess_host_secret_root(root)

    def test_non_regular_leaf_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        leaf = _generation_dir(root) / "orchestrator"
        leaf.unlink()
        leaf.mkdir()
        with pytest.raises(GuardError, match="not a regular file"):
            assess_host_secret_root(root)

    @pytest.mark.parametrize(
        "content", [b"short", b"", b"has spaces in synthetic secret!!!!", b"bad*chars-012345678901234567890"]
    )
    def test_malformed_secret_refused(self, tmp_path, content):
        root = build_secret_root(tmp_path)
        _write_private(_generation_dir(root) / "worker-1", content)
        with pytest.raises(GuardError, match="accepted secret format"):
            assess_host_secret_root(root)

    def test_group_readable_leaf_refused(self, tmp_path):
        root = build_secret_root(tmp_path)
        os.chmod(_generation_dir(root) / "orchestrator", 0o640)
        with pytest.raises(GuardError, match="not private"):
            assess_host_secret_root(root)

    def test_secret_value_never_appears_in_refusal(self, tmp_path):
        root = build_secret_root(tmp_path)
        _write_private(_generation_dir(root) / "worker-1", b"short")
        with pytest.raises(GuardError) as excinfo:
            assess_host_secret_root(root)
        assert SENTINEL.decode("ascii") not in str(excinfo.value)


class TestOwnershipEvidence:
    def test_match_accepted(self):
        check_ownership_evidence(
            path="/synth/leaf",
            actual_uid=1001,
            actual_gid=1002,
            expected_uid=1001,
            expected_gid=1002,
        )

    def test_mismatch_refused(self):
        with pytest.raises(GuardError, match="mismatch"):
            check_ownership_evidence(
                path="/synth/leaf",
                actual_uid=1001,
                actual_gid=1002,
                expected_uid=0,
                expected_gid=0,
            )

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"actual_uid": True, "actual_gid": 0, "expected_uid": 0, "expected_gid": 0},
            {"actual_uid": 0, "actual_gid": -1, "expected_uid": 0, "expected_gid": 0},
            {"actual_uid": 0, "actual_gid": 0, "expected_uid": "0", "expected_gid": 0},
        ],
    )
    def test_malformed_ids_refused(self, kwargs):
        with pytest.raises(GuardError, match="must be a non-negative int"):
            check_ownership_evidence(path="/synth/leaf", **kwargs)


class TestBoundedMutationSurface:
    """0C intentionally performs bounded local lock-file operations.

    The pre-0C blanket statement (no filesystem mutation anywhere in the
    module) is superseded: existing 0B validators stay host-neutral and
    non-mutating, while only the 0C lifecycle functions
    (``acquire_lock``, ``read_lock``, ``heartbeat_lock``,
    ``mark_completed``, ``mark_interrupted`` and their private file
    helpers) mutate, strictly bounded to the caller-supplied lock path and
    same-directory temporary files. Ownership is never changed, nothing is
    auto-deleted, and there is no network, Docker, Redis, Cloudflare, SSH,
    or production-host surface.
    """

    def _module_source(self) -> str:
        return (
            Path(__file__).resolve().parents[1]
            / "scripts"
            / "candidate_production_guards.py"
        ).read_text(encoding="utf-8")

    def test_no_ownership_change_or_remote_surface_anywhere(self):
        source = self._module_source()
        for token in (
            "os.chown",
            "subprocess",
            "os.system",
            "os.execv",
            "os.spawn",
            "os.popen",
            "socket",
            "urllib",
            "http.client",
            "shutil",
            "O_TRUNC",
            "O_APPEND",
        ):
            assert token not in source, token

    def test_no_cleanup_recovery_or_release_helpers(self):
        source = self._module_source()
        for token in (
            "def cleanup",
            "def recover",
            "def mark_released",
            "def delete_lock",
            "def release_lock",
            "force_unlock",
            "force-unlock",
            "cleanup_lock",
            "recover_lock",
        ):
            assert token not in source, token

    def test_pure_functions_make_no_os_mutation_calls(self):
        import ast

        import scripts.candidate_production_guards as guards

        pure_functions = (
            guards.validate_production_lock,
            guards.classify_lock,
            guards.refuse_stale_lock_deletion,
            guards.validate_maintenance_state,
            guards.validate_maintenance_transition,
            guards.maintenance_permits_mutation,
            guards.require_mutation_permitted,
            guards.assess_rollback_containment,
            guards.assess_supply_chain,
            guards.open_questions,
            guards.refuse_production_mutation,
            guards.assess_host_secret_root,
            guards.check_ownership_evidence,
            guards.assess_resolved_release_model,
            guards.assess_redis_single_writer,
            guards.assess_docker_command,
            guards.assess_promotion_safety,
            guards.validate_lock_id,
            guards.validate_lock_holder,
            guards.validate_lock_timestamp,
            guards.validate_lock_detail,
            guards.validate_lifecycle_lock_record,
            guards.build_lock_record,
            guards.utc_now_iso,
        )
        module_source = (
            Path(__file__).resolve().parents[1]
            / "scripts"
            / "candidate_production_guards.py"
        ).read_text(encoding="utf-8")
        tree = ast.parse(module_source)
        bodies = {
            node.name: node
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        os_mutation_calls = {
            "open",
            "write",
            "replace",
            "rename",
            "remove",
            "unlink",
            "mkdir",
            "rmdir",
            "fsync",
            "fchmod",
            "chmod",
            "chown",
            "symlink",
            "mkfifo",
            "mknod",
            "makedirs",
            "removedirs",
            "truncate",
        }

        def direct_os_mutations(function_node):
            found = set()
            for child in ast.walk(function_node):
                if (
                    isinstance(child, ast.Call)
                    and isinstance(child.func, ast.Attribute)
                    and isinstance(child.func.value, ast.Name)
                    and child.func.value.id == "os"
                    and child.func.attr in os_mutation_calls
                ):
                    found.add(child.func.attr)
            return found

        for function in pure_functions:
            assert function.__name__ in bodies, function.__name__
            assert direct_os_mutations(bodies[function.__name__]) == set(), (
                function.__name__
            )

    def test_only_0c_file_helpers_call_os_mutation(self):
        import ast

        module_source = (
            Path(__file__).resolve().parents[1]
            / "scripts"
            / "candidate_production_guards.py"
        ).read_text(encoding="utf-8")
        tree = ast.parse(module_source)
        os_mutation_calls = {
            "open",
            "write",
            "replace",
            "rename",
            "remove",
            "unlink",
            "mkdir",
            "rmdir",
            "fsync",
            "fchmod",
            "chmod",
            "chown",
            "symlink",
            "mkfifo",
            "mknod",
            "makedirs",
            "removedirs",
            "truncate",
        }
        offenders = {}
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            calls = set()
            for child in ast.walk(node):
                if (
                    isinstance(child, ast.Call)
                    and isinstance(child.func, ast.Attribute)
                    and isinstance(child.func.value, ast.Name)
                    and child.func.value.id == "os"
                    and child.func.attr in os_mutation_calls
                ):
                    calls.add(child.func.attr)
            if calls:
                offenders[node.name] = calls
        assert set(offenders) == {
            "update_lock",
            "_write_all",
            "_write_new_lock_file",
            "_write_temp_lock_file",
            "_remove_temp_lock_file",
            "_fsync_parent_dir",
            "_read_exact_lock_payload",
        }, offenders

    def test_no_builtin_open_calls_and_no_remote_imports(self):
        import ast

        module_source = (
            Path(__file__).resolve().parents[1]
            / "scripts"
            / "candidate_production_guards.py"
        ).read_text(encoding="utf-8")
        tree = ast.parse(module_source)
        builtin_opens = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "open"
        ]
        assert builtin_opens == []
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(
                    alias.name.split(".")[0] for alias in node.names
                )
            elif isinstance(node, ast.ImportFrom):
                imported.add((node.module or "").split(".")[0])
        assert not (
            imported & {"subprocess", "socket", "shutil", "urllib", "http"}
        ), imported


SECRET_ROOT_SYNTH = "/synth/host-secret-root"
BUNDLE_ROOT_SYNTH = "/synth/bundle"

EXPECTED_LEAVES_ANCHORED = {
    "redis_generation": "current/generation.json",
    "redis_orchestrator": "current/orchestrator",
    "redis_worker_1": "current/worker-1",
    "redis_research_agent_1": "current/research-agent-1",
    "redis_research_agent_2": "current/research-agent-2",
    "redis_analysis_agent_1": "current/analysis-agent-1",
    "redis_healthcheck": "current/healthcheck",
}


def make_resolved_facts(
    *,
    project: str = ANCHORED_PROJECT,
    volume: str = ANCHORED_VOLUME,
    network: str = ANCHORED_NETWORK,
    secret_root: str = SECRET_ROOT_SYNTH,
) -> dict:
    return {
        "project_name": project,
        # Logical names anchored independently from implementation constants.
        "volumes": [{"logical": "redis_data", "resolved": volume}],
        "networks": [{"logical": "agent_net", "resolved": network}],
        "secrets": [
            {"name": name, "file": f"{secret_root}/{leaf}"}
            for name, leaf in EXPECTED_LEAVES_ANCHORED.items()
        ],
    }


def assess_valid_resolved(**overrides):
    secret_root = overrides.pop("secret_root", SECRET_ROOT_SYNTH)
    bundle_root = overrides.pop("bundle_root", BUNDLE_ROOT_SYNTH)
    generation_id = overrides.pop("generation_id", ANCHORED_GENERATION_ID)
    facts = make_resolved_facts(
        project=overrides.pop("project", ANCHORED_PROJECT),
        volume=overrides.pop("volume", ANCHORED_VOLUME),
        network=overrides.pop("network", ANCHORED_NETWORK),
        secret_root=secret_root,
    )
    facts.update(overrides)
    return assess_resolved_release_model(
        facts,
        secret_root=secret_root,
        bundle_root=bundle_root,
        generation_id=generation_id,
    )


class TestResolvedReleaseModelHappyPath:
    def test_exact_preflight_evidence(self):
        assessment = assess_valid_resolved()
        assert isinstance(assessment, ResolvedReleaseAssessment)
        assert assessment.evidence_kind == "environment-specific preflight evidence"
        assert assessment.evidence_kind == PREFLIGHT_EVIDENCE_LABEL
        assert assessment.project_name == ANCHORED_PROJECT
        assert assessment.volume == ANCHORED_VOLUME
        assert assessment.network == ANCHORED_NETWORK
        assert assessment.generation_id == ANCHORED_GENERATION_ID

    def test_success_labels_deny_authority(self):
        assessment = assess_valid_resolved()
        assert "not Candidate Bundle identity" in assessment.detail
        assert "not acceptance authority" in assessment.detail
        assert "not production authorization" in assessment.detail
        assert "preflight evidence" in assessment.detail

    def test_expected_leaves_match_0a_contract(self):
        assert EXPECTED_LEAVES_ANCHORED == dict(EXPECTED_RESOLVED_SECRET_LEAVES)


class TestResolvedReleaseModelRefusals:
    def test_wrong_project_refused(self):
        with pytest.raises(GuardError, match="differs"):
            assess_valid_resolved(project_name="other-project")

    def test_missing_volume_refused(self):
        with pytest.raises(GuardError, match="missing 'redis_data'"):
            assess_valid_resolved(volumes=[{"logical": "other", "resolved": "other"}])

    def test_wrong_resolved_volume_refused(self):
        with pytest.raises(GuardError, match="resolves to"):
            assess_valid_resolved(volume="wrong_redis_data")

    def test_missing_network_refused(self):
        with pytest.raises(GuardError, match="missing 'agent_net'"):
            assess_valid_resolved(networks=[{"logical": "other", "resolved": "other"}])

    def test_wrong_resolved_network_refused(self):
        with pytest.raises(GuardError, match="resolves to"):
            assess_valid_resolved(network="wrong_agent_net")

    def test_duplicate_volume_identity_refused(self):
        with pytest.raises(GuardError, match="duplicate identity"):
            assess_valid_resolved(
                volumes=[
                    {"logical": "redis_data", "resolved": ANCHORED_VOLUME},
                    {"logical": "redis_data", "resolved": "other_volume"},
                ]
            )

    def test_ambiguous_resolved_volume_refused(self):
        with pytest.raises(GuardError, match="ambiguous duplicate"):
            assess_valid_resolved(
                volumes=[
                    {"logical": "redis_data", "resolved": "shared_volume"},
                    {"logical": "extra", "resolved": "shared_volume"},
                ]
            )

    def test_duplicate_network_identity_refused(self):
        with pytest.raises(GuardError, match="duplicate identity"):
            assess_valid_resolved(
                networks=[
                    {"logical": "agent_net", "resolved": ANCHORED_NETWORK},
                    {"logical": "agent_net", "resolved": "other_net"},
                ]
            )

    def test_additional_logical_volume_refused(self):
        with pytest.raises(GuardError, match="exactly one"):
            assess_valid_resolved(
                volumes=[
                    {"logical": "redis_data", "resolved": ANCHORED_VOLUME},
                    {"logical": "extra_data", "resolved": "extra_data"},
                ]
            )

    def test_additional_resolved_volume_refused(self):
        with pytest.raises(GuardError, match="exactly one"):
            assess_valid_resolved(
                volumes=[
                    {"logical": "redis_data", "resolved": ANCHORED_VOLUME},
                    {"logical": "extra", "resolved": "other_resolved_volume"},
                ]
            )

    def test_additional_logical_network_refused(self):
        with pytest.raises(GuardError, match="exactly one"):
            assess_valid_resolved(
                networks=[
                    {"logical": "agent_net", "resolved": ANCHORED_NETWORK},
                    {"logical": "extra_net", "resolved": "extra_net"},
                ]
            )

    def test_additional_resolved_network_refused(self):
        with pytest.raises(GuardError, match="exactly one"):
            assess_valid_resolved(
                networks=[
                    {"logical": "agent_net", "resolved": ANCHORED_NETWORK},
                    {"logical": "extra", "resolved": "other_resolved_network"},
                ]
            )

    def test_missing_secret_mapping_refused(self):
        facts = make_resolved_facts()
        facts["secrets"] = [
            entry for entry in facts["secrets"] if entry["name"] != "redis_healthcheck"
        ]
        with pytest.raises(GuardError, match="approved seven"):
            assess_resolved_release_model(
                facts,
                secret_root=SECRET_ROOT_SYNTH,
                bundle_root=BUNDLE_ROOT_SYNTH,
                generation_id=ANCHORED_GENERATION_ID,
            )

    def test_extra_secret_mapping_refused(self):
        facts = make_resolved_facts()
        facts["secrets"].append(
            {"name": "redis_extra", "file": f"{SECRET_ROOT_SYNTH}/current/extra"}
        )
        with pytest.raises(GuardError, match="approved seven"):
            assess_resolved_release_model(
                facts,
                secret_root=SECRET_ROOT_SYNTH,
                bundle_root=BUNDLE_ROOT_SYNTH,
                generation_id=ANCHORED_GENERATION_ID,
            )

    def test_wrong_secret_leaf_refused(self):
        facts = make_resolved_facts()
        facts["secrets"][1] = {
            "name": "redis_orchestrator",
            "file": f"{SECRET_ROOT_SYNTH}/current/wrong-leaf",
        }
        with pytest.raises(GuardError, match="current generation contract"):
            assess_resolved_release_model(
                facts,
                secret_root=SECRET_ROOT_SYNTH,
                bundle_root=BUNDLE_ROOT_SYNTH,
                generation_id=ANCHORED_GENERATION_ID,
            )

    def test_secret_paths_inside_bundle_refused(self):
        bundle = f"{SECRET_ROOT_SYNTH}/current"
        facts = make_resolved_facts()
        with pytest.raises(GuardError, match="enters the"):
            assess_resolved_release_model(
                facts,
                secret_root=SECRET_ROOT_SYNTH,
                bundle_root=bundle,
                generation_id=ANCHORED_GENERATION_ID,
            )

    def test_secret_root_inside_bundle_refused(self):
        with pytest.raises(GuardError, match="outside the Candidate Bundle root"):
            assess_valid_resolved(
                secret_root=f"{BUNDLE_ROOT_SYNTH}/nested",
                bundle_root=BUNDLE_ROOT_SYNTH,
            )

    def test_relative_secret_root_refused(self):
        with pytest.raises(GuardError, match="must be absolute"):
            assess_valid_resolved(secret_root="relative/secret-root")

    @pytest.mark.parametrize("key", ["project_name", "volumes", "networks", "secrets"])
    def test_incomplete_evidence_refused(self, key):
        facts = make_resolved_facts()
        del facts[key]
        with pytest.raises(GuardError, match=f"missing {key!r}"):
            assess_resolved_release_model(
                facts,
                secret_root=SECRET_ROOT_SYNTH,
                bundle_root=BUNDLE_ROOT_SYNTH,
                generation_id=ANCHORED_GENERATION_ID,
            )

    @pytest.mark.parametrize(
        "facts",
        [
            "not-a-mapping",
            {"project_name": ANCHORED_PROJECT},
        ],
    )
    def test_malformed_evidence_refused(self, facts):
        with pytest.raises(GuardError):
            assess_resolved_release_model(
                facts,
                secret_root=SECRET_ROOT_SYNTH,
                bundle_root=BUNDLE_ROOT_SYNTH,
                generation_id=ANCHORED_GENERATION_ID,
            )

    def test_malformed_generation_id_refused(self):
        with pytest.raises(GuardError, match="generation_id"):
            assess_valid_resolved(generation_id="not-hex")

    def test_malformed_volume_entries_refused(self):
        with pytest.raises(GuardError, match="must be a list of mappings"):
            assess_valid_resolved(volumes={"logical": "redis_data"})


VOLUMES_ANCHORED = ["autonomous-agent-lab_redis_data"]


def attachment(container, *, volume=ANCHORED_VOLUME, target="/data", role="redis-current"):
    return {"container": container, "volume": volume, "target": target, "role": role}


class TestRedisSingleWriter:
    def test_pre_transition_exactly_one(self):
        assessment = assess_redis_single_writer(
            phase="pre-transition",
            volumes=VOLUMES_ANCHORED,
            attachments=[attachment("redis-current-1", role="redis-current")],
        )
        assert isinstance(assessment, RedisSingleWriterAssessment)
        assert assessment.phase == "pre-transition"
        assert assessment.volume == ANCHORED_VOLUME
        assert assessment.attacher == "redis-current-1"

    def test_missing_role_refused(self):
        with pytest.raises(GuardError, match="explicit recognized role"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[
                    {
                        "container": "redis-1",
                        "volume": ANCHORED_VOLUME,
                        "target": "/data",
                    }
                ],
            )

    def test_blank_role_refused(self):
        with pytest.raises(GuardError, match="explicit recognized role"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[attachment("redis-1", role="   ")],
            )

    def test_unknown_role_refused(self):
        with pytest.raises(GuardError, match="not a recognized Redis role"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[attachment("redis-1", role="redis-legacy")],
            )

    def test_application_named_attacher_without_role_refused(self):
        with pytest.raises(GuardError, match="explicit recognized role"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[
                    {
                        "container": "worker-1",
                        "volume": ANCHORED_VOLUME,
                        "target": "/data",
                    }
                ],
            )

    def test_application_named_attacher_with_unrecognized_role_refused(self):
        with pytest.raises(GuardError, match="not a recognized Redis role"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[attachment("worker-1", role="app")],
            )

    def test_transition_zero_attachers(self):
        assessment = assess_redis_single_writer(
            phase="transition", volumes=VOLUMES_ANCHORED, attachments=[]
        )
        assert assessment.attacher == ""
        assert assessment.phase == "transition"

    def test_post_transition_exactly_one_replacement(self):
        assessment = assess_redis_single_writer(
            phase="post-transition",
            volumes=VOLUMES_ANCHORED,
            attachments=[attachment("redis-new-1", role="redis-replacement")],
        )
        assert assessment.attacher == "redis-new-1"

    def test_pre_transition_zero_refused(self):
        with pytest.raises(GuardError, match="observed zero"):
            assess_redis_single_writer(
                phase="pre-transition", volumes=VOLUMES_ANCHORED, attachments=[]
            )

    def test_transition_nonzero_refused(self):
        with pytest.raises(GuardError, match="zero attachers"):
            assess_redis_single_writer(
                phase="transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[attachment("redis-old-1", role="redis-current")],
            )

    def test_post_transition_zero_refused(self):
        with pytest.raises(GuardError, match="observed zero"):
            assess_redis_single_writer(
                phase="post-transition", volumes=VOLUMES_ANCHORED, attachments=[]
            )

    def test_multiple_attachers_refused(self):
        with pytest.raises(GuardError, match="multiple"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[
                    attachment("redis-a", role="redis-current"),
                    attachment("redis-b"),
                ],
            )

    def test_wrong_role_refused(self):
        with pytest.raises(GuardError, match="expected 'redis-current'"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[attachment("redis-new-1", role="redis-replacement")],
            )

    def test_non_redis_role_attacher_refused(self):
        with pytest.raises(GuardError, match="not a recognized Redis role"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[attachment("worker-1", role="app")],
            )

    def test_wrong_target_refused(self):
        with pytest.raises(GuardError, match="expected /data"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[
                    attachment("redis-1", role="redis-current", target="/wrong")
                ],
            )

    def test_missing_expected_volume_refused(self):
        with pytest.raises(GuardError, match="missing the expected Docker volume"):
            assess_redis_single_writer(
                phase="transition",
                volumes=["some_other_volume"],
                attachments=[],
            )

    def test_old_and_new_both_attached_refused(self):
        with pytest.raises(GuardError, match="old and new Redis both attached"):
            assess_redis_single_writer(
                phase="post-transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[
                    attachment("redis-old-1", role="redis-current"),
                    attachment("redis-new-1", role="redis-replacement"),
                ],
            )

    def test_unexpected_additional_redis_data_volume_refused(self):
        with pytest.raises(GuardError, match="unexpected volume"):
            assess_redis_single_writer(
                phase="pre-transition",
                volumes=VOLUMES_ANCHORED + ["stray_redis_data"],
                attachments=[
                    attachment(
                        "redis-stray",
                        volume="stray_redis_data",
                        role="redis-current",
                    )
                ],
            )

    def test_attachment_on_unknown_volume_refused(self):
        with pytest.raises(GuardError, match="unknown volume"):
            assess_redis_single_writer(
                phase="transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[attachment("redis-1", volume="ghost_volume")],
            )

    @pytest.mark.parametrize("phase", ["pre-flight", "", None, 42])
    def test_invalid_phase_refused(self, phase):
        with pytest.raises(GuardError, match="phase"):
            assess_redis_single_writer(
                phase=phase, volumes=VOLUMES_ANCHORED, attachments=[]
            )

    def test_malformed_attachment_refused(self):
        with pytest.raises(GuardError, match="non-blank"):
            assess_redis_single_writer(
                phase="transition",
                volumes=VOLUMES_ANCHORED,
                attachments=[{"container": "", "volume": ANCHORED_VOLUME}],
            )


PINNED_IMAGE = (
    "ghcr.io/tiny-robot-lab/orchestrator@sha256:"
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)


def allowed_operation(action: str) -> DockerOperation:
    if action == "pull":
        return DockerOperation(action=action, image=PINNED_IMAGE)
    if action in {"service-stop", "service-create", "service-up", "service-start"}:
        return DockerOperation(
            action=action, project=ANCHORED_PROJECT, service="orchestrator"
        )
    if action in {"compose-config", "compose-ps"}:
        return DockerOperation(action=action, project=ANCHORED_PROJECT)
    if action == "container-rm":
        return DockerOperation(
            action=action, project=ANCHORED_PROJECT, container="redis-old-1"
        )
    return DockerOperation(action=action)


class TestDockerCommandPolicy:
    @pytest.mark.parametrize(
        "action",
        [
            "pull",
            "inspect",
            "compose-config",
            "compose-ps",
            "service-stop",
            "service-create",
            "service-up",
            "service-start",
            "container-rm",
            "status-query",
        ],
    )
    def test_each_allowed_shape_passes(self, action):
        assessment = assess_docker_command(allowed_operation(action))
        assert isinstance(assessment, CommandPolicyAssessment)
        assert assessment.action == action

    def test_success_disclaims_execution_authority(self):
        assessment = assess_docker_command(allowed_operation("compose-ps"))
        assert "not prohibited" in assessment.reason
        assert "not execution authority" in assessment.authority_note
        assert "does not authorize" in assessment.authority_note
        assert "run it" not in assessment.reason.lower()

    @pytest.mark.parametrize(
        "action",
        [
            "compose-down",
            "volume-rm",
            "volume-prune",
            "system-prune-volumes",
            "volume-rename",
            "volume-copy",
            "volume-import",
            "volume-export",
        ],
    )
    def test_each_prohibited_destructive_action_refused(self, action):
        with pytest.raises(GuardError, match="permanently prohibited"):
            assess_docker_command(DockerOperation(action=action))

    def test_unknown_action_refused(self):
        with pytest.raises(GuardError, match="cannot classify"):
            assess_docker_command(DockerOperation(action="volume-magic"))

    def test_raw_string_refused_as_unclassifiable(self):
        with pytest.raises(GuardError, match="unclassifiable"):
            assess_docker_command("docker compose ps")

    def test_project_mismatch_refused(self):
        with pytest.raises(GuardError, match="differs from the governed project"):
            assess_docker_command(
                DockerOperation(action="compose-ps", project="other-project")
            )

    def test_missing_project_for_compose_action_refused(self):
        with pytest.raises(GuardError, match="requires the explicit governed project"):
            assess_docker_command(DockerOperation(action="service-stop", service="redis"))

    def test_remove_orphans_refused(self):
        with pytest.raises(GuardError, match="remove-orphans"):
            assess_docker_command(
                DockerOperation(
                    action="compose-ps", project=ANCHORED_PROJECT, remove_orphans=True
                )
            )

    def test_unpinned_pull_refused(self):
        with pytest.raises(GuardError, match="accepted digest"):
            assess_docker_command(DockerOperation(action="pull", image="redis:7.4.12"))

    def test_ungooverned_service_refused(self):
        with pytest.raises(GuardError, match="governed"):
            assess_docker_command(
                DockerOperation(
                    action="service-stop",
                    project=ANCHORED_PROJECT,
                    service="cloudflared",
                )
            )


APPROVED_SERVICES_ANCHORED = (
    "orchestrator",
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
)


def stopped_states(**overrides):
    states = {service: False for service in APPROVED_SERVICES_ANCHORED}
    states.update(overrides)
    return states


def assess_safety(app_states, **kwargs):
    params = {
        "maintenance_state": "mutation-permitted",
        "tunnel_ready": True,
        "replacement_redis_running_healthy": True,
    }
    params.update(kwargs)
    return assess_promotion_safety(
        replacement_app_states=app_states, **params
    )


class TestPromotionSafety:
    def test_exact_five_service_all_false_reaches_safe_abort(self):
        assessment = assess_safety(stopped_states())
        assert assessment.state == "safe-abort-ready"
        assert "mutation-permitted" in assessment.reason
        assert "no replacement application service" in assessment.reason

    @pytest.mark.parametrize("service", APPROVED_SERVICES_ANCHORED)
    def test_each_service_true_is_post_write(self, service):
        assessment = assess_safety(stopped_states(**{service: True}))
        assert assessment.state == "post-write-assumed"
        assert "first replacement application start" in assessment.reason
        assert service in assessment.reason

    @pytest.mark.parametrize("service", APPROVED_SERVICES_ANCHORED)
    def test_missing_service_refused(self, service):
        states = stopped_states()
        del states[service]
        with pytest.raises(GuardError, match="exactly the five"):
            assess_safety(states)

    def test_extra_service_refused(self):
        with pytest.raises(GuardError, match="exactly the five"):
            assess_safety({**stopped_states(), "cloudflared": False})

    def test_empty_mapping_refused(self):
        with pytest.raises(GuardError, match="exactly the five"):
            assess_safety({})

    @pytest.mark.parametrize("value", [[], (), set(), "orchestrator", None, 42])
    def test_non_mapping_inputs_refused(self, value):
        with pytest.raises(GuardError, match="must be a mapping"):
            assess_safety(value)

    @pytest.mark.parametrize("value", [0, 1, "false", None])
    def test_non_bool_state_values_refused(self, value):
        with pytest.raises(GuardError, match="actual bool"):
            assess_safety(stopped_states(orchestrator=value))

    def test_post_write_takes_precedence_over_unpermitted_maintenance(self):
        assessment = assess_safety(
            stopped_states(worker=True),
            maintenance_state="maintenance-active-verified",
        )
        assert assessment.state == "post-write-assumed"

    def test_post_write_takes_precedence_over_tunnel_not_ready(self):
        assessment = assess_safety(
            stopped_states(worker=True), tunnel_ready=False
        )
        assert assessment.state == "post-write-assumed"

    def test_post_write_takes_precedence_over_redis_not_healthy(self):
        assessment = assess_safety(
            stopped_states(worker=True), replacement_redis_running_healthy=False
        )
        assert assessment.state == "post-write-assumed"

    def test_post_write_takes_precedence_over_all_blockers(self):
        assessment = assess_safety(
            stopped_states(**{"research-agent-2": True}),
            maintenance_state="normal",
            tunnel_ready=False,
            replacement_redis_running_healthy=False,
        )
        assert assessment.state == "post-write-assumed"

    def test_wrong_maintenance_state_blocks(self):
        assessment = assess_safety(
            stopped_states(), maintenance_state="maintenance-active-verified"
        )
        assert assessment.state == "blocked"
        assert "maintenance state" in assessment.reason

    def test_tunnel_not_ready_blocks(self):
        assessment = assess_safety(stopped_states(), tunnel_ready=False)
        assert assessment.state == "blocked"
        assert "tunnel" in assessment.reason

    def test_redis_not_healthy_blocks(self):
        assessment = assess_safety(
            stopped_states(), replacement_redis_running_healthy=False
        )
        assert assessment.state == "blocked"
        assert "Redis" in assessment.reason

    def test_invalid_maintenance_state_fails_closed(self):
        with pytest.raises(GuardError, match="maintenance state"):
            assess_safety(stopped_states(), maintenance_state="deployed")

    def test_non_boolean_tunnel_evidence_refused(self):
        with pytest.raises(GuardError, match="boolean"):
            assess_safety(stopped_states(), tunnel_ready="yes")


class TestCrossContractEquivalence:
    """Cheap read-only equivalence checks against the authoritative sites.

    These tests import (never modify) the accepted 0A and runtime modules
    to prove the 0B neutral contract still matches them. Any drift must be
    resolved by a separately reviewed contract change, not by silent
    duplication.
    """

    def test_identity_set_matches_generator_and_entrypoint(self):
        from scripts.container.redis_secret_entrypoint import (
            REDIS_IDENTITIES as ENTRYPOINT_IDENTITIES,
        )
        from scripts.generate_redis_secrets import IDENTITIES as GENERATOR_IDENTITIES

        assert tuple(GENERATOR_IDENTITIES) == ANCHORED_IDENTITIES
        assert set(ENTRYPOINT_IDENTITIES) == set(ANCHORED_IDENTITIES)
        assert tuple(AUTHORITATIVE_REDIS_IDENTITIES) == ANCHORED_IDENTITIES

    def test_secret_leaves_match_0a_release_contract(self):
        from scripts.candidate_release import REDIS_SECRET_LEAVES

        assert dict(REDIS_SECRET_LEAVES) == EXPECTED_LEAVES_ANCHORED
        assert dict(EXPECTED_RESOLVED_SECRET_LEAVES) == EXPECTED_LEAVES_ANCHORED

    def test_compose_topology_matches_resolved_expectations(self):
        import yaml

        repo_root = Path(__file__).resolve().parents[1]
        document = yaml.safe_load((repo_root / "compose.yaml").read_text(encoding="utf-8"))
        assert document["name"] == ANCHORED_PROJECT
        assert set(document["volumes"]) == {"redis_data"}
        assert set(document["networks"]) == {"agent_net"}


class TestPullPolicyScope:
    def test_pull_success_claims_no_governance(self):
        assessment = assess_docker_command(allowed_operation("pull"))
        assert "govern" not in assessment.reason.lower()
        assert "govern" not in assessment.authority_note.lower()
        assert "authoriz" not in assessment.authority_note.lower().replace(
            "does not authorize", ""
        )


class TestOwnershipAssessmentFlag:
    def test_omitted_ownership_is_explicitly_unassessed(self, tmp_path):
        root = build_secret_root(tmp_path)
        assessment = assess_host_secret_root(root)
        assert assessment.ownership_assessed is False

    def test_supplied_ownership_is_explicitly_assessed(self, tmp_path):
        root = build_secret_root(tmp_path)
        leaf_stat = os.lstat(_generation_dir(root) / "orchestrator")
        assessment = assess_host_secret_root(
            root, expected_uid=leaf_stat.st_uid, expected_gid=leaf_stat.st_gid
        )
        assert assessment.ownership_assessed is True


class TestMetadataErrorHygiene:
    def test_invalid_json_carries_no_raw_content_or_chain(self, tmp_path):
        root = build_secret_root(tmp_path)
        marker = "SENTINEL-0B-metadata-marker"
        _rewrite_metadata(root, b'{"generation_id": "' + marker.encode() + b'"')
        with pytest.raises(GuardError) as excinfo:
            assess_host_secret_root(root)
        assert marker not in str(excinfo.value)
        assert excinfo.value.__cause__ is None
        assert excinfo.value.__context__ is None


# --- Stage 0 Work Package 0C: deployment-lock file lifecycle -----------------
#
# All fixtures live in ``tmp_path``. No real production path, no real
# identities, no secrets, and no root requirement: ownership checks use the
# current test process identity or synthetic assessment inputs.

import itertools as _itertools
import stat as _stat

from scripts.candidate_production_guards import (
    LOCK_HEARTBEAT_INTERVAL_SECONDS,
    LOCK_NON_AUTHORITY_NOTE,
    LOCK_STALE_AFTER_SECONDS,
    MAX_LOCK_DETAIL_CHARS,
    MAX_LOCK_FILE_BYTES,
    PRODUCTION_LOCK_CANONICAL_PATH,
    LockAcquisition,
    LockReadAssessment,
    LockUpdate,
    _canonical_lock_bytes,
    _fsync_parent_dir,
    _write_temp_lock_file,
    acquire_lock,
    build_lock_record,
    heartbeat_lock,
    mark_completed,
    mark_interrupted,
    read_lock,
    update_lock,
    utc_now_iso,
    validate_lifecycle_lock_record,
    validate_lock_detail,
    validate_lock_holder,
    validate_lock_id,
    validate_lock_timestamp,
)

SYNTH_LOCK_CANDIDATE = "20990101-SYNTH-LOCK-r90001"
SYNTH_LOCK_CANDIDATE_2 = "20990102-SYNTH-LOCK-r90002"
SYNTH_LOCK_MANIFEST = "a" * 64
SYNTH_LOCK_MANIFEST_2 = "b" * 64
SYNTH_HOLDER = "tom-operator@synth-host:op-001"
SYNTH_HOLDER_2 = "tom-operator@synth-host:op-002"
T0 = "2026-12-08T12:00:00Z"
T1 = "2026-12-08T12:05:00Z"
T2 = "2026-12-08T13:00:00Z"
T3 = "2026-12-08T14:00:01Z"


def make_lock_record(**overrides):
    record = {
        "schema_version": 1,
        "lock_id": "op-001",
        "candidate_id": SYNTH_LOCK_CANDIDATE,
        "manifest_sha256": SYNTH_LOCK_MANIFEST,
        "holder": SYNTH_HOLDER,
        "status": "active",
        "acquired_at": T0,
        "updated_at": T0,
        "detail": "synthetic stage review",
    }
    record.update(overrides)
    return record


def acquire_synth_lock(tmp_path, **overrides):
    record = validate_lifecycle_lock_record(make_lock_record(**overrides))
    path = tmp_path / "production-lock.json"
    acquire_lock(path, record)
    return path, record


def read_synth_lock(path, **overrides):
    params = {
        "now": T0,
        "requested_candidate_id": SYNTH_LOCK_CANDIDATE,
        "requested_manifest_sha256": SYNTH_LOCK_MANIFEST,
    }
    params.update(overrides)
    return read_lock(path, **params)


def update_identity_kwargs(record):
    return {
        "expected_lock_id": record["lock_id"],
        "expected_candidate_id": record["candidate_id"],
        "expected_manifest_sha256": record["manifest_sha256"],
        "expected_holder": record["holder"],
        "expected_updated_at": record["updated_at"],
    }


class TestLockAcquisition:
    def test_happy_path_exclusive_acquisition(self, tmp_path):
        path = tmp_path / "production-lock.json"
        acquisition = acquire_lock(path, make_lock_record())
        assert isinstance(acquisition, LockAcquisition)
        assert acquisition.lock_id == "op-001"
        assert acquisition.status == "active"
        assert path.exists()

    def test_exact_canonical_json(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        record = make_lock_record()
        expected = _canonical_lock_bytes(
            validate_lifecycle_lock_record(record)
        )
        assert path.read_bytes() == expected

    def test_mode_exactly_0600(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        assert _stat.S_IMODE(os.lstat(path).st_mode) == 0o600

    def test_ownership_assessed_true_when_ids_match(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        file_stat = os.lstat(path)
        acquisition_path = tmp_path / "owned-lock.json"
        acquisition = acquire_lock(
            acquisition_path,
            make_lock_record(lock_id="op-002"),
            expected_uid=file_stat.st_uid,
            expected_gid=file_stat.st_gid,
        )
        assert acquisition.ownership_assessed is True

    def test_ownership_assessed_false_when_both_omitted(self, tmp_path):
        acquisition = acquire_lock(
            tmp_path / "production-lock.json", make_lock_record()
        )
        assert acquisition.ownership_assessed is False
        assert "insufficient for production" in acquisition.detail

    def test_only_uid_supplied_refuses(self, tmp_path):
        with pytest.raises(GuardError, match="both expected uid and gid"):
            acquire_lock(
                tmp_path / "production-lock.json",
                make_lock_record(),
                expected_uid=0,
            )

    def test_only_gid_supplied_refuses(self, tmp_path):
        with pytest.raises(GuardError, match="both expected uid and gid"):
            acquire_lock(
                tmp_path / "production-lock.json",
                make_lock_record(),
                expected_gid=0,
            )

    def test_ownership_mismatch_refuses(self, tmp_path):
        with pytest.raises(GuardError, match="mismatch"):
            acquire_lock(
                tmp_path / "production-lock.json",
                make_lock_record(),
                expected_uid=2**30,
                expected_gid=2**30,
            )

    def test_parent_missing_refuses(self, tmp_path):
        with pytest.raises(GuardError, match="parent directory does not exist"):
            acquire_lock(tmp_path / "no-such-dir" / "lock.json", make_lock_record())

    def test_parent_symlink_refuses(self, tmp_path):
        real = tmp_path / "real-parent"
        real.mkdir()
        link = tmp_path / "link-parent"
        os.symlink(str(real), link)
        with pytest.raises(GuardError, match="must not be a symlink"):
            acquire_lock(link / "lock.json", make_lock_record())

    def test_existing_regular_lock_refuses(self, tmp_path):
        acquire_synth_lock(tmp_path)
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(tmp_path / "production-lock.json", make_lock_record())

    def test_existing_symlink_refuses_without_following(self, tmp_path):
        _, record = acquire_synth_lock(tmp_path)
        assert record["lock_id"] == "op-001"
        other = tmp_path / "other-lock.json"
        other_record = make_lock_record(lock_id="op-777")
        acquire_lock(other, other_record)
        before = other.read_bytes()
        link = tmp_path / "link-lock.json"
        os.symlink(str(other), link)
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(link, make_lock_record(lock_id="op-888"))
        assert other.read_bytes() == before

    def test_existing_directory_refuses(self, tmp_path):
        occupied = tmp_path / "production-lock.json"
        occupied.mkdir()
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(occupied, make_lock_record())

    def test_two_acquisitions_exactly_one_succeeds(self, tmp_path):
        path = tmp_path / "production-lock.json"
        acquire_lock(path, make_lock_record(lock_id="op-001"))
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(path, make_lock_record(lock_id="op-002"))
        assert validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )["lock_id"] == "op-001"

    def test_partial_failure_preserves_evidence(self, tmp_path):
        path = tmp_path / "production-lock.json"
        with pytest.raises(GuardError, match="mismatch"):
            acquire_lock(
                path,
                make_lock_record(),
                expected_uid=2**30,
                expected_gid=2**30,
            )
        assert path.exists()
        preserved = path.read_bytes()
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(path, make_lock_record())
        assert path.read_bytes() == preserved

    def test_parent_fsync_helper_exercised(self, tmp_path):
        _fsync_parent_dir(str(tmp_path))
        acquire_synth_lock(tmp_path)
        _fsync_parent_dir(str(tmp_path))


class TestLifecycleRecordValidation:
    def test_lifecycle_required_fields_exact(self):
        record = validate_lifecycle_lock_record(make_lock_record())
        assert set(record) == {
            "schema_version",
            "lock_id",
            "candidate_id",
            "manifest_sha256",
            "holder",
            "status",
            "acquired_at",
            "updated_at",
            "detail",
        }

    @pytest.mark.parametrize(
        "key",
        [
            "schema_version",
            "lock_id",
            "candidate_id",
            "manifest_sha256",
            "holder",
            "status",
            "acquired_at",
            "updated_at",
            "detail",
        ],
    )
    def test_each_missing_lifecycle_field_refused(self, key):
        record = make_lock_record()
        del record[key]
        with pytest.raises(GuardError, match="missing fields"):
            validate_lifecycle_lock_record(record)

    @pytest.mark.parametrize(
        "lock_id",
        [
            "",
            "   ",
            "OP-001",
            "-op-001",
            "op-001-",
            "op_001",
            "op 001",
            "op/001",
            "../x",
            "op\n001",
            "a" * 65,
        ],
    )
    def test_bad_lock_id_refused(self, lock_id):
        with pytest.raises(GuardError, match="lock_id"):
            validate_lock_id(lock_id)
        with pytest.raises(GuardError):
            validate_lifecycle_lock_record(make_lock_record(lock_id=lock_id))

    def test_good_lock_id_accepted(self):
        assert validate_lock_id("op-001") == "op-001"
        assert validate_lock_id("a") == "a"

    @pytest.mark.parametrize(
        "holder",
        [
            "",
            "   ",
            "operator-only",
            "op@host",
            "@host:op-001",
            "op@:op-001",
            "op@host:",
            "op@host:op:extra",
            "op@@host:op-001",
            "op@ho st:op-001",
            "op@host:op 001",
            "op\n@host:op-001",
            "../x@host:op-001",
            "op/ho@st:op-001",
            "o" * 65 + "@host:op-001",
            "op@" + "h" * 65 + ":op-001",
            "op@host:" + "p" * 65,
        ],
    )
    def test_bad_holder_refused(self, holder):
        with pytest.raises(GuardError, match="holder"):
            validate_lock_holder(holder)
        with pytest.raises(GuardError):
            validate_lifecycle_lock_record(make_lock_record(holder=holder))

    def test_good_holder_accepted(self):
        assert validate_lock_holder(SYNTH_HOLDER) == SYNTH_HOLDER

    @pytest.mark.parametrize(
        "detail",
        ["line one\nline two", "tab\there", "bell\x07here"],
    )
    def test_newline_control_detail_refused(self, detail):
        with pytest.raises(GuardError):
            validate_lock_detail(detail)
        with pytest.raises(GuardError):
            validate_lifecycle_lock_record(make_lock_record(detail=detail))

    def test_oversized_detail_refused(self):
        with pytest.raises(GuardError, match="at most"):
            validate_lock_detail("x" * (MAX_LOCK_DETAIL_CHARS + 1))
        assert validate_lock_detail("x" * MAX_LOCK_DETAIL_CHARS) == (
            "x" * MAX_LOCK_DETAIL_CHARS
        )

    @pytest.mark.parametrize(
        "timestamp",
        [
            "2026-12-08 12:00:00+00:00",
            "2026-12-08T12:00:00+00:00",
            "2026-12-08T12:00:00.000Z",
            "2026-12-08T12:00:00z",
            "2026-12-08",
            "2026-13-08T12:00:00Z",
            "not-a-timestamp",
        ],
    )
    def test_non_canonical_timestamp_refused(self, timestamp):
        with pytest.raises(GuardError, match="canonical UTC|not a valid calendar"):
            validate_lock_timestamp(timestamp, field_name="updated_at")

    def test_naive_timestamp_refused(self):
        with pytest.raises(GuardError, match="canonical UTC"):
            validate_lock_timestamp("2026-12-08T12:00:00", field_name="acquired_at")
        with pytest.raises(GuardError):
            validate_lifecycle_lock_record(
                make_lock_record(acquired_at="2026-12-08T12:00:00")
            )

    def test_updated_before_acquired_refused(self):
        with pytest.raises(GuardError, match="must not precede"):
            validate_lifecycle_lock_record(
                make_lock_record(acquired_at=T1, updated_at=T0)
            )

    def test_unknown_fields_refused(self):
        record = make_lock_record(extra="synthetic")
        with pytest.raises(GuardError, match="unexpected fields"):
            validate_lifecycle_lock_record(record)

    def test_build_lock_record_creates_deterministic_active(self):
        first = build_lock_record(
            lock_id="op-010",
            candidate_id=SYNTH_LOCK_CANDIDATE,
            manifest_sha256=SYNTH_LOCK_MANIFEST,
            holder=SYNTH_HOLDER,
            acquired_at=T0,
            updated_at=T0,
            detail="synthetic stage review",
        )
        second = build_lock_record(
            lock_id="op-010",
            candidate_id=SYNTH_LOCK_CANDIDATE,
            manifest_sha256=SYNTH_LOCK_MANIFEST,
            holder=SYNTH_HOLDER,
            acquired_at=T0,
            updated_at=T0,
            detail="synthetic stage review",
        )
        assert first == second
        assert first["status"] == "active"
        assert set(first) == {
            "schema_version",
            "lock_id",
            "candidate_id",
            "manifest_sha256",
            "holder",
            "status",
            "acquired_at",
            "updated_at",
            "detail",
        }

    def test_lower_level_contract_still_accepts_partial_records(self):
        from scripts.candidate_production_guards import validate_production_lock

        partial = {
            "schema_version": 1,
            "lock_id": "synth-lock-1",
            "candidate_id": SYNTH_LOCK_CANDIDATE,
            "manifest_sha256": SYNTH_LOCK_MANIFEST,
            "holder": "synth-operator",
            "status": "active",
        }
        assert validate_production_lock(partial)["lock_id"] == "synth-lock-1"
        with pytest.raises(GuardError, match="missing fields"):
            validate_lifecycle_lock_record(partial)


def write_raw_lock_bytes(path, payload: bytes) -> None:
    with open(path, "xb") as stream:
        stream.write(payload)
    os.chmod(path, 0o600)


class TestLockReadClassification:
    def test_happy_path_active_read(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        assessment = read_synth_lock(path)
        assert isinstance(assessment, LockReadAssessment)
        assert assessment.state == "active"
        assert assessment.status == "active"
        assert assessment.heartbeat_age_seconds == 0
        assert assessment.lock_id == "op-001"

    def test_oversized_file_refused(self, tmp_path):
        path = tmp_path / "production-lock.json"
        write_raw_lock_bytes(path, b"x" * (MAX_LOCK_FILE_BYTES + 1))
        with pytest.raises(GuardError, match="exceeds the accepted bound"):
            read_synth_lock(path)

    def test_malformed_json_refused_without_raw_disclosure(self, tmp_path):
        path = tmp_path / "production-lock.json"
        marker = b"SENTINEL-0C-malformed-lock-marker"
        write_raw_lock_bytes(path, b'{"broken": "' + marker + b'"')
        with pytest.raises(GuardError) as excinfo:
            read_synth_lock(path)
        assert marker.decode("ascii") not in str(excinfo.value)

    def test_symlink_object_refused(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        link = tmp_path / "link-lock.json"
        os.symlink(str(path), link)
        with pytest.raises(GuardError, match="must not be a symlink"):
            read_synth_lock(link)

    def test_non_regular_object_refused(self, tmp_path):
        with pytest.raises(GuardError, match="not a regular file"):
            read_synth_lock(tmp_path)

    def test_fresh_heartbeat_classified_active(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        assessment = read_synth_lock(path, now=T0)
        assert assessment.state == "active"
        assert assessment.heartbeat_age_seconds == 0

    def test_stale_heartbeat_classified_review_required(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        assessment = read_synth_lock(path, now=T3)
        assert assessment.state == "stale-requires-review"
        assert assessment.heartbeat_age_seconds > LOCK_STALE_AFTER_SECONDS
        assert path.exists()

    def test_interrupted_classified_review_required(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        mark_interrupted(path, **update_identity_kwargs(record), now=T1)
        assessment = read_synth_lock(path, now=T1)
        assert assessment.state == "stale-requires-review"
        assert assessment.status == "interrupted"

    def test_completed_identical_classified(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        mark_completed(path, **update_identity_kwargs(record), now=T1)
        assessment = read_synth_lock(path, now=T1)
        assert assessment.state == "completed-identical"
        assert assessment.status == "completed"

    def test_conflicting_candidate_or_manifest(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        assessment = read_synth_lock(
            path,
            requested_candidate_id=SYNTH_LOCK_CANDIDATE_2,
            requested_manifest_sha256=SYNTH_LOCK_MANIFEST_2,
        )
        assert assessment.state == "conflicting"

    def test_released_semantically_free_but_path_stays_occupied(self, tmp_path):
        path = tmp_path / "production-lock.json"
        released = validate_lifecycle_lock_record(
            make_lock_record(status="released")
        )
        write_raw_lock_bytes(path, _canonical_lock_bytes(released))
        assessment = read_synth_lock(path)
        assert assessment.state == "free"
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(path, make_lock_record(lock_id="op-002"))
        assert path.read_bytes() == _canonical_lock_bytes(released)


class TestLockUpdate:
    def test_heartbeat_active_to_active(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        updated = heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert isinstance(updated, LockUpdate)
        assert updated.previous_status == "active"
        assert updated.status == "active"
        assert updated.previous_updated_at == T0
        assert updated.updated_at == T1

    def test_active_to_completed(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        updated = mark_completed(
            path, **update_identity_kwargs(record), now=T1,
            new_detail="synthetic operation success",
        )
        assert updated.status == "completed"
        assert updated.updated_at == T1
        persisted = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        assert persisted["status"] == "completed"

    def test_active_to_interrupted(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        updated = mark_interrupted(path, **update_identity_kwargs(record), now=T1)
        assert updated.status == "interrupted"

    def test_interrupted_to_interrupted_refresh_permitted(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        first = mark_interrupted(path, **update_identity_kwargs(record), now=T1)
        second_kwargs = update_identity_kwargs(
            validate_lifecycle_lock_record(
                json.loads(path.read_bytes().decode("utf-8"))
            )
        )
        second = update_lock(
            path, **second_kwargs, new_status="interrupted", now=T2,
            new_detail="synthetic reviewed refresh",
        )
        assert second.previous_status == "interrupted"
        assert second.status == "interrupted"
        assert first.updated_at == T1
        assert second.updated_at == T2

    def test_completed_to_active_refused(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        mark_completed(path, **update_identity_kwargs(record), now=T1)
        completed = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        with pytest.raises(GuardError, match="refuses transition"):
            heartbeat_lock(path, **update_identity_kwargs(completed), now=T2)

    def test_interrupted_to_active_refused(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        mark_interrupted(path, **update_identity_kwargs(record), now=T1)
        interrupted = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        with pytest.raises(GuardError, match="refuses transition"):
            heartbeat_lock(path, **update_identity_kwargs(interrupted), now=T2)

    def test_completed_to_interrupted_refused(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        mark_completed(path, **update_identity_kwargs(record), now=T1)
        completed = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        with pytest.raises(GuardError, match="refuses transition"):
            mark_interrupted(path, **update_identity_kwargs(completed), now=T2)

    @pytest.mark.parametrize("field", ["candidate_id", "manifest_sha256"])
    def test_identity_field_change_refused(self, tmp_path, field):
        path, record = acquire_synth_lock(tmp_path)
        kwargs = update_identity_kwargs(record)
        kwargs["expected_" + field] = (
            SYNTH_LOCK_CANDIDATE_2 if field == "candidate_id"
            else SYNTH_LOCK_MANIFEST_2
        )
        with pytest.raises(GuardError, match="identity fields are immutable"):
            heartbeat_lock(path, **kwargs, now=T1)

    def test_holder_change_refused(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        kwargs = update_identity_kwargs(record)
        kwargs["expected_holder"] = SYNTH_HOLDER_2
        with pytest.raises(GuardError, match="identity fields are immutable"):
            heartbeat_lock(path, **kwargs, now=T1)

    def test_lock_id_change_refused(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        kwargs = update_identity_kwargs(record)
        kwargs["expected_lock_id"] = "op-999"
        with pytest.raises(GuardError, match="identity fields are immutable"):
            heartbeat_lock(path, **kwargs, now=T1)

    def test_acquired_at_never_changes(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path, acquired_at=T0, updated_at=T0)
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        heartbeat_lock(
            path,
            **update_identity_kwargs(
                validate_lifecycle_lock_record(
                    json.loads(path.read_bytes().decode("utf-8"))
                )
            ),
            now=T2,
        )
        persisted = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        assert persisted["acquired_at"] == T0

    @pytest.mark.parametrize("now", [T0, "2026-12-08T11:59:59Z"])
    def test_updated_at_must_move_strictly_forward(self, tmp_path, now):
        path, record = acquire_synth_lock(tmp_path)
        with pytest.raises(GuardError, match="strictly forward"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=now)

    def test_stale_expected_revision_refused(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        with pytest.raises(GuardError, match="stale expected revision"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T2)

    def test_stale_sequential_revision_refused_after_intervening_update(
        self, tmp_path
    ):
        path, record = acquire_synth_lock(tmp_path)
        revision_a = dict(update_identity_kwargs(record))
        revision_b = dict(update_identity_kwargs(record))
        heartbeat_lock(path, **revision_b, now=T1)
        with pytest.raises(GuardError, match="stale expected revision"):
            heartbeat_lock(path, **revision_a, now=T2)
        persisted = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        assert persisted["updated_at"] == T1

    def test_canonical_path_never_disappears_on_update(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        assert path.exists()
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert path.exists()
        assert read_synth_lock(path, now=T1).status == "active"

    def test_update_preserves_mode(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert _stat.S_IMODE(os.lstat(path).st_mode) == 0o600

    def test_update_ownership_mismatch_refuses(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()
        with pytest.raises(GuardError, match="mismatch"):
            heartbeat_lock(
                path, **update_identity_kwargs(record), now=T1,
                expected_uid=2**30, expected_gid=2**30,
            )
        assert path.read_bytes() == before

    def test_temp_file_is_same_directory_and_private(self, tmp_path):
        temp_path = _write_temp_lock_file(str(tmp_path), "production-lock.json", b"{}")
        try:
            assert Path(temp_path).parent == tmp_path
            assert not os.path.islink(temp_path)
            assert _stat.S_IMODE(os.lstat(temp_path).st_mode) == 0o600
        finally:
            os.unlink(temp_path)

    def test_no_temp_files_remain_after_successful_update(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_failed_update_preserves_canonical_file(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        before = path.read_bytes()
        with pytest.raises(GuardError, match="stale expected revision"):
            update_lock(
                path, **update_identity_kwargs(record), new_status="completed",
                now=T2,
            )
        assert path.read_bytes() == before
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_no_non_atomic_truncate_path_in_source(self):
        source = (
            Path(__file__).resolve().parents[1]
            / "scripts"
            / "candidate_production_guards.py"
        ).read_text(encoding="utf-8")
        assert "O_TRUNC" not in source
        assert "O_APPEND" not in source
        assert "os.replace" in source


class TestHeartbeatPolicy:
    def test_interval_exactly_300(self):
        assert LOCK_HEARTBEAT_INTERVAL_SECONDS == 300

    def test_stale_threshold_exactly_3600(self):
        assert LOCK_STALE_AFTER_SECONDS == 3600

    def test_heartbeat_does_not_run_autonomously(self):
        source = (
            Path(__file__).resolve().parents[1]
            / "scripts"
            / "candidate_production_guards.py"
        ).read_text(encoding="utf-8")
        for token in ("threading", "asyncio", "time.sleep", "Timer"):
            assert token not in source, token

    def test_heartbeat_result_disclaims_authority(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        updated = heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert "not candidate acceptance" in updated.detail
        assert "not production authorization" in updated.detail
        assert "not permission to mutate" in updated.detail
        assert "not production sign-off" in updated.detail


class TestLockNonAuthority:
    def test_acquisition_disclaims_authority(self, tmp_path):
        acquisition = acquire_lock(
            tmp_path / "production-lock.json", make_lock_record()
        )
        assert "not candidate acceptance" in acquisition.detail
        assert "not production authorization" in acquisition.detail
        assert "not permission to mutate" in acquisition.detail
        assert "not production sign-off" in acquisition.detail
        assert LOCK_NON_AUTHORITY_NOTE in acquisition.detail

    def test_completion_disclaims_authority(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        updated = mark_completed(path, **update_identity_kwargs(record), now=T1)
        assert "not candidate acceptance" in updated.detail
        assert "not production authorization" in updated.detail
        assert "not permission to mutate" in updated.detail
        assert "not production sign-off" in updated.detail

    def test_no_lock_operation_calls_maintenance_or_mutation(self):
        import inspect

        import scripts.candidate_production_guards as guards

        lifecycle_functions = (
            guards.acquire_lock,
            guards.read_lock,
            guards.update_lock,
            guards.heartbeat_lock,
            guards.mark_completed,
            guards.mark_interrupted,
        )
        for function in lifecycle_functions:
            source = inspect.getsource(function)
            for token in (
                "maintenance_permits_mutation",
                "require_mutation_permitted",
                "validate_maintenance_transition",
                "refuse_production_mutation",
                "assess_promotion_safety",
            ):
                assert token not in source, (function.__name__, token)


class TestNoAutomaticCleanup:
    def test_completed_evidence_retained(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        mark_completed(path, **update_identity_kwargs(record), now=T1)
        assert path.exists()
        assert read_synth_lock(path, now=T1).status == "completed"

    def test_interrupted_evidence_retained(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        mark_interrupted(path, **update_identity_kwargs(record), now=T1)
        assert path.exists()
        assert read_synth_lock(path, now=T1).status == "interrupted"

    def test_stale_evidence_retained(self, tmp_path):
        path, _ = acquire_synth_lock(tmp_path)
        assessment = read_synth_lock(path, now=T3)
        assert assessment.state == "stale-requires-review"
        assert path.exists()

    def test_canonical_production_path_constant_documented(self):
        assert PRODUCTION_LOCK_CANONICAL_PATH == (
            "/opt/tiny-agent-lab/operations/production-lock.json"
        )

    def test_utc_now_helper_produces_canonical_form(self):
        assert validate_lock_timestamp(utc_now_iso()) is not None


class TestSingleUpdaterContract:
    """v1 requires exactly one updater process; revision checks are best-effort."""

    def test_single_updater_and_non_cas_wording_pinned(self):
        import scripts.candidate_production_guards as guards

        assert "exactly one updater process" in guards.update_lock.__doc__
        assert "concurrent updater processes are prohibited" in (
            guards.update_lock.__doc__
        )
        assert "best-effort" in guards.update_lock.__doc__
        assert "not atomic interprocess" in guards.update_lock.__doc__
        assert "compare-and-swap" in guards.update_lock.__doc__
        assert "last-window race" in guards.update_lock.__doc__

    def test_no_guaranteed_prevention_claim_in_source(self):
        source = (
            Path(__file__).resolve().parents[1]
            / "scripts"
            / "candidate_production_guards.py"
        ).read_text(encoding="utf-8")
        for token in (
            "guaranteed lost-update",
            "guaranteed persistence",
            "prevents concurrent",
            "prevention of concurrent",
            "eliminates all",
            "elimination of all",
            "complete failure coverage",
            "crash consistency",
        ):
            assert token not in source, token

    def test_sequential_stale_revision_still_refused(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        with pytest.raises(GuardError, match="stale expected revision"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T2)


class TestAncestorSymlinkPolicy:
    def test_direct_parent_symlink_refused(self, tmp_path):
        real = tmp_path / "real-parent"
        real.mkdir()
        link = tmp_path / "link-parent"
        os.symlink(str(real), link)
        with pytest.raises(GuardError, match="must not be a symlink"):
            acquire_lock(link / "lock.json", make_lock_record())

    def test_grandparent_ancestor_symlink_refused(self, tmp_path):
        real = tmp_path / "real-target"
        real.mkdir()
        mid = tmp_path / "mid"
        mid.mkdir()
        link = mid / "link"
        os.symlink(str(real), link)
        with pytest.raises(GuardError, match="ancestor.*symlink"):
            acquire_lock(link / "deep" / "lock.json", make_lock_record())

    def test_non_directory_ancestor_refused(self, tmp_path):
        mid = tmp_path / "mid"
        mid.mkdir()
        blocker = mid / "blocker"
        blocker.write_bytes(b"synthetic")
        with pytest.raises(GuardError, match="ancestor.*not a directory"):
            acquire_lock(blocker / "lock.json", make_lock_record())

    def test_missing_parent_still_reports_missing(self, tmp_path):
        with pytest.raises(GuardError, match="parent directory does not exist"):
            acquire_lock(
                tmp_path / "no-such-dir" / "lock.json", make_lock_record()
            )

    def test_resolved_platform_prefix_not_rejected(self, tmp_path):
        path, record = acquire_synth_lock(tmp_path)
        assert read_synth_lock(path).lock_id == record["lock_id"]


class TestMalformedOccupancy:
    @pytest.mark.parametrize(
        "payload",
        [
            b'{"broken": "synthetic-malformed',
            b"",
            b'{"schema_version": 1, "lock_id":',
            b"x" * (MAX_LOCK_FILE_BYTES + 1),
        ],
    )
    def test_malformed_occupied_path_refuses_without_parsing(
        self, tmp_path, payload
    ):
        path = tmp_path / "production-lock.json"
        write_raw_lock_bytes(path, payload)
        before = path.read_bytes()
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(path, make_lock_record(lock_id="op-002"))
        assert path.read_bytes() == before

    def test_released_occupied_path_refuses_despite_semantic_free(
        self, tmp_path
    ):
        path = tmp_path / "production-lock.json"
        released = validate_lifecycle_lock_record(
            make_lock_record(status="released")
        )
        write_raw_lock_bytes(path, _canonical_lock_bytes(released))
        with pytest.raises(GuardError, match="already exists"):
            acquire_lock(path, make_lock_record(lock_id="op-002"))
        assert path.read_bytes() == _canonical_lock_bytes(released)


def _expected_canonical_bytes():
    return _canonical_lock_bytes(
        validate_lifecycle_lock_record(make_lock_record())
    )


class TestAcquisitionFailureInjection:
    def test_open_failure_before_creation_creates_nothing(
        self, tmp_path, monkeypatch
    ):
        import scripts.candidate_production_guards as guards

        path = tmp_path / "production-lock.json"
        real_open = os.open

        def failing_open(file, flags, *args, **kwargs):
            if str(file) == str(path):
                raise OSError("synthetic open failure")
            return real_open(file, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", failing_open)
        with pytest.raises(GuardError, match="could not be created"):
            guards.acquire_lock(path, make_lock_record())
        assert not os.path.lexists(path)

    def test_short_writes_complete_fully(self, tmp_path, monkeypatch):
        real_write = os.write
        monkeypatch.setattr(
            os, "write", lambda fd, data: real_write(fd, data[:1])
        )
        path = tmp_path / "production-lock.json"
        acquire_lock(path, make_lock_record())
        assert path.read_bytes() == _expected_canonical_bytes()

    def test_zero_write_fails_closed_immediately(self, tmp_path, monkeypatch):
        monkeypatch.setattr(os, "write", lambda fd, data: 0)
        path = tmp_path / "production-lock.json"
        with pytest.raises(GuardError) as excinfo:
            acquire_lock(path, make_lock_record())
        assert "failed after creation" in str(excinfo.value)
        assert "op-001" not in str(excinfo.value)
        assert os.path.lexists(path)
        assert path.stat().st_size == 0
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_write_failure_after_partial_bytes_preserved(
        self, tmp_path, monkeypatch
    ):
        real_write = os.write
        calls = {"count": 0}

        def flaky_write(fd, data):
            calls["count"] += 1
            if calls["count"] == 1:
                return real_write(fd, data[:2])
            raise OSError("synthetic write failure")

        monkeypatch.setattr(os, "write", flaky_write)
        path = tmp_path / "production-lock.json"
        with pytest.raises(GuardError, match="failed after creation"):
            acquire_lock(path, make_lock_record())
        content = path.read_bytes()
        assert 0 < len(content) < len(_expected_canonical_bytes())
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_file_fsync_failure_preserves_evidence(
        self, tmp_path, monkeypatch
    ):
        real_fsync = os.fsync
        calls = {"count": 0}

        def flaky_fsync(fd):
            calls["count"] += 1
            if calls["count"] == 1:
                raise OSError("synthetic file fsync failure")
            return real_fsync(fd)

        monkeypatch.setattr(os, "fsync", flaky_fsync)
        path = tmp_path / "production-lock.json"
        with pytest.raises(GuardError, match="failed after creation"):
            acquire_lock(path, make_lock_record())
        assert path.read_bytes() == _expected_canonical_bytes()

    def test_parent_fsync_failure_preserves_evidence(
        self, tmp_path, monkeypatch
    ):
        real_fsync = os.fsync
        calls = {"count": 0}

        def flaky_fsync(fd):
            calls["count"] += 1
            if calls["count"] <= 1:
                return real_fsync(fd)
            raise OSError("synthetic parent fsync failure")

        monkeypatch.setattr(os, "fsync", flaky_fsync)
        path = tmp_path / "production-lock.json"
        with pytest.raises(GuardError, match="parent directory fsync failed"):
            acquire_lock(path, make_lock_record())
        assert path.read_bytes() == _expected_canonical_bytes()

    def test_post_create_verification_failure_preserves_evidence(
        self, tmp_path, monkeypatch
    ):
        import scripts.candidate_production_guards as guards

        def failing_verify(path_text, file_stat):
            raise guards.GuardError("synthetic verification failure")

        monkeypatch.setattr(
            guards, "_check_lock_file_type_and_mode", failing_verify
        )
        path = tmp_path / "production-lock.json"
        with pytest.raises(GuardError, match="preserved for human review"):
            guards.acquire_lock(path, make_lock_record())
        assert path.read_bytes() == _expected_canonical_bytes()


class TestUpdateFailureInjection:
    def test_temp_creation_collision_refuses_without_truncation(
        self, tmp_path, monkeypatch
    ):
        import scripts.candidate_production_guards as guards

        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()
        monkeypatch.setattr(
            guards, "_LOCK_TEMP_COUNTER", _itertools.count(7)
        )
        staged = tmp_path / f".production-lock.json.tmp.{os.getpid()}.7"
        staged.write_bytes(b"synthetic-preexisting-temp")
        with pytest.raises(GuardError, match="staging failed"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert staged.read_bytes() == b"synthetic-preexisting-temp"
        assert path.read_bytes() == before

    def test_symlink_temp_path_never_followed(self, tmp_path, monkeypatch):
        import scripts.candidate_production_guards as guards

        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()
        victim = tmp_path / "victim.txt"
        victim.write_bytes(b"synthetic-victim")
        monkeypatch.setattr(
            guards, "_LOCK_TEMP_COUNTER", _itertools.count(9)
        )
        link = tmp_path / f".production-lock.json.tmp.{os.getpid()}.9"
        os.symlink(str(victim), link)
        with pytest.raises(GuardError, match="staging failed"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert victim.read_bytes() == b"synthetic-victim"
        assert os.path.islink(link)
        assert path.read_bytes() == before

    def test_temp_write_failure_leaves_canonical_untouched(
        self, tmp_path, monkeypatch
    ):
        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()

        def failing_write(fd, data):
            raise OSError("synthetic temp write failure")

        monkeypatch.setattr(os, "write", failing_write)
        with pytest.raises(GuardError, match="canonical evidence untouched"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert path.read_bytes() == before
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_temp_fsync_failure_leaves_canonical_untouched(
        self, tmp_path, monkeypatch
    ):
        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()

        def failing_fsync(fd):
            raise OSError("synthetic temp fsync failure")

        monkeypatch.setattr(os, "fsync", failing_fsync)
        with pytest.raises(GuardError, match="canonical evidence untouched"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert path.read_bytes() == before
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_zero_write_in_temp_staging_fails_closed(
        self, tmp_path, monkeypatch
    ):
        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()
        monkeypatch.setattr(os, "write", lambda fd, data: 0)
        with pytest.raises(GuardError, match="canonical evidence untouched"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert path.read_bytes() == before
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_reconfirm_mismatch_preserves_newer_canonical(
        self, tmp_path, monkeypatch
    ):
        import scripts.candidate_production_guards as guards

        path, record = acquire_synth_lock(tmp_path)
        heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        newer = path.read_bytes()
        real_reader = guards._read_exact_lock_payload
        calls = {"count": 0}

        def tampering_reader(path_text, *, max_bytes):
            calls["count"] += 1
            payload, file_stat = real_reader(path_text, max_bytes=max_bytes)
            if calls["count"] == 2:
                document = json.loads(payload.decode("utf-8"))
                document["updated_at"] = T0
                return _canonical_lock_bytes(document), file_stat
            return payload, file_stat

        monkeypatch.setattr(
            guards, "_read_exact_lock_payload", tampering_reader
        )
        current = validate_lifecycle_lock_record(
            json.loads(newer.decode("utf-8"))
        )
        with pytest.raises(GuardError, match="concurrent modification"):
            heartbeat_lock(path, **update_identity_kwargs(current), now=T2)
        assert path.read_bytes() == newer
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_replace_failure_preserves_canonical_and_cleans_temp(
        self, tmp_path, monkeypatch
    ):
        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()

        def failing_replace(source, destination):
            raise OSError("synthetic replace failure")

        monkeypatch.setattr(os, "replace", failing_replace)
        with pytest.raises(GuardError, match="atomic replacement failed"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert path.read_bytes() == before
        assert sorted(child.name for child in tmp_path.iterdir()) == [
            "production-lock.json"
        ]

    def test_temp_cleanup_failure_does_not_hide_primary(
        self, tmp_path, monkeypatch
    ):
        path, record = acquire_synth_lock(tmp_path)
        before = path.read_bytes()
        real_unlink = os.unlink

        def failing_unlink(target):
            if ".tmp." in str(target):
                raise OSError("synthetic unlink failure")
            return real_unlink(target)

        def failing_replace(source, destination):
            raise OSError("synthetic replace failure")

        monkeypatch.setattr(os, "unlink", failing_unlink)
        monkeypatch.setattr(os, "replace", failing_replace)
        with pytest.raises(GuardError, match="atomic replacement failed"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        assert path.read_bytes() == before

    def test_parent_fsync_failure_after_replace_reports_failure(
        self, tmp_path, monkeypatch
    ):
        import scripts.candidate_production_guards as guards

        path, record = acquire_synth_lock(tmp_path)

        def failing_parent_fsync(parent_text):
            raise guards.GuardError("synthetic parent fsync failure")

        monkeypatch.setattr(guards, "_fsync_parent_dir", failing_parent_fsync)
        with pytest.raises(GuardError, match="Replacement completed"):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        persisted = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        assert persisted["updated_at"] == T1
        assert path.exists()

    def test_final_verification_failure_after_replace_reports_failure(
        self, tmp_path, monkeypatch
    ):
        import scripts.candidate_production_guards as guards

        path, record = acquire_synth_lock(tmp_path)
        real_check = guards._check_lock_ownership
        calls = {"count": 0}

        def flaky_check(**kwargs):
            calls["count"] += 1
            if calls["count"] == 2:
                raise guards.GuardError("synthetic final ownership failure")
            return real_check(**kwargs)

        monkeypatch.setattr(guards, "_check_lock_ownership", flaky_check)
        with pytest.raises(
            GuardError, match="synthetic final ownership failure"
        ):
            heartbeat_lock(path, **update_identity_kwargs(record), now=T1)
        persisted = validate_lifecycle_lock_record(
            json.loads(path.read_bytes().decode("utf-8"))
        )
        assert persisted["updated_at"] == T1
        assert path.exists()
