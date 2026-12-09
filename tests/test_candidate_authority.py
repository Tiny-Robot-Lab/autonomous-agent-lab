"""ADR-0016 Increment 4 Checkpoint 2 production-authority tests.

Offline and deterministic: every repository is a local ``tmp_path`` Git
repository, every bundle is synthesized with unmistakably synthetic
identities (``SYNTH`` marker, year 2099), and no test touches GitHub,
registries, Cloudflare, hosts, Docker, or the real ``release-candidates``
branch. Synthetic fixtures must never be mistaken for a real acceptance
decision: all candidate IDs contain ``SYNTH`` and all digests/commits are
generated in-test.
"""

from __future__ import annotations

import functools
import hashlib
import json
import operator
import subprocess
from pathlib import Path

import pytest

from scripts.candidate_authority import (
    ACCEPTANCE_ROOT,
    ALLOWED_CARRIER_REFS,
    MAX_EVIDENCE_ENTRIES,
    MAX_EVIDENCE_ENTRY_LENGTH,
    AuthorityError,
    authorize_production_candidate,
    canonical_acceptance_relative_path,
    expected_amd64_identities,
    load_canonical_acceptance,
    validate_canonical_acceptance_path,
    validate_evidence_convention,
    verify_carrier_binding,
)
from scripts.candidate_bundle import main as bundle_main
from scripts.candidate_manifest import (
    GOVERNED_BUNDLE_FILES,
    AcceptanceError,
    ManifestError,
    compute_manifest_sha256,
    format_sha256sums,
    load_manifest_file,
    validate_acceptance,
)
from scripts.candidate_production_guards import (
    GuardError,
    assess_rollback_containment,
    assess_supply_chain,
    classify_lock,
    maintenance_permits_mutation,
    open_questions,
    refuse_production_mutation,
    refuse_stale_lock_deletion,
    require_mutation_permitted,
    validate_maintenance_transition,
    validate_production_lock,
)
from scripts.candidate_release import (
    BundleError,
    ReleaseComposeError,
    verify_bundle_for_current_admission,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_COMPOSE = REPO_ROOT / "compose.yaml"
SUPPORT_DIR = REPO_ROOT / "infrastructure" / "redis"

SYNTH_CANDIDATE = "20990101-SYNTH-TEST-r90001"
SYNTH_CANDIDATE_2 = "20990102-SYNTH-TEST-r90002"
SYNTH_SOURCE = "a" * 40
SYNTH_WORKFLOW = "b" * 40


def synth_digest(seed: str) -> str:
    return "sha256:" + hashlib.sha256(seed.encode()).hexdigest()


def synth_bundle_argv(candidate_id: str, output: Path, source_commit: str = SYNTH_SOURCE):
    children = [f"{name}/amd64={synth_digest(candidate_id + name + 'amd64')}" for name in (
        "orchestrator", "worker", "research_agent", "analysis_agent")]
    children += [f"{name}/arm64={synth_digest(candidate_id + name + 'arm64')}" for name in (
        "orchestrator", "worker", "research_agent", "analysis_agent")]
    images = [
        f"orchestrator=example.invalid/synth-orchestrator@{synth_digest(candidate_id + 'o-index')}",
        f"worker=example.invalid/synth-worker@{synth_digest(candidate_id + 'w-index')}",
        f"research_agent=example.invalid/synth-research@{synth_digest(candidate_id + 'r-index')}",
        f"analysis_agent=example.invalid/synth-analysis@{synth_digest(candidate_id + 'a-index')}",
    ]
    return (
        [
            "generate",
            "--candidate-id", candidate_id,
            "--source-commit", source_commit,
            "--workflow-run", "90001",
            "--workflow-commit", source_commit,
        ]
        + functools.reduce(operator.iadd, (["--app-image", spec] for spec in images), [])
        + functools.reduce(operator.iadd, (["--app-platform", spec] for spec in children), [])
        + [
            "--redis-image", f"example.invalid/synth-redis@{synth_digest(candidate_id + 'redis-index')}",
            "--redis-platform", f"amd64={synth_digest(candidate_id + 'redis-amd64')}",
            "--redis-platform", f"arm64={synth_digest(candidate_id + 'redis-arm64')}",
            "--redis-version", "7.4.12",
            "--redis-tag", "7.4.12-alpine",
            "--secret-contract-version", "1",
            "--rollback-safe", "false",
            "--rollback-reason", "synthetic fixture: no production rollback basis",
            "--source-compose", str(SOURCE_COMPOSE),
            "--support-dir", str(SUPPORT_DIR),
            "--output-dir", str(output),
        ]
    )


def make_synth_bundle(tmp_path: Path, candidate_id: str, name: str = "bundle") -> Path:
    output = tmp_path / name / candidate_id
    assert bundle_main(synth_bundle_argv(candidate_id, output)) == 0
    return output


def synth_evidence(candidate_id: str, manifest_sha256: str, carrier_commit: str):
    return [
        (f"bundle-manifest: synthetic bundle hash verified for candidate "
        f"{candidate_id} manifest {manifest_sha256} carrier:{carrier_commit} PASS"),
        (f"carrier: synthetic carrier append verified for candidate {candidate_id} "
        f"manifest {manifest_sha256} refs/heads/release-candidates run:90001 PASS"),
        (f"pre-production: synthetic home-core-dev integration PASS for candidate "
        f"{candidate_id} manifest {manifest_sha256} commit:{'c' * 40} run:90001"),
        (f"amd64-smoke: synthetic native AMD64 smoke PASS for candidate "
        f"{candidate_id} manifest {manifest_sha256} "
        f"digest:{synth_digest(candidate_id + 'o-index')} run:90001"),
    ]


def make_synth_acceptance(manifest: dict, manifest_sha256: str, carrier_commit: str):
    return {
        "schema_version": 1,
        "candidate_id": manifest["candidate_id"],
        "manifest_sha256": manifest_sha256,
        "carrier_commit": carrier_commit,
        "source_commit": manifest["source"]["commit"],
        "validation_evidence": synth_evidence(
            manifest["candidate_id"], manifest_sha256, carrier_commit
        ),
        "accepted_by": "Synthetic Reviewer (fixture only, not Tom Halsan)",
        "accepted_at": "2099-01-01",
        "status": "accepted",
    }


@pytest.fixture(autouse=True)
def isolated_git(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for prefix in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{prefix}_NAME", "synth-test")
        monkeypatch.setenv(f"GIT_{prefix}_EMAIL", "synth-test@example.invalid")


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def init_repo(path: Path) -> Path:
    subprocess.run(["git", "init", "--quiet", str(path)], check=True)
    git(path, "config", "user.name", "synth-test")
    git(path, "config", "user.email", "synth-test@example.invalid")
    return path


def commit_acceptance(repo: Path, candidate_id: str, record: dict) -> str:
    target = repo / "release" / "acceptances" / f"{candidate_id}.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    git(repo, "add", "--", target.relative_to(repo).as_posix())
    git(repo, "commit", "--quiet", "-m", f"synth acceptance {candidate_id}")
    return git(repo, "rev-parse", "HEAD")


def commit_carrier_bundle(repo: Path, branch: str, candidate_id: str, bundle: Path) -> str:
    git(repo, "checkout", "--quiet", "--orphan", branch) if branch not in git(
        repo, "branch", "--list", branch
    ) else git(repo, "checkout", "--quiet", branch)
    prefix = Path("candidates") / candidate_id
    dest = repo / prefix
    if dest.exists():
        import shutil

        shutil.rmtree(dest)
    dest.mkdir(parents=True, exist_ok=True)
    for relative in GOVERNED_BUNDLE_FILES:
        source = bundle / relative
        target = dest / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(source.read_bytes())
    git(repo, "add", "--", prefix.as_posix())
    git(repo, "commit", "--quiet", "-m", f"synth candidate {candidate_id}")
    return git(repo, "rev-parse", "HEAD")


def setup_authority_repo(tmp_path: Path):
    """Build one repo holding a synthetic main acceptance and carrier history."""
    repo = init_repo(tmp_path / "authority-repo")
    # Seed main with one commit so the acceptance commit has a parent.
    (repo / "README.md").write_text("synthetic fixture repo\n")
    git(repo, "add", "README.md")
    git(repo, "commit", "--quiet", "-m", "seed")
    git(repo, "branch", "-M", "main")
    bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE, name="b1")
    manifest = load_manifest_file(bundle / "candidate-manifest.json")
    digest = compute_manifest_sha256(manifest)
    # Carrier history on an orphan branch.
    git(repo, "checkout", "--quiet", "--orphan", "release-candidates")
    git(repo, "rm", "--quiet", "-rf", ".")
    prefix = Path("candidates") / SYNTH_CANDIDATE
    dest = repo / prefix
    dest.mkdir(parents=True, exist_ok=True)
    for relative in GOVERNED_BUNDLE_FILES:
        target = dest / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((bundle / relative).read_bytes())
    git(repo, "add", "--", prefix.as_posix())
    git(repo, "commit", "--quiet", "-m", f"synth candidate {SYNTH_CANDIDATE}")
    carrier_commit = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "--quiet", "main")
    record = make_synth_acceptance(manifest, digest, carrier_commit)
    main_commit = commit_acceptance(repo, SYNTH_CANDIDATE, record)
    return repo, bundle, manifest, digest, carrier_commit, main_commit, record


class TestCanonicalPath:
    def test_canonical_path_success(self):
        assert canonical_acceptance_relative_path(SYNTH_CANDIDATE) == (
            ACCEPTANCE_ROOT / f"{SYNTH_CANDIDATE}.json"
        )
        assert validate_canonical_acceptance_path(
            f"release/acceptances/{SYNTH_CANDIDATE}.json"
        ) == SYNTH_CANDIDATE

    @pytest.mark.parametrize(
        "candidate_id",
        ["../evil", "..", "", "/absolute", "has/slash", "trail.", "-lead", ".lead",
         "semi;colon", "a$b", "dot..dot", "has space"],
    )
    def test_malformed_and_traversal_ids_refused(self, candidate_id):
        with pytest.raises((AuthorityError, ManifestError)):
            canonical_acceptance_relative_path(candidate_id)

    @pytest.mark.parametrize(
        "path",
        [
            "release/acceptances/../acceptances/20990101-SYNTH-TEST-r90001.json",
            "release-candidates/candidates/20990101-SYNTH-TEST-r90001/candidate-manifest.json",
            "candidates/20990101-SYNTH-TEST-r90001.json",
            "release/acceptances/20990101-SYNTH-TEST-r90001.yaml",
            "/release/acceptances/20990101-SYNTH-TEST-r90001.json",
            "./release/acceptances/20990101-SYNTH-TEST-r90001.json",
            "release/acceptances/20990101-SYNTH-TEST-r90001.JSON",
            "release/other/20990101-SYNTH-TEST-r90001.json",
        ],
    )
    def test_wrong_path_refused(self, path):
        with pytest.raises(AuthorityError):
            validate_canonical_acceptance_path(path)

    def test_symlink_record_refused(self, tmp_path):
        _repo, _bundle, _manifest, _digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        link_repo = init_repo(tmp_path / "link-repo")
        (link_repo / "README.md").write_text("seed\n")
        git(link_repo, "add", "README.md")
        git(link_repo, "commit", "--quiet", "-m", "seed")
        git(link_repo, "branch", "-M", "main")
        target = link_repo / "release" / "acceptances" / f"{SYNTH_CANDIDATE}.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        outside = link_repo / "outside.json"
        outside.write_text("{}\n")
        try:
            target.symlink_to(outside)
        except OSError:
            pytest.skip("symlinks unavailable")
        git(link_repo, "add", "--", target.relative_to(link_repo).as_posix())
        git(link_repo, "commit", "--quiet", "-m", "symlink")
        commit = git(link_repo, "rev-parse", "HEAD")
        with pytest.raises(AuthorityError, match="regular file"):
            load_canonical_acceptance(link_repo, main_commit=commit, candidate_id=SYNTH_CANDIDATE)

    def test_untracked_and_arbitrary_files_refused(self, tmp_path):
        repo, _bundle, _manifest, _digest, _carrier, main, record = setup_authority_repo(tmp_path)
        stray = repo / "release" / "acceptances" / f"{SYNTH_CANDIDATE_2}.json"
        stray.write_text(json.dumps(record) + "\n")
        # The stray file is untracked: the explicit commit has no such record.
        with pytest.raises(AuthorityError):
            load_canonical_acceptance(
                repo, main_commit=main, candidate_id=SYNTH_CANDIDATE_2
            )
        # Arbitrary caller paths never confer authority: only repo+commit+id does.
        with pytest.raises(AuthorityError):
            validate_canonical_acceptance_path(stray)

    def test_dirty_worktree_refused(self, tmp_path):
        repo, _bundle, _manifest, digest, _carrier, main, _record = setup_authority_repo(tmp_path)
        (repo / "dirty.txt").write_text("uncommitted\n")
        with pytest.raises(AuthorityError, match="dirty worktree"):
            authorize_production_candidate(
                repo,
                main_commit=main,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                carrier_ref="refs/heads/release-candidates",
            )

    def test_ambiguous_discovery_refused(self, tmp_path):
        with pytest.raises(AuthorityError):
            validate_canonical_acceptance_path("release/acceptances/*.json")
        with pytest.raises(AuthorityError):
            validate_canonical_acceptance_path("release/acceptances/")


class TestAcceptanceBinding:
    def test_valid_synthetic_record(self, tmp_path):
        repo, _bundle, manifest, _digest, _carrier, main, _record = setup_authority_repo(tmp_path)
        loaded, _raw = load_canonical_acceptance(
            repo, main_commit=main, candidate_id=SYNTH_CANDIDATE
        )
        accepted = validate_acceptance(loaded, manifest=manifest)
        assert accepted.candidate_id == SYNTH_CANDIDATE

    def test_wrong_status(self, tmp_path):
        repo, _bundle, _manifest, digest, _carrier, _main, record = setup_authority_repo(tmp_path)
        git(repo, "checkout", "--quiet", "main")
        bad = dict(record, status="pending")
        bad_commit = commit_acceptance(repo, SYNTH_CANDIDATE, bad)
        with pytest.raises(AuthorityError):
            authorize_production_candidate(
                repo,
                main_commit=bad_commit,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                carrier_ref="refs/heads/release-candidates",
                require_clean_tree=False,
            )

    def test_wrong_candidate_manifest_source_authority_evidence(self, tmp_path):
        repo, _bundle, manifest, digest, _carrier, main, record = setup_authority_repo(tmp_path)
        other_bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE_2, name="b2")
        other_manifest = load_manifest_file(other_bundle / "candidate-manifest.json")
        other_digest = compute_manifest_sha256(other_manifest)
        # Wrong candidate.
        with pytest.raises(AuthorityError):
            authorize_production_candidate(
                repo, main_commit=main, candidate_id=SYNTH_CANDIDATE_2,
                manifest_sha256=digest, carrier_ref="refs/heads/release-candidates",
                require_clean_tree=False,
            )
        # Wrong manifest.
        with pytest.raises(AuthorityError):
            authorize_production_candidate(
                repo, main_commit=main, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=other_digest,
                carrier_ref="refs/heads/release-candidates",
                require_clean_tree=False,
            )
        # Wrong source via tampered record.
        bad = dict(record, source_commit="c" * 40)
        bad_commit = commit_acceptance(repo, SYNTH_CANDIDATE, bad)
        git(repo, "checkout", "--quiet", "main")
        with pytest.raises(AuthorityError):
            authorize_production_candidate(
                repo, main_commit=bad_commit, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, carrier_ref="refs/heads/release-candidates",
                require_clean_tree=False,
            )
        # Missing authority / evidence / unsupported schema via direct validation.
        for mutate in (
            lambda r: {k: v for k, v in r.items() if k != "accepted_by"},
            lambda r: dict(r, validation_evidence=[]),
            lambda r: dict(r, schema_version=7),
        ):
            with pytest.raises((AuthorityError, ManifestError, AcceptanceError)):
                validate_acceptance(mutate(record), manifest=manifest)


class TestCarrierBinding:
    def test_correct_commit_and_exact_bundle(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(tmp_path)
        binding = verify_carrier_binding(
            repo, carrier_commit=carrier, candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest, source_commit=manifest["source"]["commit"],
            carrier_ref="refs/heads/release-candidates", presented_bundle=bundle,
        )
        assert binding.manifest_sha256 == digest

    def test_syntactically_valid_wrong_commit_refused(self, tmp_path):
        repo, _bundle, manifest, digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        with pytest.raises(AuthorityError):
            verify_carrier_binding(
                repo, carrier_commit="d" * 40, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )

    def test_commit_outside_governed_history_refused(self, tmp_path):
        repo, bundle, manifest, digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        git(repo, "checkout", "--quiet", "--orphan", "unrelated")
        git(repo, "rm", "--quiet", "-rf", ".")
        dest = repo / "candidates" / SYNTH_CANDIDATE
        dest.mkdir(parents=True, exist_ok=True)
        for relative in GOVERNED_BUNDLE_FILES:
            target = dest / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((bundle / relative).read_bytes())
        git(repo, "add", "--", f"candidates/{SYNTH_CANDIDATE}")
        git(repo, "commit", "--quiet", "-m", "unrelated")
        outsider = git(repo, "rev-parse", "HEAD")
        with pytest.raises(AuthorityError, match="governed"):
            verify_carrier_binding(
                repo, carrier_commit=outsider, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )

    def test_different_candidate_at_valid_commit_refused(self, tmp_path):
        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(tmp_path)
        with pytest.raises(AuthorityError):
            verify_carrier_binding(
                repo, carrier_commit=carrier, candidate_id=SYNTH_CANDIDATE_2,
                manifest_sha256=digest, source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )

    def test_presented_bytes_mismatch_refused(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(tmp_path)
        import shutil

        drifted = tmp_path / "drifted" / SYNTH_CANDIDATE
        shutil.copytree(bundle, drifted)
        (drifted / "candidate-manifest.json").write_bytes(b'{"tampered": true}\n')
        with pytest.raises(AuthorityError, match="differs from the carrier"):
            verify_carrier_binding(
                repo, carrier_commit=carrier, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
                presented_bundle=drifted,
            )

    def test_manifest_digest_and_source_mismatch_refused(self, tmp_path):
        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(tmp_path)
        with pytest.raises(AuthorityError):
            verify_carrier_binding(
                repo, carrier_commit=carrier, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256="0" * 64,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )
        with pytest.raises(AuthorityError, match="source"):
            verify_carrier_binding(
                repo, carrier_commit=carrier, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, source_commit="c" * 40,
                carrier_ref="refs/heads/release-candidates",
            )

    def _rewrite_carrier_with(self, repo: Path, candidate_id: str, mutate) -> str:
        git(repo, "checkout", "--quiet", "release-candidates")
        prefix = Path("candidates") / candidate_id
        mutate(repo / prefix)
        git(repo, "add", "-A", "--", prefix.as_posix())
        git(repo, "commit", "--quiet", "-m", "synth rewrite")
        commit = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "--quiet", "main")
        return commit

    def test_extra_missing_symlink_files_refused(self, tmp_path):
        repo, _bundle, manifest, digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        source = manifest["source"]["commit"]
        extra = self._rewrite_carrier_with(
            repo, SYNTH_CANDIDATE, lambda root: (root / "extra.txt").write_text("x\n")
        )
        with pytest.raises(AuthorityError, match="inventory"):
            verify_carrier_binding(
                repo, carrier_commit=extra, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, source_commit=source,
                carrier_ref="refs/heads/release-candidates",
            )

    def test_missing_file_refused(self, tmp_path):
        repo, _bundle, manifest, digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        # Build a fresh carrier tip missing one governed file.
        git(repo, "checkout", "--quiet", "release-candidates")
        target = repo / "candidates" / SYNTH_CANDIDATE / "SHA256SUMS"
        target.unlink()
        git(repo, "add", "-A", "--", f"candidates/{SYNTH_CANDIDATE}")
        git(repo, "commit", "--quiet", "-m", "synth missing")
        missing_tip = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "--quiet", "main")
        with pytest.raises(AuthorityError):
            verify_carrier_binding(
                repo, carrier_commit=missing_tip, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )

    def test_symlinked_file_refused(self, tmp_path):
        repo, _bundle, manifest, digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        git(repo, "checkout", "--quiet", "release-candidates")
        target = repo / "candidates" / SYNTH_CANDIDATE / "SHA256SUMS"
        content = target.read_bytes()
        target.unlink()
        try:
            target.symlink_to("candidate-manifest.json")
        except OSError:
            pytest.skip("symlinks unavailable")
        git(repo, "add", "-A", "--", f"candidates/{SYNTH_CANDIDATE}")
        git(repo, "commit", "--quiet", "-m", "synth symlink")
        symlink_tip = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "--quiet", "main")
        with pytest.raises(AuthorityError, match="regular file"):
            verify_carrier_binding(
                repo, carrier_commit=symlink_tip, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest, source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )
        assert content  # silence unused warning; bytes were read before replacement

    def test_later_tip_keeps_accepted_ancestor_valid(self, tmp_path):
        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(tmp_path)
        second = make_synth_bundle(tmp_path, SYNTH_CANDIDATE_2, name="b2")
        commit_carrier_bundle(repo, "release-candidates", SYNTH_CANDIDATE_2, second)
        git(repo, "checkout", "--quiet", "main")
        binding = verify_carrier_binding(
            repo, carrier_commit=carrier, candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest, source_commit=manifest["source"]["commit"],
            carrier_ref="refs/heads/release-candidates",
        )
        assert binding.carrier_commit == carrier

    def test_preservation_only_historical_form_refused_as_current(self, tmp_path):
        repo, bundle, _manifest, _digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        import shutil

        historical = tmp_path / "historical" / SYNTH_CANDIDATE
        shutil.copytree(bundle, historical)
        compose_path = historical / "compose.release.yaml"
        old_text = compose_path.read_text(encoding="utf-8").replace(
            "./runtime-support/", "runtime-support/"
        )
        assert old_text != compose_path.read_text(encoding="utf-8")
        compose_path.write_text(old_text, encoding="utf-8")
        historical_manifest = json.loads(
            (historical / "candidate-manifest.json").read_text(encoding="utf-8")
        )
        historical_manifest["candidate_id"] = SYNTH_CANDIDATE_2
        historical_manifest["release_compose_sha256"] = hashlib.sha256(
            old_text.encode("utf-8")
        ).hexdigest()
        (historical / "candidate-manifest.json").write_text(
            json.dumps(historical_manifest, indent=2, sort_keys=True) + "\n"
        )
        entries = {
            relative: hashlib.sha256((historical / relative).read_bytes()).hexdigest()
            for relative in GOVERNED_BUNDLE_FILES
            if relative != "SHA256SUMS"
        }
        (historical / "SHA256SUMS").write_text(format_sha256sums(entries), encoding="utf-8")
        # Preservation accepts the historical bytes; current admission refuses them.
        from scripts.candidate_release import verify_existing_carrier_entry

        verify_existing_carrier_entry(
            historical, expected_candidate_id=SYNTH_CANDIDATE_2
        )
        with pytest.raises((BundleError, ReleaseComposeError)):
            verify_bundle_for_current_admission(historical)
        git(repo, "checkout", "--quiet", "release-candidates")
        prefix = Path("candidates") / SYNTH_CANDIDATE_2
        dest = repo / prefix
        dest.mkdir(parents=True, exist_ok=True)
        for relative in GOVERNED_BUNDLE_FILES:
            target = dest / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((historical / relative).read_bytes())
        git(repo, "add", "--", prefix.as_posix())
        git(repo, "commit", "--quiet", "-m", "synth historical")
        historical_commit = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "--quiet", "main")
        historical_digest = compute_manifest_sha256(historical_manifest)
        with pytest.raises(AuthorityError, match="not currently admissible"):
            verify_carrier_binding(
                repo, carrier_commit=historical_commit, candidate_id=SYNTH_CANDIDATE_2,
                manifest_sha256=historical_digest,
                source_commit=historical_manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )


class TestEvidenceConvention:
    def test_bounded_valid_synthetic_references(self, tmp_path):
        _repo, _bundle, _manifest, digest, _carrier, _main, record = setup_authority_repo(tmp_path)
        assessment = validate_evidence_convention(
            record["validation_evidence"], candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest,
        )
        assert assessment.pre_production_pass is True
        assert assessment.exceptions == ()

    def test_wrong_candidate_or_manifest_refused(self, tmp_path):
        _repo, _bundle, _manifest, digest, _carrier, _main, record = setup_authority_repo(tmp_path)
        wrong_candidate = [
            entry.replace(SYNTH_CANDIDATE, SYNTH_CANDIDATE_2)
            for entry in record["validation_evidence"]
        ]
        with pytest.raises(AuthorityError, match="candidate_id"):
            validate_evidence_convention(
                wrong_candidate, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )
        wrong_manifest = [
            entry.replace(digest, "0" * 64)
            for entry in record["validation_evidence"]
        ]
        with pytest.raises(AuthorityError, match="manifest_sha256"):
            validate_evidence_convention(
                wrong_manifest, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )

    def test_unresolved_and_missing_category_refused(self, tmp_path):
        _repo, _bundle, _manifest, digest, _carrier, _main, record = setup_authority_repo(tmp_path)
        with pytest.raises(AuthorityError):
            validate_evidence_convention(
                ["pre-production passed, trust us"],
                candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest,
            )
        without_smoke = [e for e in record["validation_evidence"] if not e.startswith("amd64-smoke")]
        with pytest.raises(AuthorityError, match="baseline categories"):
            validate_evidence_convention(
                without_smoke, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )
        without_preprod = [e for e in record["validation_evidence"] if not e.startswith("pre-production")]
        with pytest.raises(AuthorityError):
            validate_evidence_convention(
                without_preprod, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )

    def test_explicit_exception_surfaced_not_counted_as_pass(self, tmp_path):
        _repo, _bundle, _manifest, digest, _carrier, _main, record = setup_authority_repo(tmp_path)
        evidence = list(record["validation_evidence"]) + [
            (f"exception: synthetic unvalidated capability EXCEPTION for candidate "
            f"{SYNTH_CANDIDATE} manifest {digest} run:90001 "
            "refs/heads/release-candidates")
        ]
        assessment = validate_evidence_convention(
            evidence, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
        )
        assert len(assessment.exceptions) == 1
        assert assessment.pre_production_pass is True


class TestReadOnlyAuthorization:
    def _snapshot_refs(self, repo: Path):
        head = git(repo, "rev-parse", "HEAD")
        refs = subprocess.run(
            ["git", "-C", str(repo), "for-each-ref"], capture_output=True, text=True,
            check=True,
        ).stdout
        status = subprocess.run(
            ["git", "-C", str(repo), "status", "--porcelain=v1"],
            capture_output=True, text=True, check=True,
        ).stdout
        branches = subprocess.run(
            ["git", "-C", str(repo), "branch", "--list"], capture_output=True,
            text=True, check=True,
        ).stdout
        return head, refs, status, branches

    def test_authorize_is_deterministic_and_read_only(self, tmp_path):
        repo, _bundle, _manifest, digest, _carrier, main, _record = setup_authority_repo(tmp_path)
        git(repo, "checkout", "--quiet", "main")
        before = self._snapshot_refs(repo)
        first = authorize_production_candidate(
            repo, main_commit=main, candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest, carrier_ref="refs/heads/release-candidates",
        )
        second = authorize_production_candidate(
            repo, main_commit=main, candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest, carrier_ref="refs/heads/release-candidates",
        )
        assert first.as_dict() == second.as_dict()
        assert first.production_promotion_executed is False
        assert first.production_promotion_authorized is False
        assert first.acceptance_valid is True
        assert first.eligible_for_later_preflight is True
        assert first.mutation_permitted is False
        after = self._snapshot_refs(repo)
        assert before == after

    def test_failed_prerequisites_return_nonzero_without_mutation(self, tmp_path):
        repo, _bundle, _manifest, _digest, _carrier, main, _record = setup_authority_repo(tmp_path)
        git(repo, "checkout", "--quiet", "main")
        before = self._snapshot_refs(repo)
        with pytest.raises(AuthorityError):
            authorize_production_candidate(
                repo, main_commit=main, candidate_id=SYNTH_CANDIDATE,
                manifest_sha256="0" * 64,
                carrier_ref="refs/heads/release-candidates",
                require_clean_tree=False,
            )
        assert self._snapshot_refs(repo) == before

    def test_explicit_identities_required_no_latest(self, tmp_path):
        repo, _bundle, _manifest, digest, _carrier, main, _record = setup_authority_repo(tmp_path)
        for kwargs in (
            {"main_commit": "latest", "candidate_id": SYNTH_CANDIDATE,
             "manifest_sha256": digest, "carrier_ref": "refs/heads/release-candidates"},
            {"main_commit": main, "candidate_id": SYNTH_CANDIDATE,
             "manifest_sha256": digest, "carrier_ref": "latest"},
            {"main_commit": "", "candidate_id": SYNTH_CANDIDATE,
             "manifest_sha256": digest, "carrier_ref": "refs/heads/release-candidates"},
            {"main_commit": main, "candidate_id": SYNTH_CANDIDATE,
             "manifest_sha256": digest, "carrier_ref": "refs/heads/main"},
            {"main_commit": main, "candidate_id": SYNTH_CANDIDATE,
             "manifest_sha256": digest, "carrier_ref": "-evil"},
        ):
            with pytest.raises(AuthorityError):
                authorize_production_candidate(repo, **kwargs, require_clean_tree=False)

    def test_mutation_boundary_always_refuses(self, tmp_path):
        with pytest.raises(GuardError, match="not-yet-authorized"):
            refuse_production_mutation()
        from scripts.candidate_authority import main as authority_main

        assert authority_main(
            ["request-mutation", "--candidate-id", SYNTH_CANDIDATE,
             "--manifest-sha256", "0" * 64]
        ) == 1

    def test_errors_avoid_secret_values(self, tmp_path):
        _repo, _bundle, _manifest, _digest, _carrier, _main, _record = setup_authority_repo(tmp_path)
        from scripts.candidate_authority import _sanitized_error

        sanitized = _sanitized_error("carrier token value abc123 must not appear")
        assert "abc123" not in sanitized
        assert "withheld" in sanitized.lower()
        bearer = _sanitized_error("bearer abc123 must not appear")
        assert "abc123" not in bearer
        assert "withheld" in bearer.lower()
        api_key = _sanitized_error("api_key abc123 must not appear")
        assert "abc123" not in api_key
        assert "withheld" in api_key.lower()

    def test_cli_authorize_success_and_failure(self, tmp_path, capsys):
        from scripts.candidate_authority import main as authority_main

        repo, _bundle, _manifest, digest, _carrier, main, _record = setup_authority_repo(tmp_path)
        git(repo, "checkout", "--quiet", "main")
        out = tmp_path / "auth.json"
        assert authority_main(
            ["authorize", "--repo", str(repo), "--main-commit", main,
             "--candidate-id", SYNTH_CANDIDATE, "--manifest-sha256", digest,
             "--carrier-ref", "refs/heads/release-candidates",
             "--output", str(out)]
        ) == 0
        document = json.loads(out.read_text(encoding="utf-8"))
        assert document["acceptance_valid"] is True
        assert document["production_promotion_executed"] is False
        assert document["production_promotion_authorized"] is False
        assert document["eligible_for_later_preflight"] is True
        captured = capsys.readouterr()
        assert "not executed and not authorized" in captured.out
        # Failure returns nonzero and leaves refs untouched.
        before = self._snapshot_refs(repo)
        assert authority_main(
            ["authorize", "--repo", str(repo), "--main-commit", main,
             "--candidate-id", SYNTH_CANDIDATE, "--manifest-sha256", "0" * 64,
             "--carrier-ref", "refs/heads/release-candidates",
             "--allow-dirty-worktree"]
        ) == 1
        assert self._snapshot_refs(repo) == before


class TestDeploymentLock:
    def _lock(self, **overrides):
        record = {
            "schema_version": 1,
            "lock_id": "synth-lock-1",
            "candidate_id": SYNTH_CANDIDATE,
            "manifest_sha256": "a" * 64,
            "holder": "synth-operator",
            "status": "active",
        }
        record.update(overrides)
        return record

    def test_free_when_no_lock(self):
        assessment = classify_lock(
            None, requested_candidate_id=SYNTH_CANDIDATE,
            requested_manifest_sha256="a" * 64,
        )
        assert assessment.state == "free"

    def test_active_same_candidate(self):
        assessment = classify_lock(
            self._lock(), requested_candidate_id=SYNTH_CANDIDATE,
            requested_manifest_sha256="a" * 64,
        )
        assert assessment.state == "active"

    def test_interrupted_requires_review(self):
        assessment = classify_lock(
            self._lock(status="interrupted"),
            requested_candidate_id=SYNTH_CANDIDATE,
            requested_manifest_sha256="a" * 64,
        )
        assert assessment.state == "stale-requires-review"

    def test_stale_heartbeat_requires_review(self):
        assessment = classify_lock(
            self._lock(), requested_candidate_id=SYNTH_CANDIDATE,
            requested_manifest_sha256="a" * 64,
            stale_seconds=3600, heartbeat_age_seconds=7200,
        )
        assert assessment.state == "stale-requires-review"

    def test_conflicting_candidate(self):
        assessment = classify_lock(
            self._lock(), requested_candidate_id=SYNTH_CANDIDATE_2,
            requested_manifest_sha256="b" * 64,
        )
        assert assessment.state == "conflicting"

    def test_completed_identical(self):
        assessment = classify_lock(
            self._lock(status="completed"),
            requested_candidate_id=SYNTH_CANDIDATE,
            requested_manifest_sha256="a" * 64,
        )
        assert assessment.state == "completed-identical"

    def test_no_automatic_stale_deletion(self):
        with pytest.raises(GuardError):
            refuse_stale_lock_deletion()
        with pytest.raises(GuardError):
            validate_production_lock(self._lock(status="bogus"))

    def test_schema_version_integer_one_accepted(self):
        record = validate_production_lock(self._lock(schema_version=1))
        assert record["schema_version"] == 1

    def test_schema_version_bool_true_rejected(self):
        with pytest.raises(GuardError):
            validate_production_lock(self._lock(schema_version=True))

    def test_schema_version_bool_false_rejected(self):
        with pytest.raises(GuardError):
            validate_production_lock(self._lock(schema_version=False))

    def test_schema_version_string_rejected(self):
        with pytest.raises(GuardError):
            validate_production_lock(self._lock(schema_version="1"))

    def test_schema_version_float_rejected(self):
        with pytest.raises(GuardError):
            validate_production_lock(self._lock(schema_version=1.0))

    def test_schema_version_none_rejected(self):
        with pytest.raises(GuardError):
            validate_production_lock(self._lock(schema_version=None))

    def test_schema_version_unsupported_integer_rejected(self):
        with pytest.raises(GuardError):
            validate_production_lock(self._lock(schema_version=2))

    def test_schema_version_missing_rejected(self):
        record = self._lock()
        del record["schema_version"]
        with pytest.raises(GuardError):
            validate_production_lock(record)


class TestMaintenancePrerequisite:
    def test_legal_transitions(self):
        assert validate_maintenance_transition("normal", "maintenance-requested") == (
            "maintenance-requested"
        )
        assert validate_maintenance_transition(
            "maintenance-requested", "maintenance-active-verified",
            external_verification=True,
        ) == "maintenance-active-verified"
        assert validate_maintenance_transition(
            "maintenance-active-verified", "mutation-permitted"
        ) == "mutation-permitted"
        assert validate_maintenance_transition(
            "mutation-permitted", "restoration-requested"
        ) == "restoration-requested"
        assert validate_maintenance_transition(
            "restoration-requested", "normal-restored-verified",
            external_verification=True,
        ) == "normal-restored-verified"

    def test_mutation_refused_before_external_verification(self):
        with pytest.raises(GuardError):
            validate_maintenance_transition(
                "maintenance-requested", "maintenance-active-verified",
                external_verification=False,
            )
        with pytest.raises(GuardError):
            require_mutation_permitted("maintenance-requested")
        with pytest.raises(GuardError):
            require_mutation_permitted("normal")
        require_mutation_permitted("mutation-permitted")
        assert maintenance_permits_mutation("mutation-permitted") is True
        assert maintenance_permits_mutation("normal") is False

    def test_failed_verification_remains_in_maintenance(self):
        assert validate_maintenance_transition(
            "mutation-permitted", "verification-failed"
        ) == "verification-failed"
        with pytest.raises(GuardError):
            require_mutation_permitted("verification-failed")
        assert validate_maintenance_transition(
            "verification-failed", "restoration-requested"
        ) == "restoration-requested"

    def test_restoration_refused_until_production_verification(self):
        with pytest.raises(GuardError):
            validate_maintenance_transition(
                "restoration-requested", "normal-restored-verified",
                external_verification=False,
            )

    def test_illegal_transitions_fail_closed(self):
        for current, requested in [
            ("normal", "mutation-permitted"),
            ("normal", "maintenance-active-verified"),
            ("maintenance-requested", "mutation-permitted"),
            ("verification-failed", "normal"),
            ("normal", "normal-restored-verified"),
        ]:
            with pytest.raises(GuardError):
                validate_maintenance_transition(current, requested)


class TestAmd64IdentityPlan:
    def test_exact_expected_identities(self, tmp_path):
        bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE, name="amd64")
        manifest = load_manifest_file(bundle / "candidate-manifest.json")
        identities = expected_amd64_identities(manifest)
        assert set(identities) == {
            "orchestrator", "worker", "research_agent", "analysis_agent", "redis"
        }
        assert identities["research_agent"] == manifest["images"]["research_agent"][
            "linux_amd64_digest"
        ]
        assert identities["redis"] == manifest["redis"]["linux_amd64_digest"]

    def test_both_research_runtimes_share_one_identity(self, tmp_path):
        bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE, name="amd64b")
        manifest = load_manifest_file(bundle / "candidate-manifest.json")
        identities = expected_amd64_identities(manifest)
        # Both Compose runtime roles resolve to the single accepted image.
        assert identities["research_agent"] == manifest["images"]["research_agent"][
            "linux_amd64_digest"
        ]

    def test_malformed_or_mismatched_amd64_refused(self, tmp_path):
        bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE, name="amd64c")
        manifest = load_manifest_file(bundle / "candidate-manifest.json")
        bad = json.loads(json.dumps(manifest))
        bad["images"]["worker"]["linux_amd64_digest"] = "not-a-digest"
        with pytest.raises((ManifestError, AuthorityError)):
            expected_amd64_identities(bad)


class TestRollbackAndPrerequisites:
    def test_unsafe_redis_rollback_explicit(self, tmp_path):
        bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE, name="rb")
        manifest = load_manifest_file(bundle / "candidate-manifest.json")
        assessment = assess_rollback_containment(manifest)
        assert assessment.rollback_safe_claim is False
        assert assessment.contained is False
        assert "Redis state rollback unsafe" in assessment.reason
        assert len(assessment.required_evidence) == 6

    def test_acceptance_does_not_satisfy_rollback(self, tmp_path):
        repo, _bundle, _manifest, digest, _carrier, main, _record = setup_authority_repo(tmp_path)
        result = authorize_production_candidate(
            repo, main_commit=main, candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest, carrier_ref="refs/heads/release-candidates",
        )
        assert result.rollback_safe_claim is False
        assert result.prerequisites["rollback_contained"] is False
        assert result.production_promotion_authorized is False

    def test_supply_chain_blocks_mutation_and_reports_new_candidate(
        self, tmp_path
    ):
        # Stage 0 Work Package 0D pins the repository Dockerfiles, so the
        # unpinned-worktree scenario this test covers is built synthetically.
        for service in (
            "orchestrator",
            "worker",
            "research_agent",
            "analysis_agent",
        ):
            dockerfile = tmp_path / "services" / service / "Dockerfile"
            dockerfile.parent.mkdir(parents=True, exist_ok=True)
            dockerfile.write_text("FROM python:3.12-slim\n", encoding="utf-8")
        supply = assess_supply_chain(
            repo_root=tmp_path, bundle_integrity_ok=True, native_platform_ok=False
        )
        assert supply.blocks_mutation is True
        assert supply.repair_requires_new_candidate is True
        assert supply.satisfied["Candidate Bundle integrity"] is True
        assert supply.satisfied["base-image digest pinning"] is False

    def test_q2_q3_unresolved_advisory_only(self):
        questions = open_questions()
        assert questions["q2"]["status"] == "unresolved-human-decision"
        assert questions["q3"]["status"] == "unresolved-human-decision"
        assert "advisory only" in questions["q2"]["recommendation"]


class TestCarrierRefAllowlist:
    def test_exact_allowlist_accepted(self, tmp_path):
        from scripts.candidate_authority import _validate_carrier_ref

        assert (
            _validate_carrier_ref("refs/heads/release-candidates")
            == "refs/heads/release-candidates"
        )
        assert (
            _validate_carrier_ref("refs/remotes/origin/release-candidates")
            == "refs/remotes/origin/release-candidates"
        )
        assert ALLOWED_CARRIER_REFS == frozenset(
            {
                "refs/heads/release-candidates",
                "refs/remotes/origin/release-candidates",
            }
        )

    @pytest.mark.parametrize(
        "ref",
        [
            "release-candidates",
            "refs/heads/evil/release-candidates",
            "refs/remotes/evil/release-candidates",
            "refs/remotes/upstream/release-candidates",
            "refs/heads/main",
            "refs/heads/release-candidates-evil",
            "refs/heads/mirror/release-candidates",
            "refs/remotes/origin/release-candidates/extra",
            "-refs/heads/release-candidates",
            "refs/heads/release-candidates\n",
            "latest",
            "",
        ],
    )
    def test_governed_ref_forms_refused(self, ref):
        from scripts.candidate_authority import _validate_carrier_ref

        with pytest.raises(AuthorityError):
            _validate_carrier_ref(ref)

    def test_shorthand_and_evil_refs_never_authorize(self, tmp_path):
        repo, _bundle, _manifest, digest, _carrier, main, _record = setup_authority_repo(
            tmp_path
        )
        for ref in (
            "release-candidates",
            "refs/heads/evil/release-candidates",
            "refs/remotes/origin/release-candidates-evil",
            "refs/heads/main",
        ):
            with pytest.raises(AuthorityError):
                authorize_production_candidate(
                    repo,
                    main_commit=main,
                    candidate_id=SYNTH_CANDIDATE,
                    manifest_sha256=digest,
                    carrier_ref=ref,
                    require_clean_tree=False,
                )

    def test_origin_mirror_authorizes(self, tmp_path):
        repo, _bundle, manifest, digest, _carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        git(repo, "update-ref", "refs/remotes/origin/release-candidates",
            "refs/heads/release-candidates")
        binding = verify_carrier_binding(
            repo,
            carrier_commit=_carrier,
            candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest,
            source_commit=manifest["source"]["commit"],
            carrier_ref="refs/remotes/origin/release-candidates",
        )
        assert binding.carrier_commit == _carrier


class TestModeQueryFailClosed:
    def test_mode_query_failure_refuses(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        real_checked = authority._checked_git

        def flaky(repo_path, *args, **kwargs):
            if (
                args
                and args[0] == "ls-tree"
                and "-r" in args
                and "--name-only" not in args
            ):
                class Failed:
                    returncode = 1
                    stdout = b""
                    stderr = b"boom"

                return Failed()
            return real_checked(repo_path, *args, **kwargs)

        monkeypatch.setattr(authority, "_checked_git", flaky)
        with pytest.raises(AuthorityError, match="modes"):
            verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )


class TestPresentedBundleExact:
    def _presented_copy(self, tmp_path, bundle, name="presented"):
        import shutil

        presented = tmp_path / name / SYNTH_CANDIDATE
        if presented.exists():
            shutil.rmtree(presented)
        shutil.copytree(bundle, presented)
        return presented

    def test_exact_presented_bundle_passes(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        presented = self._presented_copy(tmp_path, bundle)
        binding = verify_carrier_binding(
            repo,
            carrier_commit=carrier,
            candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest,
            source_commit=manifest["source"]["commit"],
            carrier_ref="refs/heads/release-candidates",
            presented_bundle=presented,
        )
        assert binding.carrier_commit == carrier

    def test_extra_top_level_file_refused(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        presented = self._presented_copy(tmp_path, bundle, name="p-extra-top")
        (presented / "extra.txt").write_text("extra\n")
        with pytest.raises(AuthorityError, match="exactly the governed"):
            verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
                presented_bundle=presented,
            )

    def test_extra_runtime_support_file_refused(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        presented = self._presented_copy(tmp_path, bundle, name="p-extra-rt")
        (presented / "runtime-support" / "extra.sh").write_text("extra\n")
        with pytest.raises(AuthorityError, match="exactly the governed"):
            verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
                presented_bundle=presented,
            )

    def test_unexpected_directory_refused(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        presented = self._presented_copy(tmp_path, bundle, name="p-unexpected-dir")
        nested = presented / "unexpected-dir"
        nested.mkdir()
        (nested / "file.txt").write_text("x\n")
        with pytest.raises(AuthorityError, match="unexpected directory"):
            verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
                presented_bundle=presented,
            )

    def test_presented_symlink_refused(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        presented = self._presented_copy(tmp_path, bundle, name="p-symlink")
        target = presented / "candidate-manifest.json"
        content = target.read_bytes()
        target.unlink()
        try:
            target.symlink_to("compose.release.yaml")
        except OSError:
            pytest.skip("symlinks unavailable")
        with pytest.raises(AuthorityError, match="symlinks"):
            verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
                presented_bundle=presented,
            )
        assert content

    def test_presented_missing_file_refused(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        presented = self._presented_copy(tmp_path, bundle, name="p-missing")
        (presented / "SHA256SUMS").unlink()
        with pytest.raises(AuthorityError, match="exactly the governed"):
            verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
                presented_bundle=presented,
            )

    def test_presented_changed_file_refused(self, tmp_path):
        repo, bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        presented = self._presented_copy(tmp_path, bundle, name="p-changed")
        (presented / "SHA256SUMS").write_bytes(b"tampered\n")
        with pytest.raises(AuthorityError, match="differs from the carrier"):
            verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
                presented_bundle=presented,
            )


class TestExplicitCommitWordingAndWorktree:
    def test_no_protected_main_claim_in_authority(self):
        source = (REPO_ROOT / "scripts" / "candidate_authority.py").read_text(
            encoding="utf-8"
        )
        assert "protected-main" not in source
        assert "protected main" not in source

    def test_authorize_states_github_protection_later(self):
        import scripts.candidate_authority as authority

        assert "GitHub branch-protection" in authority.authorize_production_candidate.__doc__
        assert "explicit main commit" in authority.acceptance_bytes_at_commit.__doc__.lower() or (
            "explicit" in authority.authorize_production_candidate.__doc__.lower()
        )

    def test_ignored_files_do_not_dirty_tree(self, tmp_path):
        from scripts.candidate_authority import worktree_is_clean

        repo = init_repo(tmp_path / "ignore-repo")
        (repo / "tracked.txt").write_text("hi\n")
        git(repo, "add", "tracked.txt")
        git(repo, "commit", "--quiet", "-m", "seed")
        (repo / ".gitignore").write_text("ignored.txt\n")
        git(repo, "add", ".gitignore")
        git(repo, "commit", "--quiet", "-m", "ignore rule")
        (repo / "ignored.txt").write_text("ignored drift\n")
        assert worktree_is_clean(repo) is True
        (repo / "untracked.txt").write_text("visible drift\n")
        assert worktree_is_clean(repo) is False

    def test_supply_findings_are_advisory(self, tmp_path):
        bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE, name="supply-adv")
        manifest = load_manifest_file(bundle / "candidate-manifest.json")
        _ = manifest
        supply = assess_supply_chain(
            repo_root=REPO_ROOT, bundle_integrity_ok=True, native_platform_ok=False
        )
        assert "advisory worktree" in supply.detail
        assert supply.blocks_mutation is True


class TestEvidenceHardening:
    def _base(self, tmp_path):
        _repo, _bundle, _manifest, digest, _carrier, _main, record = setup_authority_repo(
            tmp_path
        )
        return digest, record

    def test_entry_length_boundary(self, tmp_path):
        digest, record = self._base(tmp_path)
        base = record["validation_evidence"][0]
        assert len(base) < MAX_EVIDENCE_ENTRY_LENGTH
        padded = base + " " * (MAX_EVIDENCE_ENTRY_LENGTH - len(base))
        assert len(padded) == MAX_EVIDENCE_ENTRY_LENGTH
        evidence = [padded, *record["validation_evidence"][1:]]
        assessment = validate_evidence_convention(
            evidence, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
        )
        assert assessment.pre_production_pass is True
        too_long = padded + " "
        with pytest.raises(AuthorityError, match="bounded length"):
            validate_evidence_convention(
                [too_long, *record["validation_evidence"][1:]],
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
            )

    def test_max_entry_count(self, tmp_path):
        digest, _record = self._base(tmp_path)
        entries = [
            (
                f"exception: synthetic overflow {index} EXCEPTION for candidate "
                f"{SYNTH_CANDIDATE} manifest {digest} run:{91000 + index} "
                "refs/heads/release-candidates"
            )
            for index in range(MAX_EVIDENCE_ENTRIES + 1)
        ]
        assert len(entries) == MAX_EVIDENCE_ENTRIES + 1
        with pytest.raises(AuthorityError, match="entry count"):
            validate_evidence_convention(
                entries, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )

    def test_control_and_newline_refused(self, tmp_path):
        digest, record = self._base(tmp_path)
        for bad in (
            record["validation_evidence"][0] + "\n",
            record["validation_evidence"][0] + "\t",
            record["validation_evidence"][0] + "\x00",
        ):
            with pytest.raises(AuthorityError, match="control"):
                validate_evidence_convention(
                    [bad, *record["validation_evidence"][1:]],
                    candidate_id=SYNTH_CANDIDATE,
                    manifest_sha256=digest,
                )

    def test_duplicate_entry_refused(self, tmp_path):
        digest, record = self._base(tmp_path)
        duplicated = [record["validation_evidence"][0], record["validation_evidence"][0]]
        with pytest.raises(AuthorityError, match="duplicate"):
            validate_evidence_convention(
                duplicated, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )

    def test_duplicate_singular_category_refused(self, tmp_path):
        digest, record = self._base(tmp_path)
        first = record["validation_evidence"][0]
        second = first + " run:92001"
        evidence = [first, second, *record["validation_evidence"][1:]]
        with pytest.raises(AuthorityError, match="at most once"):
            validate_evidence_convention(
                evidence, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )

    def test_conflicting_outcomes_refused(self, tmp_path):
        digest, _record = self._base(tmp_path)
        evidence = [
            (
                f"bundle-manifest: synthetic bundle PASS for candidate "
                f"{SYNTH_CANDIDATE} manifest {digest} run:93001 "
                "refs/heads/release-candidates"
            ),
            (
                f"carrier: synthetic carrier PASS for candidate {SYNTH_CANDIDATE} "
                f"manifest {digest} run:93002 refs/heads/release-candidates"
            ),
            (
                f"pre-production: synthetic home-core-dev PASS for candidate "
                f"{SYNTH_CANDIDATE} manifest {digest} run:93003 "
                "refs/heads/release-candidates"
            ),
            (
                f"amd64-smoke: synthetic smoke PASS for candidate {SYNTH_CANDIDATE} "
                f"manifest {digest} run:93004 refs/heads/release-candidates"
            ),
            (
                f"ingress: synthetic ingress PASS for candidate {SYNTH_CANDIDATE} "
                f"manifest {digest} run:93005 refs/heads/release-candidates"
            ),
            (
                f"ingress: synthetic ingress FAIL for candidate {SYNTH_CANDIDATE} "
                f"manifest {digest} run:93006 refs/heads/release-candidates"
            ),
        ]
        with pytest.raises(AuthorityError, match="conflicting"):
            validate_evidence_convention(
                evidence, candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )

    def test_traversal_fragment_and_mutable_tip_refused(self, tmp_path):
        digest, record = self._base(tmp_path)
        base = record["validation_evidence"][0]
        with pytest.raises(AuthorityError, match="traversal"):
            validate_evidence_convention(
                [base + " ../evil", *record["validation_evidence"][1:]],
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
            )
        with pytest.raises(AuthorityError, match="fragment"):
            validate_evidence_convention(
                [base + " #frag", *record["validation_evidence"][1:]],
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
            )
        mutable = (
            f"carrier: synthetic carrier PASS for candidate {SYNTH_CANDIDATE} "
            f"manifest {digest} run:93007 refs/heads/main"
        )
        with pytest.raises(AuthorityError, match="mutable|ungoverned"):
            validate_evidence_convention(
                [mutable, *record["validation_evidence"][1:]],
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
            )

    def test_broad_digest_token_refused(self, tmp_path):
        digest, _record = self._base(tmp_path)
        broad = (
            f"bundle-manifest: synthetic broad token PASS for candidate "
            f"{SYNTH_CANDIDATE} manifest {digest} digest:foo"
        )
        with pytest.raises(AuthorityError, match="immutable"):
            validate_evidence_convention(
                [broad], candidate_id=SYNTH_CANDIDATE, manifest_sha256=digest
            )


class TestGitHardening:
    def test_checked_git_env_pinned(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, _manifest, _digest, _carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        monkeypatch.setenv("GIT_OBJECT_DIRECTORY", "/evil/objects")
        monkeypatch.setenv("GIT_CONFIG_KEY_foo", "evil")
        monkeypatch.setenv("GIT_CONFIG_VALUE_foo", "evil")
        captured: dict = {}
        real_run = subprocess.run

        def spy(*args, **kwargs):
            captured["env"] = kwargs.get("env", {})
            return real_run(*args, **kwargs)

        monkeypatch.setattr(subprocess, "run", spy)
        completed = authority._checked_git(repo, "rev-parse", "--verify", "HEAD")
        assert completed.returncode == 0
        env = captured["env"]
        assert env["LC_ALL"] == "C"
        assert env["LANG"] == "C"
        assert env["GIT_NO_REPLACE_OBJECTS"] == "1"
        for denied in (
            "GIT_OBJECT_DIRECTORY",
            "GIT_ALTERNATE_OBJECT_DIRECTORIES",
            "GIT_NAMESPACE",
            "GIT_REPLACE_REF_BASE",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_foo",
            "GIT_CONFIG_VALUE_foo",
        ):
            assert denied not in env

    def test_checked_git_failures_fail_closed(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, _manifest, _digest, _carrier, _main, _record = setup_authority_repo(
            tmp_path
        )

        def boom(*_args, **_kwargs):
            raise subprocess.TimeoutExpired(cmd="git", timeout=60)

        monkeypatch.setattr(subprocess, "run", boom)
        with pytest.raises(AuthorityError, match="timed out"):
            authority._checked_git(repo, "rev-parse", "HEAD")

        def missing(*_args, **_kwargs):
            raise OSError("no git")

        monkeypatch.setattr(subprocess, "run", missing)
        with pytest.raises(AuthorityError, match="unavailable"):
            authority._checked_git(repo, "rev-parse", "HEAD")


class TestSameRepoNonAncestorAndModes:
    def test_same_repo_non_ancestor_refused(self, tmp_path):
        repo, _bundle, _manifest, digest, _carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        git(repo, "checkout", "--quiet", "main")
        branch_bundle = make_synth_bundle(tmp_path, SYNTH_CANDIDATE_2, name="sibling")
        git(repo, "checkout", "--quiet", "-b", "sibling-branch")
        prefix = Path("candidates") / SYNTH_CANDIDATE_2
        dest = repo / prefix
        dest.mkdir(parents=True, exist_ok=True)
        for relative in GOVERNED_BUNDLE_FILES:
            target = dest / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((branch_bundle / relative).read_bytes())
        git(repo, "add", "--", prefix.as_posix())
        git(repo, "commit", "--quiet", "-m", "sibling candidate")
        sibling = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "--quiet", "main")
        sibling_manifest = load_manifest_file(branch_bundle / "candidate-manifest.json")
        from scripts.candidate_manifest import compute_manifest_sha256 as _digest_of

        sibling_digest = _digest_of(sibling_manifest)
        with pytest.raises(AuthorityError, match="governed"):
            verify_carrier_binding(
                repo,
                carrier_commit=sibling,
                candidate_id=SYNTH_CANDIDATE_2,
                manifest_sha256=sibling_digest,
                source_commit=sibling_manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )
        assert digest

    def test_carrier_executable_mode_refused(self, tmp_path):
        repo, _bundle, manifest, digest, _carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        git(repo, "checkout", "--quiet", "release-candidates")
        target = repo / "candidates" / SYNTH_CANDIDATE / "SHA256SUMS"
        import os as _os

        try:
            _os.chmod(target, 0o755)
        except OSError:
            pytest.skip("chmod-bit unavailable")
        git(repo, "add", "--", f"candidates/{SYNTH_CANDIDATE}/SHA256SUMS")
        mode = subprocess.run(
            ["git", "-C", str(repo), "ls-files", "-s", "--",
             f"candidates/{SYNTH_CANDIDATE}/SHA256SUMS"],
            capture_output=True,
            text=True,
            check=False,
        )
        if "100755" not in mode.stdout:
            pytest.skip("chmod-bit unavailable")
        git(repo, "commit", "--quiet", "-m", "synth executable bit")
        exec_tip = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "--quiet", "main")
        with pytest.raises(AuthorityError, match="regular file"):
            verify_carrier_binding(
                repo,
                carrier_commit=exec_tip,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref="refs/heads/release-candidates",
            )
        assert target.exists() or True


class TestCarrierRefStability:
    """Two-observation carrier-ref stability: fail closed on movement."""

    def _carrier_allowlist_ref(self):
        return "refs/heads/release-candidates"

    def _snapshot_refs(self, repo: Path):
        head = git(repo, "rev-parse", "HEAD")
        refs = subprocess.run(
            ["git", "-C", str(repo), "for-each-ref"], capture_output=True, text=True,
            check=True,
        ).stdout
        status = subprocess.run(
            ["git", "-C", str(repo), "status", "--porcelain=v1"],
            capture_output=True, text=True, check=True,
        ).stdout
        return head, refs, status

    def _later_tip(self, repo: Path, tmp_path: Path):
        second = make_synth_bundle(tmp_path, SYNTH_CANDIDATE_2, name="stab-later")
        commit_carrier_bundle(repo, "release-candidates", SYNTH_CANDIDATE_2, second)
        git(repo, "checkout", "--quiet", "main")
        return git(repo, "rev-parse", "refs/heads/release-candidates")

    def _unrelated_tip(self, repo: Path):
        git(repo, "checkout", "--quiet", "--orphan", "stab-unrelated")
        git(repo, "rm", "--quiet", "-rf", ".")
        (repo / "unrelated.txt").write_text("unrelated\n")
        git(repo, "add", "unrelated.txt")
        git(repo, "commit", "--quiet", "-m", "unrelated")
        tip = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "--quiet", "main")
        return tip

    def _fake_checked(self, monkeypatch, real_checked, ref, tips=None, failures=None):
        calls: list[str] = []
        tips = list(tips or [])
        failures = dict(failures or {})

        def fake(repo_path, *args, **kwargs):
            if (
                len(args) == 3
                and args[0] == "rev-parse"
                and args[1] == "--verify"
                and args[2] == ref
            ):
                calls.append(args[2])
                index = len(calls) - 1
                if index in failures:
                    mode = failures[index]
                    if mode == "nonzero":
                        class Failed:
                            returncode = 1
                            stdout = b""
                            stderr = b"boom"

                        return Failed()
                    if mode == "malformed":
                        class Malformed:
                            returncode = 0
                            stdout = b"not-a-commit\n"
                            stderr = b""

                        return Malformed()
                if index < len(tips):
                    tip = tips[index]

                    class Resolved:
                        returncode = 0
                        stdout = (tip + "\n").encode()
                        stderr = b""

                    return Resolved()
            return real_checked(repo_path, *args, **kwargs)

        monkeypatch.setattr(
            "scripts.candidate_authority._checked_git", fake
        )
        return calls

    def test_stable_ref_passes(self, tmp_path):
        import scripts.candidate_authority as authority

        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        binding = authority.verify_carrier_binding(
            repo,
            carrier_commit=carrier,
            candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest,
            source_commit=manifest["source"]["commit"],
            carrier_ref=self._carrier_allowlist_ref(),
        )
        assert binding.carrier_commit == carrier

    def test_movement_to_descendant_fails_closed(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        later = self._later_tip(repo, tmp_path)
        assert later != carrier
        before = self._snapshot_refs(repo)
        calls = self._fake_checked(
            monkeypatch, authority._checked_git,
            self._carrier_allowlist_ref(), tips=[carrier, later],
        )
        with pytest.raises(AuthorityError, match="moved|disappear|resolve"):
            authority.verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref=self._carrier_allowlist_ref(),
            )
        assert calls == [self._carrier_allowlist_ref()] * 2
        assert self._snapshot_refs(repo) == before

    def test_movement_to_unrelated_fails_closed(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        outsider = self._unrelated_tip(repo)
        before = self._snapshot_refs(repo)
        calls = self._fake_checked(
            monkeypatch, authority._checked_git,
            self._carrier_allowlist_ref(), tips=[carrier, outsider],
        )
        with pytest.raises(AuthorityError, match="moved|disappear|resolve|governed"):
            authority.verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref=self._carrier_allowlist_ref(),
            )
        assert len(calls) == 2
        assert all(ref == self._carrier_allowlist_ref() for ref in calls)
        assert self._snapshot_refs(repo) == before

    def test_second_resolution_nonzero_fails_closed(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        calls = self._fake_checked(
            monkeypatch, authority._checked_git,
            self._carrier_allowlist_ref(), tips=[carrier], failures={1: "nonzero"},
        )
        with pytest.raises(AuthorityError):
            authority.verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref=self._carrier_allowlist_ref(),
            )
        assert len(calls) == 2

    def test_second_resolution_malformed_fails_closed(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        calls = self._fake_checked(
            monkeypatch, authority._checked_git,
            self._carrier_allowlist_ref(), tips=[carrier], failures={1: "malformed"},
        )
        with pytest.raises(AuthorityError):
            authority.verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref=self._carrier_allowlist_ref(),
            )
        assert len(calls) == 2

    def test_no_retry_and_same_ref_both_observations(self, tmp_path, monkeypatch):
        import scripts.candidate_authority as authority

        repo, _bundle, manifest, digest, carrier, _main, _record = setup_authority_repo(
            tmp_path
        )
        later = self._later_tip(repo, tmp_path)
        calls = self._fake_checked(
            monkeypatch, authority._checked_git,
            self._carrier_allowlist_ref(), tips=[carrier, later],
        )
        with pytest.raises(AuthorityError):
            authority.verify_carrier_binding(
                repo,
                carrier_commit=carrier,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                source_commit=manifest["source"]["commit"],
                carrier_ref=self._carrier_allowlist_ref(),
            )
        assert calls == [self._carrier_allowlist_ref()] * 2

    def test_later_tip_present_before_operation_still_passes(self, tmp_path):
        repo, _bundle, _manifest, digest, carrier, main, _record = setup_authority_repo(
            tmp_path
        )
        second = make_synth_bundle(tmp_path, SYNTH_CANDIDATE_2, name="stab-pre")
        commit_carrier_bundle(repo, "release-candidates", SYNTH_CANDIDATE_2, second)
        git(repo, "checkout", "--quiet", "main")
        result = authorize_production_candidate(
            repo,
            main_commit=main,
            candidate_id=SYNTH_CANDIDATE,
            manifest_sha256=digest,
            carrier_ref=self._carrier_allowlist_ref(),
        )
        assert result.carrier_commit == carrier
        assert result.production_promotion_authorized is False

    def test_authorize_movement_fails_closed_without_partial_result(
        self, tmp_path, monkeypatch
    ):
        import scripts.candidate_authority as authority

        repo, _bundle, _manifest, digest, carrier, main, _record = setup_authority_repo(
            tmp_path
        )
        later = self._later_tip(repo, tmp_path)
        before = self._snapshot_refs(repo)
        calls = self._fake_checked(
            monkeypatch, authority._checked_git,
            self._carrier_allowlist_ref(),
            tips=[carrier, carrier, carrier, later],
        )
        with pytest.raises(AuthorityError, match="moved|disappear|resolve"):
            authority.authorize_production_candidate(
                repo,
                main_commit=main,
                candidate_id=SYNTH_CANDIDATE,
                manifest_sha256=digest,
                carrier_ref=self._carrier_allowlist_ref(),
            )
        assert 2 <= len(calls) <= 4
        assert all(ref == self._carrier_allowlist_ref() for ref in calls)
        assert self._snapshot_refs(repo) == before

    def test_no_production_movement_hook_in_cli(self):
        import scripts.candidate_authority as authority

        source = (REPO_ROOT / "scripts" / "candidate_authority.py").read_text(
            encoding="utf-8"
        )
        assert "--simulate-movement" not in source
        assert "simulate_movement" not in source
        parser = authority.build_parser()
        actions = set()
        for action in parser._actions:
            actions.add(action.dest)
            if hasattr(action, "choices"):
                continue
        help_text = parser.format_help()
        assert "simulate" not in help_text.lower()
        assert "movement" not in help_text.lower() or "moved during" not in help_text.lower()


class TestLockTimingTypeSafety:
    def _lock(self, **overrides):
        record = {
            "schema_version": 1,
            "lock_id": "synth-lock-1",
            "candidate_id": SYNTH_CANDIDATE,
            "manifest_sha256": "a" * 64,
            "holder": "synth-operator",
            "status": "active",
        }
        record.update(overrides)
        return record

    def _classify(self, **timing):
        return classify_lock(
            self._lock(),
            requested_candidate_id=SYNTH_CANDIDATE,
            requested_manifest_sha256="a" * 64,
            **timing,
        )

    def test_valid_zero(self):
        assert self._classify(stale_seconds=0, heartbeat_age_seconds=0).state == "active"

    def test_valid_positive_fresh(self):
        assert self._classify(
            stale_seconds=3600, heartbeat_age_seconds=100
        ).state == "active"

    def test_valid_positive_stale(self):
        assert self._classify(
            stale_seconds=3600, heartbeat_age_seconds=7200
        ).state == "stale-requires-review"

    @pytest.mark.parametrize("bad", [True, False])
    def test_bool_rejected_for_stale(self, bad):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=bad, heartbeat_age_seconds=0)

    @pytest.mark.parametrize("bad", [True, False])
    def test_bool_rejected_for_age(self, bad):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=3600, heartbeat_age_seconds=bad)

    @pytest.mark.parametrize("bad", ["0", "3600", "7200"])
    def test_numeric_string_rejected_for_stale(self, bad):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=bad, heartbeat_age_seconds=0)

    @pytest.mark.parametrize("bad", ["0", "100", "7200"])
    def test_numeric_string_rejected_for_age(self, bad):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=3600, heartbeat_age_seconds=bad)

    @pytest.mark.parametrize("bad", [0.0, 1.0, 3600.0, 7200.0])
    def test_float_rejected_for_stale(self, bad):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=bad, heartbeat_age_seconds=0)

    @pytest.mark.parametrize("bad", [0.0, 1.0, 100.0, 7200.0])
    def test_float_rejected_for_age(self, bad):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=3600, heartbeat_age_seconds=bad)

    def test_negative_stale_rejected(self):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=-1, heartbeat_age_seconds=0)

    def test_negative_age_rejected(self):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=3600, heartbeat_age_seconds=-1)

    def test_none_means_no_hint(self):
        assert self._classify().state == "active"
        assert self._classify(stale_seconds=None, heartbeat_age_seconds=None).state == (
            "active"
        )

    def test_single_sided_valid_int_skips_staleness(self):
        assert self._classify(stale_seconds=3600).state == "active"
        assert self._classify(heartbeat_age_seconds=7200).state == "active"

    def test_single_sided_malformed_still_rejected(self):
        with pytest.raises(GuardError):
            self._classify(stale_seconds=True)
        with pytest.raises(GuardError):
            self._classify(heartbeat_age_seconds="7200")

    def test_malformed_yields_guard_error_not_type_error(self):
        for timing in (
            {"stale_seconds": "3600", "heartbeat_age_seconds": 7200},
            {"stale_seconds": 3600, "heartbeat_age_seconds": 7200.0},
            {"stale_seconds": True, "heartbeat_age_seconds": 7200},
        ):
            try:
                self._classify(**timing)
            except GuardError:
                pass
            except TypeError as exc:  # pragma: no cover - must not happen
                pytest.fail(f"TypeError escaped instead of GuardError: {exc}")
            else:  # pragma: no cover - must not pass
                pytest.fail("malformed timing hint was accepted")
