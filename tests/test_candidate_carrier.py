"""ADR-0016 Increment 2 append-only release-candidates carrier tests.

Deterministic and offline: every "remote" is a local bare Git repository in
``tmp_path``. No GitHub, no network, no real ``release-candidates`` branch.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from scripts.candidate_bundle import main as bundle_main
from scripts.candidate_carrier import (
    CARRIER_BRANCH,
    audit_history,
    prepare_commit,
    publish,
    push_commit,
    remote_tip,
    verify_published_carrier,
)
from scripts.candidate_manifest import (
    GOVERNED_BUNDLE_FILES,
    CarrierError,
    canonical_manifest_bytes,
    validate_manifest,
)
from scripts.candidate_publication import (
    approved_redis_reference,
    generate_bundle_argv,
    select_candidate,
)
from tests.candidate_publication_support import (
    COMPONENTS,
    PACKAGE_REPOSITORIES,
    SELECT_ARGS,
    SOURCE_COMMIT,
    SOURCE_COMPOSE,
    SUPPORT_DIR,
    IndexRecord,
    assemble_publication,
    digest,
    downgrade_bundle_to_historical_mounts,
    redis_children,
    smoke_for,
)

REF = f"refs/heads/{CARRIER_BRANCH}"


@pytest.fixture(autouse=True)
def isolated_git(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for prefix in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{prefix}_NAME", "carrier-test")
        monkeypatch.setenv(f"GIT_{prefix}_EMAIL", "carrier-test@example.invalid")


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


@pytest.fixture()
def repos(tmp_path: Path) -> tuple[Path, Path]:
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--quiet", "--bare", str(remote)], check=True)
    work = tmp_path / "work"
    subprocess.run(["git", "init", "--quiet", str(work)], check=True)
    git(work, "remote", "add", "origin", str(remote))
    return remote, work


def make_bundle(tmp_path: Path, run_id: str, *, salt: str = "") -> tuple[str, Path]:
    selection = select_candidate(**{**SELECT_ARGS, "run_id": run_id})
    candidate_id = selection["candidate_id"]
    records = [
        IndexRecord(
            component=name,
            repository=PACKAGE_REPOSITORIES[name],
            index_digest=digest(f"{run_id}{salt}-{name}-index"),
            linux_amd64_digest=digest(f"{run_id}{salt}-{name}-amd64"),
            linux_arm64_digest=digest(f"{run_id}{salt}-{name}-arm64"),
        )
        for name in COMPONENTS
    ]
    publication = assemble_publication(
        candidate_id=candidate_id, source_commit=SOURCE_COMMIT, records=records
    )
    output = tmp_path / f"bundles{salt}" / run_id / "candidates" / candidate_id
    argv = generate_bundle_argv(
        selection=selection,
        publication=publication,
        redis_reference=approved_redis_reference(SOURCE_COMPOSE),
        redis_children=redis_children(),
        smoke_evidence=[smoke_for(publication, name) for name in COMPONENTS],
        output_dir=str(output),
        source_compose=str(SOURCE_COMPOSE),
        support_dir=str(SUPPORT_DIR),
    )
    assert bundle_main(argv) == 0
    return candidate_id, output


def seed_commit(remote: Path, tmp_path: Path, files: dict[str, bytes], *, orphan: bool) -> str:
    """Write an arbitrary commit to the remote carrier branch (adversarial setup)."""
    seed = tmp_path / "seed"
    if not seed.exists():
        subprocess.run(["git", "clone", "--quiet", str(remote), str(seed)], check=True)
    if orphan:
        git(seed, "checkout", "--quiet", "--orphan", CARRIER_BRANCH)
        git(seed, "rm", "-rf", "--quiet", "--ignore-unmatch", ".")
    else:
        git(seed, "fetch", "--quiet", "origin", CARRIER_BRANCH)
        git(seed, "checkout", "--quiet", "-B", CARRIER_BRANCH, "FETCH_HEAD")
    for relative, content in files.items():
        target = seed / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    git(seed, "add", "-A")
    git(seed, "commit", "--quiet", "--allow-empty", "-m", "seed")
    git(seed, "push", "--quiet", "--force", "origin", f"HEAD:{REF}")
    return git(seed, "rev-parse", "HEAD")


def bundle_files(candidate_id: str, bundle: Path) -> dict[str, bytes]:
    return {
        f"candidates/{candidate_id}/{relative}": (bundle / relative).read_bytes()
        for relative in GOVERNED_BUNDLE_FILES
    }


# --- bootstrap and append ------------------------------------------------------------


def test_first_candidate_becomes_the_orphan_root_commit(repos, tmp_path: Path) -> None:
    remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    assert remote_tip(work, remote="origin") is None
    result = publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    assert result.created is True
    assert git(remote, "rev-parse", REF) == result.carrier_commit
    assert git(remote, "rev-list", "--parents", "-n", "1", REF) == result.carrier_commit
    tree = git(remote, "ls-tree", "-r", "--name-only", REF).splitlines()
    assert sorted(tree) == sorted(f"candidates/{candidate_id}/{f}" for f in GOVERNED_BUNDLE_FILES)
    assert "README" not in " ".join(tree)
    message = git(remote, "log", "-1", "--format=%B", REF)
    assert result.manifest_sha256 in message
    assert "not human acceptance" in message


def test_second_candidate_appends_linearly(repos, tmp_path: Path) -> None:
    remote, work = repos
    first_id, first = make_bundle(tmp_path, "1001")
    second_id, second = make_bundle(tmp_path, "1002")
    root = publish(work, remote="origin", candidate_id=first_id, bundle_dir=first).carrier_commit
    tip = publish(work, remote="origin", candidate_id=second_id, bundle_dir=second).carrier_commit
    assert git(remote, "rev-parse", f"{tip}^") == root
    assert audit_history(work, tip) == [first_id, second_id]


def test_byte_identical_retry_is_a_no_op(repos, tmp_path: Path) -> None:
    remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    first = publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    retry = publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    assert retry.created is False
    assert retry.carrier_commit == first.carrier_commit
    assert git(remote, "rev-parse", REF) == first.carrier_commit


def test_same_id_different_content_retry_fails(repos, tmp_path: Path) -> None:
    remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    tip = publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    _, different = make_bundle(tmp_path, "1001", salt="-rebuilt")
    with pytest.raises(CarrierError, match="must not be rewritten"):
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=different)
    assert git(remote, "rev-parse", REF) == tip.carrier_commit


# --- stale tips and concurrency ------------------------------------------------------------


def test_stale_carrier_tip_publication_is_rejected(repos, tmp_path: Path) -> None:
    remote, work = repos
    first_id, first = make_bundle(tmp_path, "1001")
    publish(work, remote="origin", candidate_id=first_id, bundle_dir=first)
    stale_tip = remote_tip(work, remote="origin")
    second_id, second = make_bundle(tmp_path, "1002")
    stale_commit, _ = prepare_commit(
        work, tip=stale_tip, candidate_id=second_id, bundle_dir=second
    )
    third_id, third = make_bundle(tmp_path, "1003")
    winner = publish(work, remote="origin", candidate_id=third_id, bundle_dir=third)
    with pytest.raises(CarrierError, match="rejected"):
        push_commit(work, remote="origin", commit=stale_commit)
    assert git(remote, "rev-parse", REF) == winner.carrier_commit


def test_concurrent_bootstrap_cannot_overwrite_first_root(repos, tmp_path: Path) -> None:
    remote, work = repos
    first_id, first = make_bundle(tmp_path, "1001")
    second_id, second = make_bundle(tmp_path, "1002")
    first_root, _ = prepare_commit(work, tip=None, candidate_id=first_id, bundle_dir=first)
    second_root, _ = prepare_commit(work, tip=None, candidate_id=second_id, bundle_dir=second)
    push_commit(work, remote="origin", commit=first_root)
    with pytest.raises(CarrierError, match="rejected"):
        push_commit(work, remote="origin", commit=second_root)
    assert git(remote, "rev-parse", REF) == first_root


def test_unreachable_remote_is_not_treated_as_absent_branch(tmp_path: Path) -> None:
    work = tmp_path / "work"
    subprocess.run(["git", "init", "--quiet", str(work)], check=True)
    git(work, "remote", "add", "origin", str(tmp_path / "missing.git"))
    with pytest.raises(CarrierError, match="ls-remote failed"):
        remote_tip(work, remote="origin")


# --- history audit refusals -------------------------------------------------------------------


def test_readme_bootstrap_commit_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    seed_commit(remote, tmp_path, {"README.md": b"carrier\n"}, orphan=True)
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    with pytest.raises(CarrierError, match="outside candidates"):
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)


def test_empty_bootstrap_commit_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    seed_commit(remote, tmp_path, {}, orphan=True)
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    with pytest.raises(CarrierError, match="exactly one candidate directory"):
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)


def test_existing_candidate_rewrite_in_history_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    first_id, first = make_bundle(tmp_path, "1001")
    publish(work, remote="origin", candidate_id=first_id, bundle_dir=first)
    rewritten = {f"candidates/{first_id}/runtime-support/redis-healthcheck.sh": b"exit 0\n"}
    seed_commit(remote, tmp_path, rewritten, orphan=False)
    second_id, second = make_bundle(tmp_path, "1002")
    with pytest.raises(CarrierError, match="modifies or deletes existing content"):
        publish(work, remote="origin", candidate_id=second_id, bundle_dir=second)


def test_existing_candidate_inventory_extension_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    first_id, first = make_bundle(tmp_path, "1001")
    publish(work, remote="origin", candidate_id=first_id, bundle_dir=first)
    extension = {f"candidates/{first_id}/acceptance-record.json": b"{}\n"}
    seed_commit(remote, tmp_path, extension, orphan=False)
    second_id, second = make_bundle(tmp_path, "1002")
    with pytest.raises(CarrierError):
        publish(work, remote="origin", candidate_id=second_id, bundle_dir=second)


def test_incomplete_candidate_commit_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    files = bundle_files(candidate_id, bundle)
    files.pop(f"candidates/{candidate_id}/SHA256SUMS")
    seed_commit(remote, tmp_path, files, orphan=True)
    other_id, other = make_bundle(tmp_path, "1002")
    with pytest.raises(CarrierError, match="exactly the governed bundle files"):
        publish(work, remote="origin", candidate_id=other_id, bundle_dir=other)


def test_symlink_in_carrier_history_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    seed_commit(remote, tmp_path, bundle_files(candidate_id, bundle), orphan=True)
    seed = tmp_path / "seed"
    link = seed / "candidates" / "20261206-86d7f16d35c9-r1002"
    link.mkdir(parents=True)
    (link / "SHA256SUMS").symlink_to("/etc/passwd")
    git(seed, "add", "-A")
    git(seed, "commit", "--quiet", "-m", "symlink")
    git(seed, "push", "--quiet", "origin", f"HEAD:{REF}")
    other_id, other = make_bundle(tmp_path, "1003")
    with pytest.raises(CarrierError, match="non-regular file"):
        publish(work, remote="origin", candidate_id=other_id, bundle_dir=other)


def test_merge_commit_in_history_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    first_id, first = make_bundle(tmp_path, "1001")
    root = publish(work, remote="origin", candidate_id=first_id, bundle_dir=first).carrier_commit
    seed = tmp_path / "seed"
    subprocess.run(["git", "clone", "--quiet", "-b", CARRIER_BRANCH, str(remote), str(seed)],
                   check=True)
    second_id, second = make_bundle(tmp_path, "1002")
    git(seed, "checkout", "--quiet", "-b", "side", root)
    shutil.copytree(second, seed / "candidates" / second_id)
    git(seed, "add", "-A")
    git(seed, "commit", "--quiet", "-m", "side")
    git(seed, "checkout", "--quiet", CARRIER_BRANCH)
    git(seed, "commit", "--quiet", "--allow-empty", "-m", "empty")
    git(seed, "merge", "--quiet", "--no-ff", "--no-edit", "side")
    git(seed, "push", "--quiet", "origin", f"HEAD:{REF}")
    third_id, third = make_bundle(tmp_path, "1003")
    with pytest.raises(CarrierError):
        publish(work, remote="origin", candidate_id=third_id, bundle_dir=third)


def test_shallow_history_is_refused(repos, tmp_path: Path) -> None:
    remote, work = repos
    for run_id in ("1001", "1002"):
        candidate_id, bundle = make_bundle(tmp_path, run_id)
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    shallow = tmp_path / "shallow"
    subprocess.run(
        ["git", "clone", "--quiet", "--depth", "1", "-b", CARRIER_BRANCH,
         f"file://{remote}", str(shallow)],
        check=True,
    )
    with pytest.raises(CarrierError, match="shallow"):
        audit_history(shallow, "HEAD")


# --- bundle refusals ----------------------------------------------------------------------------


@pytest.mark.parametrize("candidate_id", ["../escape", "candidates/x", ".hidden", "a/../b"])
def test_carrier_path_traversal_is_refused(repos, tmp_path: Path, candidate_id: str) -> None:
    _, work = repos
    _, bundle = make_bundle(tmp_path, "1001")
    with pytest.raises(Exception, match="candidate_id"):
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)


def test_missing_bundle_file_is_refused(repos, tmp_path: Path) -> None:
    _, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    (bundle / "compose.release.yaml").unlink()
    with pytest.raises(CarrierError, match="bundle failed verification"):
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    assert remote_tip(work, remote="origin") is None


def test_tampered_bundle_is_refused(repos, tmp_path: Path) -> None:
    _, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    (bundle / "runtime-support" / "users.acl.template").write_text("user default on nopass\n")
    with pytest.raises(CarrierError, match="bundle failed verification"):
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    assert remote_tip(work, remote="origin") is None


def test_bundle_carrying_acceptance_record_is_refused(repos, tmp_path: Path) -> None:
    _, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    (bundle / "acceptance-record.json").write_text("{}\n")
    with pytest.raises(CarrierError, match="bundle failed verification"):
        publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)


def test_bundle_for_another_candidate_id_is_refused(repos, tmp_path: Path) -> None:
    _, work = repos
    _, bundle = make_bundle(tmp_path, "1001")
    with pytest.raises(CarrierError, match="differs from the requested"):
        publish(work, remote="origin", candidate_id="20261206-86d7f16d35c9-r9", bundle_dir=bundle)


def test_carrier_tool_never_force_pushes_tags_or_releases() -> None:
    source = (Path(__file__).resolve().parents[1] / "scripts" / "candidate_carrier.py").read_text()
    for forbidden in ("--force", "force-with-lease", "+refs/", '"tag"', "gh release", "--delete"):
        assert forbidden not in source


def make_historical_bundle(tmp_path: Path, run_id: str) -> tuple[str, Path]:
    """Build a current bundle, then downgrade it to the historical mount form."""
    candidate_id, bundle = make_bundle(tmp_path, run_id)
    downgrade_bundle_to_historical_mounts(bundle)
    return candidate_id, bundle


def remote_bytes(remote: Path, ref: str, path: str) -> bytes:
    return subprocess.run(
        ["git", "-C", str(remote), "show", f"{ref}:{path}"],
        check=True,
        capture_output=True,
    ).stdout


def remote_manifest_sha256(remote: Path, ref: str, candidate_id: str) -> str:
    raw = remote_bytes(remote, ref, f"candidates/{candidate_id}/candidate-manifest.json")
    manifest = validate_manifest(json.loads(raw.decode("utf-8")))
    return hashlib.sha256(canonical_manifest_bytes(manifest)).hexdigest()


# --- historical preservation versus current admission ------------------------------------


def test_historical_entry_preserved_and_current_candidate_appended(
    repos, tmp_path: Path
) -> None:
    remote, work = repos
    old_id, old_bundle = make_historical_bundle(tmp_path, "1001")
    seed_commit(remote, tmp_path, bundle_files(old_id, old_bundle), orphan=True)
    root_tip = remote_tip(work, remote="origin")
    new_id, new_bundle = make_bundle(tmp_path, "1002")
    result = publish(work, remote="origin", candidate_id=new_id, bundle_dir=new_bundle)
    assert result.created is True
    assert audit_history(work, result.carrier_commit) == [old_id, new_id]
    for relative in GOVERNED_BUNDLE_FILES:
        assert remote_bytes(remote, REF, f"candidates/{old_id}/{relative}") == (
            old_bundle / relative
        ).read_bytes()
        assert remote_bytes(remote, REF, f"candidates/{new_id}/{relative}") == (
            new_bundle / relative
        ).read_bytes()
    assert remote_manifest_sha256(remote, REF, new_id) == result.manifest_sha256
    assert git(remote, "rev-parse", f"{result.carrier_commit}^") == root_tip


def test_new_submission_with_historical_mount_form_is_rejected(repos, tmp_path: Path) -> None:
    remote, work = repos
    old_id, old_bundle = make_historical_bundle(tmp_path, "1001")
    seed_commit(remote, tmp_path, bundle_files(old_id, old_bundle), orphan=True)
    root_tip = remote_tip(work, remote="origin")
    other_id, other_bundle = make_historical_bundle(tmp_path, "1002")
    with pytest.raises(CarrierError, match="bundle failed verification"):
        publish(work, remote="origin", candidate_id=other_id, bundle_dir=other_bundle)
    assert remote_tip(work, remote="origin") == root_tip


def test_tampered_historical_entry_blocks_append(repos, tmp_path: Path) -> None:
    remote, work = repos
    old_id, old_bundle = make_historical_bundle(tmp_path, "1001")
    files = bundle_files(old_id, old_bundle)
    files[f"candidates/{old_id}/runtime-support/redis-healthcheck.sh"] = b"tampered\n"
    seed_commit(remote, tmp_path, files, orphan=True)
    root_tip = remote_tip(work, remote="origin")
    new_id, new_bundle = make_bundle(tmp_path, "1002")
    with pytest.raises(CarrierError, match="existing candidate .* fails verification"):
        publish(work, remote="origin", candidate_id=new_id, bundle_dir=new_bundle)
    assert remote_tip(work, remote="origin") == root_tip


def test_local_commit_without_push_is_not_publication_success(repos, tmp_path: Path) -> None:
    _remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    commit, _ = prepare_commit(work, tip=None, candidate_id=candidate_id, bundle_dir=bundle)
    assert commit is not None
    assert git(work, "cat-file", "-t", commit) == "commit"
    assert remote_tip(work, remote="origin") is None


# --- durable remote postcondition -----------------------------------------------------------------


def test_publish_proves_remote_bytes_and_manifest(repos, tmp_path: Path) -> None:
    remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    result = publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    assert git(remote, "rev-parse", REF) == result.carrier_commit
    for relative in GOVERNED_BUNDLE_FILES:
        assert remote_bytes(remote, REF, f"candidates/{candidate_id}/{relative}") == (
            bundle / relative
        ).read_bytes()
    assert remote_manifest_sha256(remote, REF, candidate_id) == result.manifest_sha256


def test_postcondition_rejects_unexpected_remote_advancement(repos, tmp_path: Path) -> None:
    _remote, work = repos
    first_id, first = make_bundle(tmp_path, "1001")
    first_result = publish(work, remote="origin", candidate_id=first_id, bundle_dir=first)
    second_id, second = make_bundle(tmp_path, "1002")
    publish(work, remote="origin", candidate_id=second_id, bundle_dir=second)
    with pytest.raises(CarrierError, match="did not advance"):
        verify_published_carrier(
            work,
            remote="origin",
            commit=first_result.carrier_commit,
            candidate_id=first_id,
            bundle_dir=first,
            manifest_sha256=first_result.manifest_sha256,
            previous_tip=None,
            previous_candidates=[],
        )
    assert remote_tip(work, remote="origin") != first_result.carrier_commit


def test_postcondition_rejects_absent_remote(repos, tmp_path: Path) -> None:
    _, work = repos
    _, bundle = make_bundle(tmp_path, "1001")
    with pytest.raises(CarrierError, match="did not advance"):
        verify_published_carrier(
            work,
            remote="origin",
            commit="0" * 40,
            candidate_id="20261206-86d7f16d35c9-r1001",
            bundle_dir=bundle,
            manifest_sha256="0" * 64,
            previous_tip=None,
            previous_candidates=[],
        )


def test_postcondition_rejects_byte_mismatch(repos, tmp_path: Path) -> None:
    remote, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    result = publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    tampered = tmp_path / "tampered" / "candidates" / candidate_id
    shutil.copytree(bundle, tampered)
    target = tampered / "runtime-support" / "redis-healthcheck.sh"
    target.write_bytes(target.read_bytes() + b"# tampered\n")
    with pytest.raises(CarrierError, match="bytes differ"):
        verify_published_carrier(
            work,
            remote="origin",
            commit=result.carrier_commit,
            candidate_id=candidate_id,
            bundle_dir=tampered,
            manifest_sha256=result.manifest_sha256,
            previous_tip=None,
            previous_candidates=[],
        )
    assert git(remote, "rev-parse", REF) == result.carrier_commit


def test_postcondition_rejects_manifest_digest_mismatch(repos, tmp_path: Path) -> None:
    _, work = repos
    candidate_id, bundle = make_bundle(tmp_path, "1001")
    result = publish(work, remote="origin", candidate_id=candidate_id, bundle_dir=bundle)
    with pytest.raises(CarrierError, match="manifest digest differs"):
        verify_published_carrier(
            work,
            remote="origin",
            commit=result.carrier_commit,
            candidate_id=candidate_id,
            bundle_dir=bundle,
            manifest_sha256="0" * 64,
            previous_tip=None,
            previous_candidates=[],
        )
