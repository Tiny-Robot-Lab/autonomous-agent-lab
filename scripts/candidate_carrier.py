#!/usr/bin/env python3
"""Append-only ``release-candidates`` carrier publication.

ADR-0016 Increment 2: Native Multi-Platform GHCR Publication.

Layered append-only model (approved D9):

- GitHub repository rules block deletion and non-fast-forward updates of the
  ``release-candidates`` branch (a human-configured ruleset).
- This tool enforces everything GitHub cannot: before any push it audits the
  complete carrier history and refuses to publish unless every commit, the
  root included, is a linear, add-only commit that introduces exactly one new
  ``candidates/<candidate_id>/`` directory containing exactly the governed
  Candidate Bundle files with regular-file mode.

Bootstrap (approved): there is no README or empty bootstrap commit. When the
branch does not exist (``git ls-remote --exit-code`` returns exactly 2), the
first Candidate Bundle becomes the orphan root commit. Any other ``ls-remote``
failure fails closed.

Publication never force-pushes. A stale tip is rejected by Git as a
non-fast-forward. A retry for an already-published candidate is a no-op only
when the existing directory is byte-identical; otherwise it fails closed.

The carrier commit is publication evidence. It is not acceptance and not
deployment authority. This tool never creates acceptance records, tags, or
releases.

Admission versus preservation: the newly appended candidate receives full
current validation (``verify_bundle_for_current_admission``). Existing
immutable entries receive preservation verification only
(``verify_existing_carrier_entry``): their bytes, hashes, inventory, and
append-only position are re-proven, but their stored release Compose is
never reinterpreted with semantic rules introduced after publication.
Preservation is not acceptance and never makes a historical entry
deployable. Publication success additionally requires the durable remote
postcondition (``verify_published_carrier``): the remote branch head must
equal the pushed commit with byte-identical candidate content.
"""

from __future__ import annotations

import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import argparse
import io
import os
import subprocess
import tarfile
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass

from scripts.candidate_manifest import (
    CARRIER_ROOT,
    GOVERNED_BUNDLE_FILES,
    CarrierError,
    ManifestError,
    candidate_directory_name,
    validate_candidate_id,
)
from scripts.candidate_release import (
    BundleError,
    ReleaseComposeError,
    check_carrier_update,
    verify_bundle_for_current_admission,
    verify_existing_carrier_entry,
)

CARRIER_BRANCH = "release-candidates"
_REGULAR_FILE_MODE = "100644"
_NULL_MODE = "000000"


@dataclass(frozen=True)
class PublicationResult:
    candidate_id: str
    manifest_sha256: str
    carrier_commit: str
    created: bool


def _git(
    repo: Path,
    *args: str,
    env: dict[str, str] | None = None,
    stdin: bytes | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[bytes]:
    completed = subprocess.run(
        ["git", "-C", str(repo), *args],
        input=stdin,
        capture_output=True,
        env={**os.environ, **(env or {})},
        check=False,
    )
    if check and completed.returncode != 0:
        detail = completed.stderr.decode("utf-8", errors="replace").strip().splitlines()
        raise CarrierError(f"git {args[0]} failed: {detail[-1] if detail else 'no detail'}")
    return completed


def _out(repo: Path, *args: str, **kwargs) -> str:
    return _git(repo, *args, **kwargs).stdout.decode("utf-8").strip()


def remote_tip(repo: Path, *, remote: str, branch: str = CARRIER_BRANCH) -> str | None:
    """Return the remote branch tip, ``None`` only when the branch is absent."""
    ref = f"refs/heads/{branch}"
    completed = _git(repo, "ls-remote", "--exit-code", remote, ref, check=False)
    if completed.returncode == 2:
        return None
    if completed.returncode != 0:
        raise CarrierError("cannot determine the carrier tip (ls-remote failed); refusing")
    lines = completed.stdout.decode("utf-8").strip().splitlines()
    matches = [line.split("\t") for line in lines if line.endswith(f"\t{ref}")]
    if len(matches) != 1 or len(matches[0][0]) != 40:
        raise CarrierError("carrier tip is ambiguous; refusing")
    return matches[0][0]


def fetch_tip(repo: Path, *, remote: str, tip: str, branch: str = CARRIER_BRANCH) -> None:
    _git(repo, "fetch", "--no-tags", "--quiet", remote, f"refs/heads/{branch}")
    if _out(repo, "rev-parse", "FETCH_HEAD") != tip:
        raise CarrierError("carrier tip moved during fetch; refusing stale publication")


def _shallow_commits(repo: Path) -> set[str]:
    path = Path(_out(repo, "rev-parse", "--git-path", "shallow"))
    if not path.is_absolute():
        path = repo / path
    if not path.is_file():
        return set()
    return set(path.read_text(encoding="utf-8").split())


def _commit_changes(repo: Path, commit: str) -> list[tuple[str, str, str, str]]:
    raw = _git(
        repo, "diff-tree", "-r", "--root", "--no-renames", "--no-commit-id", "-z", "--raw", commit
    ).stdout
    tokens = raw.split(b"\0")
    changes: list[tuple[str, str, str, str]] = []
    index = 0
    while index < len(tokens) and tokens[index]:
        header = tokens[index].decode("utf-8")
        path = tokens[index + 1].decode("utf-8")
        old_mode, new_mode, _old, _new, status = header.lstrip(":").split(" ")
        changes.append((old_mode, new_mode, status, path))
        index += 2
    return changes


def audit_history(repo: Path, tip: str) -> list[str]:
    """Verify the carrier history is linear, add-only, one candidate per commit."""
    lines = _out(repo, "rev-list", "--reverse", "--topo-order", "--parents", tip).splitlines()
    if not lines:
        raise CarrierError("carrier history is empty")
    commits = [line.split() for line in lines]
    if _shallow_commits(repo) & {entry[0] for entry in commits}:
        raise CarrierError("carrier history is shallow; refusing an incomplete audit")
    governed = set(GOVERNED_BUNDLE_FILES)
    candidates: list[str] = []
    previous: str | None = None
    for entry in commits:
        commit, parents = entry[0], entry[1:]
        expected_parents = [] if previous is None else [previous]
        if parents != expected_parents:
            raise CarrierError(
                f"carrier commit {commit[:12]} is not linear (orphan root, single parent)"
            )
        changes = _commit_changes(repo, commit)
        candidate_ids = set()
        relatives = set()
        for old_mode, new_mode, status, path in changes:
            if status != "A" or old_mode != _NULL_MODE:
                raise CarrierError(
                    f"carrier commit {commit[:12]} modifies or deletes existing content: {path}"
                )
            if new_mode != _REGULAR_FILE_MODE:
                raise CarrierError(f"carrier commit {commit[:12]} adds a non-regular file: {path}")
            parts = path.split("/", 2)
            if len(parts) != 3 or parts[0] != CARRIER_ROOT:
                raise CarrierError(
                    f"carrier commit {commit[:12]} adds content outside candidates/<id>/: {path}"
                )
            try:
                candidate_ids.add(validate_candidate_id(parts[1]))
            except ManifestError as exc:
                raise CarrierError(f"carrier commit {commit[:12]}: {exc}") from exc
            relatives.add(parts[2])
        if len(candidate_ids) != 1:
            raise CarrierError(
                f"carrier commit {commit[:12]} must add exactly one candidate directory"
            )
        (candidate_id,) = candidate_ids
        if candidate_id in candidates:
            raise CarrierError(
                f"carrier commit {commit[:12]} extends existing candidate {candidate_id}"
            )
        if relatives != governed:
            raise CarrierError(
                f"carrier commit {commit[:12]} does not add exactly the governed bundle files"
            )
        candidates.append(candidate_id)
        previous = commit
    return candidates


def materialize(repo: Path, commit: str, destination: Path) -> None:
    """Extract a carrier commit's tree for read-only Increment 1 checks."""
    archive = _git(repo, "archive", "--format=tar", commit).stdout
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as tar:
        tar.extractall(destination, filter="data")


def prepare_commit(
    repo: Path,
    *,
    tip: str | None,
    candidate_id: str,
    bundle_dir: Path,
) -> tuple[str | None, str]:
    """Create (but do not push) the carrier commit for one candidate.

    Returns ``(commit, manifest_sha256)``; ``commit`` is ``None`` when the
    candidate is already published byte-identically (an idempotent retry).
    """
    validated_id = validate_candidate_id(candidate_id)
    try:
        verified = verify_bundle_for_current_admission(bundle_dir)
    except (BundleError, ManifestError, ReleaseComposeError) as exc:
        raise CarrierError(f"bundle failed verification: {exc}") from exc
    if verified.candidate_id != validated_id:
        raise CarrierError("bundle candidate_id differs from the requested candidate_id")
    existing: list[str] = []
    if tip is not None:
        existing = audit_history(repo, tip)
        with tempfile.TemporaryDirectory(prefix="carrier-") as scratch:
            root = Path(scratch)
            materialize(repo, tip, root)
            for other in existing:
                try:
                    verify_existing_carrier_entry(
                        root / candidate_directory_name(other), expected_candidate_id=other
                    )
                except (BundleError, ManifestError, ReleaseComposeError) as exc:
                    raise CarrierError(f"existing candidate {other} fails verification") from exc
            check_carrier_update(root, candidate_id=validated_id, bundle_dir=bundle_dir)
        if validated_id in existing:
            return None, verified.manifest_sha256
    with tempfile.TemporaryDirectory(prefix="carrier-index-") as scratch:
        env = {"GIT_INDEX_FILE": str(Path(scratch) / "index")}
        if tip is None:
            _git(repo, "read-tree", "--empty", env=env)
        else:
            _git(repo, "read-tree", tip, env=env)
        prefix = candidate_directory_name(validated_id)
        for relative in GOVERNED_BUNDLE_FILES:
            blob = _out(repo, "hash-object", "-w", "--no-filters", str(bundle_dir / relative))
            _git(
                repo,
                "update-index",
                "--add",
                "--cacheinfo",
                f"{_REGULAR_FILE_MODE},{blob},{prefix}/{relative}",
                env=env,
            )
        tree = _out(repo, "write-tree", env=env)
    message = (
        f"candidate {validated_id}\n\n"
        f"manifest_sha256: {verified.manifest_sha256}\n\n"
        "Candidate publication evidence only. This commit is not human acceptance\n"
        "and does not authorize deployment.\n"
    )
    parents = [] if tip is None else ["-p", tip]
    commit = _out(repo, "commit-tree", tree, *parents, stdin=message.encode("utf-8"))
    published = audit_history(repo, commit)
    if published != [*existing, validated_id]:
        raise CarrierError("prepared carrier commit does not append exactly one candidate")
    return commit, verified.manifest_sha256


def push_commit(repo: Path, *, remote: str, commit: str, branch: str = CARRIER_BRANCH) -> None:
    """Push without force; Git rejects stale tips as non-fast-forward."""
    completed = _git(
        repo, "push", "--porcelain", remote, f"{commit}:refs/heads/{branch}", check=False
    )
    if completed.returncode != 0:
        raise CarrierError(
            "carrier push was rejected (stale tip, concurrent publication, or branch "
            "protection); nothing was overwritten"
        )
    if remote_tip(repo, remote=remote, branch=branch) != commit:
        raise CarrierError("carrier tip after push differs from the published commit")


def verify_published_carrier(
    repo: Path,
    *,
    remote: str,
    commit: str,
    candidate_id: str,
    bundle_dir: Path,
    manifest_sha256: str,
    previous_tip: str | None,
    previous_candidates: list[str],
    branch: str = CARRIER_BRANCH,
) -> None:
    """Prove the durable remote carrier advanced to exactly the pushed commit.

    A local carrier commit is never publication success on its own: this
    postcondition fails closed unless the remote ``release-candidates``
    head equals the pushed commit, the fetched remote history appends
    exactly the new candidate, the remote candidate bytes equal the locally
    verified bundle bytes with the same manifest digest, and every
    pre-existing carrier entry remains byte-identical. An absent, stale, or
    concurrently moved remote tip fails; nothing here force-pushes.
    """
    validated_id = validate_candidate_id(candidate_id)
    final = remote_tip(repo, remote=remote, branch=branch)
    if final != commit:
        raise CarrierError(
            "remote carrier did not advance to the published commit "
            "(absent, stale, or concurrently moved tip); refusing success"
        )
    fetch_tip(repo, remote=remote, tip=commit, branch=branch)
    published = audit_history(repo, commit)
    if published != [*previous_candidates, validated_id]:
        raise CarrierError("remote carrier history does not append exactly the new candidate")
    with tempfile.TemporaryDirectory(prefix="carrier-post-") as scratch:
        root = Path(scratch) / "new"
        root.mkdir()
        materialize(repo, commit, root)
        try:
            preserved = verify_existing_carrier_entry(
                root / candidate_directory_name(validated_id),
                expected_candidate_id=validated_id,
            )
        except (BundleError, ManifestError, ReleaseComposeError) as exc:
            raise CarrierError(f"remote candidate {validated_id} fails verification") from exc
        if preserved.manifest_sha256 != manifest_sha256:
            raise CarrierError("remote candidate manifest digest differs from the local bundle")
        for relative in GOVERNED_BUNDLE_FILES:
            local_bytes = (bundle_dir / relative).read_bytes()
            remote_bytes = (root / candidate_directory_name(validated_id) / relative).read_bytes()
            if local_bytes != remote_bytes:
                raise CarrierError(f"remote candidate bytes differ from the local bundle: {relative}")
        if previous_tip is not None:
            old_root = Path(scratch) / "old"
            old_root.mkdir()
            materialize(repo, previous_tip, old_root)
            for other in previous_candidates:
                for relative in GOVERNED_BUNDLE_FILES:
                    before = (old_root / candidate_directory_name(other) / relative).read_bytes()
                    after = (root / candidate_directory_name(other) / relative).read_bytes()
                    if before != after:
                        raise CarrierError(
                            f"pre-existing carrier entry changed during publication: "
                            f"{candidate_directory_name(other)}/{relative}"
                        )


def publish(
    repo: Path,
    *,
    remote: str,
    candidate_id: str,
    bundle_dir: Path,
    branch: str = CARRIER_BRANCH,
) -> PublicationResult:
    tip = remote_tip(repo, remote=remote, branch=branch)
    if tip is not None:
        fetch_tip(repo, remote=remote, tip=tip, branch=branch)
    commit, manifest_sha256 = prepare_commit(
        repo, tip=tip, candidate_id=candidate_id, bundle_dir=bundle_dir
    )
    if commit is None:
        assert tip is not None
        return PublicationResult(candidate_id, manifest_sha256, tip, created=False)
    existing = audit_history(repo, tip) if tip is not None else []
    push_commit(repo, remote=remote, commit=commit, branch=branch)
    verify_published_carrier(
        repo,
        remote=remote,
        commit=commit,
        candidate_id=candidate_id,
        bundle_dir=bundle_dir,
        manifest_sha256=manifest_sha256,
        previous_tip=tip,
        previous_candidates=existing,
        branch=branch,
    )
    return PublicationResult(candidate_id, manifest_sha256, commit, created=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="candidate-carrier",
        description="ADR-0016 Increment 2 append-only release-candidates carrier",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    audit = sub.add_parser("audit", help="audit carrier history (read-only)")
    audit.add_argument("--repo", default=".")
    audit.add_argument("--ref", required=True)
    pub = sub.add_parser("publish", help="append one verified bundle to the carrier")
    pub.add_argument("--repo", default=".")
    pub.add_argument("--remote", default="origin")
    pub.add_argument("--candidate-id", required=True)
    pub.add_argument("--bundle-dir", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "audit":
            candidates = audit_history(Path(args.repo), args.ref)
            print(f"carrier history: {len(candidates)} append-only candidate commit(s)")
        else:
            result = publish(
                Path(args.repo),
                remote=args.remote,
                candidate_id=args.candidate_id,
                bundle_dir=Path(args.bundle_dir),
            )
            state = "published" if result.created else "already published (byte-identical)"
            print(f"candidate_id: {result.candidate_id}")
            print(f"manifest_sha256: {result.manifest_sha256}")
            print(f"carrier_commit: {result.carrier_commit}")
            print(f"carrier: {state}")
    except (CarrierError, ManifestError, BundleError, ReleaseComposeError) as exc:
        print(f"candidate-carrier: error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
