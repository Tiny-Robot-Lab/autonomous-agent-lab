#!/usr/bin/env python3
"""A1-S1: fail-closed release-Compose difference checker (runbook Amendment A1).

Compares two published Candidate Bundles and accepts exactly one difference
apart from ``image:`` lines: the orchestrator ``environment`` gains the bare
pass-through ``TRACE_READER_PRINCIPAL_JSON`` (generated form ``null``)
immediately after ``RUNTIME_PRINCIPALS_JSON``. Anything else fails.

Pinned identities (A1 applies to nothing else): the old bundle is the running
candidate ``20261209-3e916a199306-r48243252383`` (source ``3e916a1...``), and
the new bundle is exactly ``20261221-99f7bdf11add-r50747126308`` (source
``99f7bdf...``). Each ``compose.release.yaml`` must hash to the pinned value
and to its manifest's ``release_compose_sha256``. The two manifests must also
carry the identical Redis block, secret-contract version and ACL-template hash.

Not checked here, so mandatory independent checks remain (runbook sections 3
and 4.1): the canonical ``manifest_sha256`` (``candidate_bundle.py
verify-bundle``), the ``SHA256SUMS`` file hashes, and registry index and
``linux/arm64`` child digests. Passing this checker does not replace them.

Read-only: it reads two ``compose.release.yaml`` files and two
``candidate-manifest.json`` files, uses no secrets, no network and no host,
and writes nothing. Failure messages name paths and keys, never values.

Usage: ``.venv/bin/python -I scripts/candidate_a1_check.py OLD_BUNDLE NEW_BUNDLE``
Exit status 0 only when every check passes.
"""

from __future__ import annotations

import copy
import hashlib
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import yaml

A1_NEW_SOURCE_COMMIT = "99f7bdf11addec130b211dc1710aeb81f66a81e0"
A1_OLD_SOURCE_COMMIT = "3e916a199306b710d085a282a31b1c9e28e56095"
A1_OLD_CANDIDATE_ID = "20261209-3e916a199306-r48243252383"
A1_NEW_CANDIDATE_ID = "20261221-99f7bdf11add-r50747126308"
A1_OLD_COMPOSE_SHA256 = "bd20c1882528afa9688d205229bf062d1e7de31f6069c9e9f84eaa37c2534e9a"
A1_NEW_COMPOSE_SHA256 = "fb538660ed28611d1a1b6d9fee3a6dcb3324ec88ef9c07d2756a2d40d75d564b"
PASS_THROUGH_KEY = "TRACE_READER_PRINCIPAL_JSON"
PASS_THROUGH_SERVICE = "orchestrator"
PASS_THROUGH_AFTER = "RUNTIME_PRINCIPALS_JSON"


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects duplicate mapping keys instead of keeping the last."""

    def construct_mapping(self, node: Any, deep: bool = False) -> dict[Any, Any]:
        seen: set[Any] = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=True)
            if key in seen:
                raise yaml.YAMLError("duplicate mapping key")
            seen.add(key)
        return super().construct_mapping(node, deep)


def _canonical(value: Any) -> str:
    # JSON keeps True distinct from 1 and "" distinct from null.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=repr)


def _difference_paths(left: Any, right: Any, path: str = "$") -> list[str]:
    """Locate differences by path only; values are never reported."""
    if isinstance(left, dict) and isinstance(right, dict):
        paths: list[str] = []
        for key in sorted(set(left) | set(right), key=str):
            if key not in left or key not in right:
                paths.append(f"{path}.{key}")
            else:
                paths.extend(_difference_paths(left[key], right[key], f"{path}.{key}"))
        return paths
    if _canonical(left) != _canonical(right):
        return [path]
    return []


def compose_difference_violations(old: Any, new: Any) -> list[str]:
    """Return violations; an empty list means only the reviewed difference exists."""
    for name, document in (("old", old), ("new", new)):
        if not isinstance(document, dict) or not isinstance(document.get("services"), dict):
            return [f"{name} release Compose is not a mapping with services"]
    violations: list[str] = []
    for name, document in (("old", old), ("new", new)):
        for service, definition in document["services"].items():
            if not isinstance(definition, dict) or not isinstance(definition.get("image"), str):
                violations.append(f"{name} service {service} has no image")
    if violations:
        return violations

    def strip_images(document: dict[str, Any]) -> dict[str, Any]:
        stripped = copy.deepcopy(document)
        for definition in stripped["services"].values():
            del definition["image"]
        return stripped

    old_core, new_core = strip_images(old), strip_images(new)
    old_env = old_core["services"].get(PASS_THROUGH_SERVICE, {}).get("environment")
    new_env = new_core["services"].get(PASS_THROUGH_SERVICE, {}).get("environment")
    if not isinstance(old_env, dict) or not isinstance(new_env, dict):
        return [f"{PASS_THROUGH_SERVICE} environment must be a mapping in both bundles"]
    if PASS_THROUGH_KEY in old_env:
        return [f"old bundle already defines {PASS_THROUGH_KEY}"]
    if PASS_THROUGH_AFTER not in old_env:
        return [f"old bundle lacks {PASS_THROUGH_AFTER}"]

    # Expected new environment: the old one with exactly one key inserted
    # right after the anchor, and with a null value.
    expected_env: dict[str, Any] = {}
    for key, value in old_env.items():
        expected_env[key] = value
        if key == PASS_THROUGH_AFTER:
            expected_env[PASS_THROUGH_KEY] = None
    expected = copy.deepcopy(old_core)
    expected["services"][PASS_THROUGH_SERVICE]["environment"] = expected_env

    violations = [f"difference at {p}" for p in _difference_paths(expected, new_core)]
    if not violations and list(new_env) != list(expected_env):
        violations.append(f"{PASS_THROUGH_KEY} is not placed immediately after {PASS_THROUGH_AFTER}")
    return violations


def _load_bundle(directory: Path) -> dict[str, Any]:
    compose_bytes = (directory / "compose.release.yaml").read_bytes()
    manifest = json.loads((directory / "candidate-manifest.json").read_text(encoding="utf-8"))
    return {
        "candidate_id": manifest["candidate_id"],
        "source_commit": manifest["source"]["commit"],
        "manifest_compose_sha256": manifest["release_compose_sha256"],
        "redis_block": manifest["redis"],
        "redis_contract": {
            key: manifest["rollback"][key]
            for key in ("secret_contract_version", "redis_acl_template_sha256")
        },
        "compose_sha256": hashlib.sha256(compose_bytes).hexdigest(),
        "document": yaml.load(compose_bytes.decode("utf-8"), Loader=_UniqueKeyLoader),
    }


def check_bundles(old_dir: Path, new_dir: Path) -> tuple[list[str], dict[str, Any], dict[str, Any]]:
    old, new = _load_bundle(old_dir), _load_bundle(new_dir)
    violations: list[str] = []
    for name, bundle in (("old", old), ("new", new)):
        if bundle["compose_sha256"] != bundle["manifest_compose_sha256"]:
            violations.append(f"{name} compose hash differs from its manifest release_compose_sha256")
    for name, bundle, pinned in (
        ("old", old, A1_OLD_COMPOSE_SHA256),
        ("new", new, A1_NEW_COMPOSE_SHA256),
    ):
        if bundle["compose_sha256"] != pinned:
            violations.append(f"{name} compose hash is not the pinned A1 value")
    if old["redis_block"] != new["redis_block"]:
        violations.append("Redis block differs between the manifests")
    if old["redis_contract"] != new["redis_contract"]:
        violations.append("secret contract or ACL template hash differs between the manifests")
    if old["candidate_id"] != A1_OLD_CANDIDATE_ID:
        violations.append("old bundle is not the A1 current candidate")
    if new["candidate_id"] != A1_NEW_CANDIDATE_ID:
        violations.append("new bundle is not the A1 pinned candidate")
    if old["source_commit"] != A1_OLD_SOURCE_COMMIT:
        violations.append("old source commit is not the A1 current source commit")
    if new["source_commit"] != A1_NEW_SOURCE_COMMIT:
        violations.append("new source commit is not the A1 bound source commit")
    if new["candidate_id"] == old["candidate_id"]:
        violations.append("new and old candidate ids are identical")
    violations.extend(compose_difference_violations(old["document"], new["document"]))
    return violations, old, new


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 2:
        print("usage: candidate_a1_check.py OLD_BUNDLE NEW_BUNDLE", file=sys.stderr)
        return 2
    try:
        violations, old, new = check_bundles(Path(args[0]), Path(args[1]))
    except (OSError, ValueError, KeyError, TypeError, yaml.YAMLError):
        print("STOP: cannot read or parse the bundles", file=sys.stderr)
        return 1
    if violations:
        for violation in violations:
            print(f"STOP: {violation}", file=sys.stderr)
        return 1
    print(f"OK: only the reviewed {PASS_THROUGH_KEY} pass-through differs")
    print(f"old candidate_id: {old['candidate_id']} compose_sha256: {old['compose_sha256']}")
    print(f"new candidate_id: {new['candidate_id']} compose_sha256: {new['compose_sha256']}")
    print(f"new source commit: {new['source_commit']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
