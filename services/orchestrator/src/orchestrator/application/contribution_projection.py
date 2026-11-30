"""Read-only structured contribution projection for Issue #37.

Governed by ADR-0012: the Orchestrator owns authoritative aggregation
(``contribution_assembly``) and the fenced parent completion owns the final
result. This module is a presentation-scope *view* for the public,
unauthenticated ``GET /api/tasks/{id}/collaboration`` surface. It performs no
writes, requires no claim, fencing epoch, assignment proof, or runtime
credential, and never becomes aggregation, lifecycle, barrier, or completion
authority.

Authority/authentication note: the authoritative assembler
(``assemble_contribution_bundle``) cannot be reused here. It requires a bound
v2 ``ResumedContinuationContext`` plus assignment/fencing material from the
authenticated resumed-execution path. A public read projection cannot supply
those without failing closed for every browser user or pulling resumption
authority into presentation. Instead this helper reuses the #35
interpretation through the ``ChildContribution`` contract itself — per-status
field legality, membership-order typing, and the credential-safe nested-key
scan all remain enforced by that contract — plus the same canonical record
types (resolved-wave snapshot, ``TerminalOutcome``, canonical ``TaskResult``,
required-capability records, lineage) and status constants. Any divergence
between the snapshot and canonical records fails closed with
``CorruptAuthoritativeRecordError``, mirroring assembly discipline without
claim/fencing/bundle-envelope logic.

Boundedness: this public projection carries no aggregate byte cap of its own,
and deliberately does not reuse the authenticated v3 context-envelope limit
as a public-response cap. It is bounded instead by ``MAX_WAVE_CHILDREN`` on
membership size, ``ChildContribution`` construction validation and per-field
limits, canonical ``TaskResult`` output/source limits, and the recursive
credential-safe nested-source validation — the same per-record bounds that
govern the authoritative #35 aggregation.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote, unquote_plus, urlsplit

from agent_contracts import (
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    ChildContribution,
    ResolvedDelegationWave,
    TaskResult,
    TerminalOutcome,
    is_credential_bearing_key,
)

from orchestrator.domain.task import CorruptAuthoritativeRecordError

from .ports import AuthoritativeTaskStore, TurnCompletionStore


def _fail(message: str) -> CorruptAuthoritativeRecordError:
    return CorruptAuthoritativeRecordError(message)


_URL_KEY_NAMES = frozenset({"url", "href", "link", "uri"})

# Absolute web URL substrings embedded in descriptive text, matched
# case-insensitively. The candidate extends through balanced or ordinary
# parentheses and through query/fragment material after them, stopping only
# at whitespace, controls, quotes, angle brackets, backslashes, carets,
# backticks, pipes, and braces — characters that are either impossible
# unencoded in a URL or defensible prose/HTML boundaries. Greedy extension
# (rather than stopping at parentheses) guarantees credential material after
# parenthesized path text is validated, never silently truncated away.
_EMBEDDED_URL_RE = re.compile(r"https?://[^\s<>\"\\^`{|}\x00-\x20\x7f]+", re.IGNORECASE)

# Trailing sentence punctuation stripped from an extracted candidate before
# validation. These characters can never form credential-bearing parameter
# names, so stripping them cannot hide credential material; it only avoids
# false positives on prose punctuation adjacent to a safe URL.
_TRAILING_URL_PUNCT = ".,;:!?'\"()]>}"

# Bounded repeated percent-decoding rounds for parameter names. Stops early on
# fixpoint, so decoding is deterministic; the bound keeps hostile inputs from
# forcing unbounded work.
_MAX_DECODE_ROUNDS = 3


def _reject_malformed_or_unsafe_raw_url(raw: str, *, child_task_id: str) -> None:
    """Validate percent-encoding and character safety across the whole URL.

    Every ``%`` in the complete original string must open exactly two ASCII
    hex digits (scheme, authority, hostname, port, path, query, and fragment
    alike), and the string must contain no raw ASCII controls, DEL, or
    whitespace of any kind. Nothing is normalized or repaired: malformed
    material fails closed.
    """
    if re.search(r"%(?![0-9A-Fa-f]{2})", raw):
        raise _fail(
            f"Contribution source for required child '{child_task_id}' "
            "carries a URL with malformed percent encoding"
        )
    if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in raw):
        raise _fail(
            f"Contribution source for required child '{child_task_id}' "
            "carries a URL with raw control characters or whitespace"
        )


def _bounded_decode(value: str, *, plus: bool) -> str:
    """Decode percent-encoding up to a fixed number of rounds.

    Query names use form decoding (``+`` is a space); fragment names use plain
    percent-decoding. Stops early when decoding stabilizes.
    """
    current = value
    for _ in range(_MAX_DECODE_ROUNDS):
        decoded = unquote_plus(current) if plus else unquote(current)
        if decoded == current:
            break
        current = decoded
    return current


def _normalize_param_name(value: str) -> str:
    """Map delimiter runs to one canonical separator without touching source.

    Runs of spaces, plus signs, hyphens, underscores, and dots become a single
    underscore, so equivalent spellings (``api key``, ``api+key``,
    ``Api-Key``, ``api.key``) collapse to the same candidate the shared
    discipline classifies. The source value itself is never modified.
    """
    return re.sub(r"[ \+\-_.]+", "_", value)


# Proof-material parameter names the shared segment check does not classify
# as credential-bearing, but which must never appear in public URL material
# (assignment/claim proofs and fencing-adjacent identifiers). Compared
# case-insensitively against the separator-normalized candidate.
_PROOF_MATERIAL_PARAM_NAMES = frozenset(
    {"proof", "proofs", "proof_digest", "claim_proof"}
)


def _check_no_credential_params(
    raw_section: str, *, plus: bool, section: str, child_task_id: str
) -> None:
    """Reject credential-bearing parameter names.

    Splits ``&``- and ``;``-separated parameters deterministically, decodes
    each name with bounded percent-decoding (plus-to-space where applicable),
    and applies the shared ``is_credential_bearing_key`` discipline to both
    the decoded name and its separator-normalized form. Proof-material names
    outside the shared classification are rejected by exact normalized match.
    Any valid percent-encoded triplet surviving the bounded rounds fails
    closed without further decoding: a literal ``%`` not followed by two
    ASCII hex digits is left to the whole-URL malformed-percent gate.
    """
    for part in re.split(r"[&;]", raw_section):
        if not part:
            continue
        raw_name = part.split("=", 1)[0]
        if not raw_name:
            continue
        decoded = _bounded_decode(raw_name, plus=plus)
        normalized = _normalize_param_name(decoded)
        if re.search(r"%[0-9A-Fa-f]{2}", decoded) or re.search(
            r"%[0-9A-Fa-f]{2}", normalized
        ):
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                f"carries a URL {section} parameter with residual percent encoding"
            )
        if is_credential_bearing_key(decoded) or is_credential_bearing_key(
            normalized
        ):
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                f"carries a credential-bearing URL {section} parameter"
            )
        if normalized.lower() in _PROOF_MATERIAL_PARAM_NAMES:
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                f"carries a proof-bearing URL {section} parameter"
            )


def _validate_absolute_url(raw: str, *, child_task_id: str) -> None:
    """Enforce the public-boundary URL policy for one candidate source URL.

    The complete original string is pre-screened first: every ``%`` must open
    exactly two ASCII hex digits anywhere in the URL, and no raw ASCII
    controls, DEL, or whitespace may appear. Allows only absolute http/https
    URLs (scheme matched case-insensitively) with a valid non-empty hostname
    and no user-info. Hostnames reject whitespace/control characters and
    malformed percent-encoding in both raw and decoded form. Decoded
    query-parameter and fragment-parameter names trip the shared
    credential-bearing-key discipline applied to both the decoded name and its
    separator-normalized form (case, delimiter, space/plus, and
    multiply-encoded variants included via bounded decoding), plus the
    proof-material family outside that classification. Any violation is
    corrupt authoritative state: fail closed. The stored value is never
    modified. Messages carry no URL content or secrets.
    """
    _reject_malformed_or_unsafe_raw_url(raw, child_task_id=child_task_id)
    text = raw.strip()
    try:
        parsed = urlsplit(text)
    except ValueError as exc:
        raise _fail(
            f"Contribution source for required child '{child_task_id}' "
            "carries a malformed URL"
        ) from exc
    try:
        if parsed.scheme.lower() not in ("http", "https"):
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a disallowed URL scheme"
            )
        netloc = parsed.netloc
        if not netloc or any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in netloc):
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a URL with an invalid authority"
            )
        host: str | None
        try:
            host = parsed.hostname
        except ValueError as exc:
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a malformed URL hostname"
            ) from exc
        if not host:
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a URL with no valid hostname"
            )
        if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in host):
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a URL with an invalid hostname"
            )
        if re.search(r"%(?![0-9A-Fa-f]{2})", host):
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a URL with malformed hostname encoding"
            )
        decoded_host = _bounded_decode(host, plus=False)
        if any(
            ord(ch) < 32 or ord(ch) == 127 or ch.isspace() or ch in "/?#@"
            for ch in decoded_host
        ):
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a URL with an invalid hostname"
            )
        # Accessing .port validates numeric ports fail-closed (ValueError).
        _ = parsed.port
        if parsed.username is not None or parsed.password is not None:
            raise _fail(
                f"Contribution source for required child '{child_task_id}' "
                "carries a URL with credential-bearing user-info"
            )
        _check_no_credential_params(
            parsed.query, plus=True, section="query", child_task_id=child_task_id
        )
        _check_no_credential_params(
            parsed.fragment, plus=False, section="fragment", child_task_id=child_task_id
        )
    except CorruptAuthoritativeRecordError:
        raise
    except (ValueError, TypeError, AttributeError, UnicodeError) as exc:
        # Static message: parser errors can echo input fragments, so the
        # offending value is never interpolated.
        raise _fail(
            f"Contribution source for required child '{child_task_id}' "
            "carries a malformed URL"
        ) from exc


def validate_source_urls(sources: Any, *, child_task_id: str) -> None:
    """Validate direct and embedded URL material inside preserved sources.

    Source entries are preserved verbatim (order and duplicates included), so
    validation never deletes, masks, normalizes, rewrites, or re-links
    values. Strings stored under URL-named keys must be valid absolute
    http/https URLs. Every other string leaf — including descriptive title,
    text, description, note, label, and name fields — is scanned for embedded
    absolute http/https URL substrings, and each detected URL is validated
    exactly like a direct value. Ordinary non-URL descriptive text is never
    rejected. Mappings and sequences are traversed fail-closed with the same
    depth bound as the contract's nested-key scan.
    """
    if sources is None:
        return

    def check(value: Any, _depth: int = 0) -> None:
        if _depth > 5:
            raise _fail(
                f"Contribution sources for required child '{child_task_id}' "
                "exceed maximum structural nesting depth of 5"
            )
        if isinstance(value, Mapping):
            for key, item in value.items():
                if (
                    isinstance(key, str)
                    and isinstance(item, str)
                    and key.strip().lower() in _URL_KEY_NAMES
                ):
                    _validate_absolute_url(item, child_task_id=child_task_id)
                else:
                    check(item, _depth + 1)
            return
        if isinstance(value, (list, tuple)):
            for item in value:
                check(item, _depth + 1)
            return
        if isinstance(value, str):
            for match in _EMBEDDED_URL_RE.finditer(value):
                candidate = match.group(0).rstrip(_TRAILING_URL_PUNCT)
                if candidate:
                    _validate_absolute_url(candidate, child_task_id=child_task_id)

    check(sources)


def render_required_success(resolved_wave: ResolvedDelegationWave) -> str | None:
    """Render required-success threshold metadata without ranking or judgment.

    Mirrors the resumed-Research synthesis helper (``numerator/denominator``
    for an explicit fraction, otherwise the derived count), including Mapping
    fractions read through ``.get``, so the console and the parent result
    describe PARTIAL thresholds identically. Never re-evaluates barrier
    policy and never invents threshold values.
    """
    fraction = getattr(resolved_wave, "required_success_fraction", None)
    if fraction is not None:
        numerator = getattr(fraction, "numerator", None)
        denominator = getattr(fraction, "denominator", None)
        if isinstance(fraction, Mapping):
            numerator = fraction.get("numerator")
            denominator = fraction.get("denominator")
        if isinstance(numerator, int) and isinstance(denominator, int):
            return f"{numerator}/{denominator}"
        return str(fraction)
    count = getattr(resolved_wave, "required_success_count", None)
    if isinstance(count, int) and type(count) is not bool:
        return str(count)
    return None


def _build_contribution(
    *,
    child_task_id: str,
    required_capability: str,
    status: str,
    outcome_id: str | None = None,
    result_output: str | None = None,
    sources: list[dict[str, Any]] | None = None,
    failure_summary: str | None = None,
) -> dict[str, Any]:
    """Build one safe contribution view via the #35 contract.

    ``ChildContribution`` enforces per-status field legality and scans nested
    ``sources`` entries for credential-bearing, identity, proof, prompt,
    exception, and operational keys fail-closed. The public boundary additionally
    validates candidate source URLs (http/https only, valid hostname, no
    user-info, no credential-bearing query names, no malformed values) before
    construction. Canonical data violating those bounds is corrupt authoritative
    state, so construction failures are surfaced as
    ``CorruptAuthoritativeRecordError`` (HTTP 500), never as a client error and
    never silently dropped.
    """
    validate_source_urls(sources, child_task_id=child_task_id)
    try:
        contribution = ChildContribution(
            child_task_id=child_task_id,
            required_capability=required_capability,
            status=status,
            outcome_id=outcome_id,
            result_output=result_output,
            sources=sources,
            failure_summary=failure_summary,
        )
        return contribution.to_dict()
    except CorruptAuthoritativeRecordError:
        raise
    except (ValueError, TypeError) as exc:
        raise _fail(
            f"Contribution record for required child '{child_task_id}' is invalid: {exc}"
        ) from exc


@dataclass(frozen=True)
class ChildStateSnapshot:
    """Request-local canonical child state observed exactly once per request.

    Built by :func:`build_child_state_snapshot` in authoritative membership
    order: one lifecycle status, one terminal-outcome read, and (where
    requested) one canonical-result read per required child. Lifecycle rows
    and contribution validation both consume this exact snapshot, so
    presentation and contribution rows can never use different observations of
    the same child. Read-only: no locks, writes, transitions, or retries.
    This is request-level consistency across returned values, not datastore
    transactional isolation.
    """

    child_task_id: str
    status: str
    outcome: TerminalOutcome | None
    result: TaskResult | None


async def build_child_state_snapshot(
    *,
    task_store: AuthoritativeTaskStore,
    completion_store: TurnCompletionStore | None,
    required_ids: tuple[str, ...],
    include_results: bool = False,
) -> tuple[ChildStateSnapshot, ...]:
    """Read each required child's canonical state exactly once, in order.

    The lifecycle status is always read; the terminal outcome is read when a
    completion reader is present (for terminal-status display and projection
    binding); the canonical result is read only when ``include_results`` is
    set (resolved non-terminal projections that must prove result
    presence/absence). A missing status record fails closed here so no row
    can be built from an unobserved child.
    """
    snapshots: list[ChildStateSnapshot] = []
    for child_task_id in required_ids:
        status = await task_store.get_status(child_task_id)
        if status is None:
            raise _fail(f"Child status not found for required child '{child_task_id}'")
        outcome: TerminalOutcome | None = None
        if completion_store is not None:
            outcome = await completion_store.get_terminal_outcome(child_task_id)
        result: TaskResult | None = None
        if include_results and completion_store is not None:
            result = await completion_store.get_canonical_result(child_task_id)
        snapshots.append(
            ChildStateSnapshot(
                child_task_id=child_task_id,
                status=status,
                outcome=outcome,
                result=result,
            )
        )
    return tuple(snapshots)


async def project_contributions(
    *,
    task_store: AuthoritativeTaskStore,
    completion_store: TurnCompletionStore | None,
    parent_task_id: str,
    resolved_wave: ResolvedDelegationWave,
    snapshots: tuple[ChildStateSnapshot, ...],
) -> tuple[list[dict[str, Any]], str | None]:
    """Project the authoritative structured aggregation for one resolved wave.

    Returns ``(contributions, required_success)`` with contributions in
    immutable required wave-membership order. Every required child appears
    exactly once; successful children carry result content and ordered
    sources, adverse children carry only their canonical status, outcome
    reference, and safe failure summary, and residual children carry neither
    outcome nor content — exactly the #35 full-membership representation.

    A resolved projection requires its completion reader: when
    ``completion_store`` is absent, canonical outcome/result state cannot be
    inspected, so nothing is projected and the call fails closed instead of
    silently skipping consistency checks.

    All child lifecycle status, outcome, and result values come from the
    request-local ``snapshots`` built by :func:`build_child_state_snapshot`
    — the same snapshot the lifecycle rows render from — so the frozen
    resolved-wave status is validated against the exact observation the
    response returns. Capability and lineage binding records are immutable and
    are read here directly. Nothing is invented, omitted, reordered, or
    truncated to fit; any inconsistency raises
    ``CorruptAuthoritativeRecordError``.
    """
    required_ids = tuple(resolved_wave.required_child_task_ids)
    entries = resolved_wave.child_outcomes
    if not entries:
        raise _fail(
            f"Resolved delegation wave '{resolved_wave.wave_id}' carries no "
            "authoritative child-outcome snapshot"
        )
    if completion_store is None:
        raise _fail(
            f"Completion reader unavailable for resolved contribution projection "
            f"of task '{parent_task_id}'"
        )
    if [snap.child_task_id for snap in snapshots] != list(required_ids):
        raise _fail(
            f"Request-local child-state snapshot does not match required membership "
            f"for task '{parent_task_id}'"
        )
    snapshot_by_id = {snap.child_task_id: snap for snap in snapshots}

    # Authoritative root binding (mirrors #35 assembly): the expected root is
    # read from the parent's canonical lineage record, never inferred from IDs
    # or presentation state. Every required child must share it.
    parent_lineage = await task_store.get_lineage(parent_task_id)
    if parent_lineage is None or parent_lineage.task_id != parent_task_id:
        raise _fail(
            f"Parent lineage missing or unbound for parent task '{parent_task_id}'"
        )
    expected_root_task_id = parent_lineage.root_task_id

    contributions: list[dict[str, Any]] = []
    for child_task_id in required_ids:
        entry = entries.get(child_task_id)
        if entry is None:
            raise _fail(f"Resolved-wave child entry missing for required child '{child_task_id}'")
        entry_status = entry["status"]
        entry_outcome_id = entry["outcome_id"]
        snapshot = snapshot_by_id[child_task_id]

        capability_record = await task_store.get_required_capability(child_task_id)
        if capability_record is None or capability_record.task_id != child_task_id:
            raise _fail(
                f"Required capability record missing or unbound for child '{child_task_id}'"
            )
        required_capability = capability_record.required_capability

        lineage = await task_store.get_lineage(child_task_id)
        if lineage is None or lineage.task_id != child_task_id:
            raise _fail(f"Lineage missing or unbound for child '{child_task_id}'")
        if lineage.parent_task_id != parent_task_id:
            raise _fail(
                f"Lineage parent '{lineage.parent_task_id}' does not match parent task "
                f"'{parent_task_id}' for child '{child_task_id}'"
            )
        if lineage.root_task_id != expected_root_task_id:
            raise _fail(
                f"Lineage root for child '{child_task_id}' does not match the "
                f"parent's authoritative root for parent task '{parent_task_id}'"
            )

        if entry_status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
            # Canonical residual state defines no outcome/result/content: no
            # TerminalOutcome, no TaskResult, no outcome_id, no result,
            # source, artifact, or failure summary. A residual entry carrying
            # an outcome_id is corrupt authoritative state: fail closed
            # rather than silently discarding it.
            if entry_outcome_id is not None:
                raise _fail(
                    f"Resolved-wave entry for residual child '{child_task_id}' "
                    "unexpectedly carries outcome_id"
                )
            # Residual/lifecycle consistency against the request-local
            # snapshot: the observed lifecycle row must agree with residual
            # closure (frozen snapshot wins — a late completion is
            # contradiction, not content), and no TerminalOutcome or
            # TaskResult may exist for the residual child.
            if snapshot.status != RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
                raise _fail(
                    f"Live status '{snapshot.status}' contradicts resolved-wave "
                    f"residual status for child '{child_task_id}'"
                )
            if snapshot.outcome is not None:
                raise _fail(
                    f"Unexpected TerminalOutcome persisted for residual child "
                    f"'{child_task_id}'"
                )
            if snapshot.result is not None:
                raise _fail(
                    f"Unexpected TaskResult persisted for residual child "
                    f"'{child_task_id}'"
                )
            # The frozen snapshot wins: post-resolution terminal records, if
            # any, are never admitted as contributions.
            contributions.append(
                _build_contribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                )
            )
            continue

        # Lifecycle validation against the request-local snapshot — the same
        # observation the lifecycle rows render from. The projection never
        # re-reads child lifecycle state.
        if snapshot.status != entry_status:
            raise _fail(
                f"Live status '{snapshot.status}' does not match resolved-wave status "
                f"'{entry_status}' for child '{child_task_id}'"
            )

        if entry_status == "dispatch_failed":
            # The immutable resolved-wave child entry is the canonical source:
            # authoritative status only, with no TerminalOutcome, no
            # TaskResult, and no fabricated failure summary/result/sources.
            if not entry_outcome_id:
                raise _fail(
                    f"Resolved-wave entry for dispatch_failed child '{child_task_id}' "
                    "carries no authoritative outcome_id"
                )
            if snapshot.outcome is not None:
                raise _fail(
                    f"Unexpected TerminalOutcome persisted for dispatch_failed "
                    f"child '{child_task_id}'"
                )
            if snapshot.result is not None:
                raise _fail(
                    f"Unexpected TaskResult persisted for dispatch_failed child "
                    f"'{child_task_id}'"
                )
            contributions.append(
                _build_contribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                    outcome_id=entry_outcome_id,
                )
            )
            continue

        outcome = snapshot.outcome
        if outcome is None:
            raise _fail(
                f"Terminal outcome missing for terminal child '{child_task_id}' "
                f"with status '{entry_status}'"
            )
        if outcome.task_id != child_task_id:
            raise _fail(
                f"Terminal outcome task_id '{outcome.task_id}' is not bound to child "
                f"'{child_task_id}'"
            )
        if outcome.terminal_status != entry_status:
            raise _fail(
                f"Terminal outcome status '{outcome.terminal_status}' does not match "
                f"resolved-wave status '{entry_status}' for child '{child_task_id}'"
            )
        if outcome.outcome_id != entry_outcome_id:
            raise _fail(
                f"Terminal outcome_id '{outcome.outcome_id}' does not match "
                f"resolved-wave outcome_id '{entry_outcome_id}' for child '{child_task_id}'"
            )

        if entry_status == "completed":
            result = snapshot.result
            if result is None:
                raise _fail(f"Canonical TaskResult missing for completed child '{child_task_id}'")
            if result.task_id != child_task_id or result.status != "completed":
                raise _fail(
                    f"Canonical TaskResult is not bound to completed child '{child_task_id}'"
                )
            contributions.append(
                _build_contribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                    outcome_id=outcome.outcome_id,
                    result_output=result.output,
                    sources=result.sources,
                )
            )
        else:
            # failed / claim_timed_out: canonical safe failure summary only.
            # A persisted TaskResult for an adverse child is corruption, not
            # content.
            if snapshot.result is not None:
                raise _fail(
                    f"Unexpected TaskResult persisted for adverse child '{child_task_id}' "
                    f"with status '{entry_status}'"
                )
            contributions.append(
                _build_contribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                    outcome_id=outcome.outcome_id,
                    failure_summary=outcome.safe_summary,
                )
            )

    return contributions, render_required_success(resolved_wave)
