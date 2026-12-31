# ADR 0018 acceptance record

## Decision

The human maintainer (Tom Halsan) formally accepted
[ADR 0018](../adr/0018-anonymous-public-demonstration-access.md), revision R3.2, on
2026-12-31.

| Text | SHA-256 |
|---|---|
| Accepted original, R3.2 (kept privately, unchanged) | `8c539c06a85da05b10809a5bb84cacd05bdd56475f7fc82fbff9a4f929cdbf27` |
| [Public edition](../adr/0018-anonymous-public-demonstration-access.md) in this repository | `27925836021051af2acb49e551b48f636320f783c7db02e484f5a1eb0aec1507` |

The public edition marks the ADR Accepted and condenses its shutoff and rollback section to
requirements. The maintainer approved that edition on 2026-12-31. The architecture is unchanged.

## Status on 2026-12-31

| Matter | State |
|---|---|
| Architecture | Accepted |
| Implementation | Increment 1 (private reads) is in [PR #353](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/pull/353). Increments 2 and 3 are not implemented |
| Repository delivery | [PR #353](https://github.com/Tiny-Robot-Lab/autonomous-agent-lab/pull/353) is not merged. These documents are delivered separately from it |
| Production deployment | ADR 0018 is not deployed. Public opening is not authorized |

Acceptance of the text is not evidence that any of it is implemented.

## External review

Reviewer: Gemini Neon High. Verdict:
**APPROVE WITH NON-BLOCKING FINDINGS**. The reviewer reported the package complete, B1-B4,
NB1-NB7, K1-K5 and R-1 closed in the ADR text, and no acceptance-blocking contradiction.
The review text was supplied by the maintainer; its verbatim copy is kept privately,
SHA-256 `990714b5cd1c0d021f7278a8d9beaa6da659beaf7d307a9337a0322b5c650cc5`.

Reviewed package: R3.2 closure package, SHA-256
`7f57c3cb773a8f4a8060622f3bbc76bdfb6cb4decafc2dcdef6f15a98599ce38`.

### Findings and dispositions

R3-3 and R3-4 are condensed for publication; the verbatim review is kept privately, and
the verdict is unchanged. None requires a change to the accepted ADR. "Required disposition" follows the reviewer's
smallest correction. The stage assignment is the implementation plan's.

| ID | Finding (summary) | Required disposition | Stage |
|---|---|---|---|
| R3-1 | The framework buffers the whole body before checking content type or calling a handler; early rejections could miss `no-store` | Enforce 415 and the 32 KiB streamed 413 in an ASGI guard ahead of the body parser; apply `no-store` at the response or middleware layer so every error response carries it | `no-store` middleware: Increment 1. Guard: Increment 2 |
| R3-2 | "Content type is `application/json`" could be read as exact string equality | Parse the media type: accept `application/json` with standard parameters such as `charset=utf-8`; 415 for a missing header, `text/plain`, form types and other subtypes, including `+json` | Implementation, Increment 2 |
| R3-3 | With the mode off, the rollback and deployment text does not name `/api/candidates` | Candidate metadata is not part of the public surface when the mode is off | Pre-opening and every rollback |
| R3-4 | Runtime and operational evidence does not exist yet | Before opening: (1) Increment 1-3 tests, including 415, preflight, chunked oversize 413, empty-start bucket and stale agent records, on the real orchestrator with the locked FastAPI version; (2) edge caching and request handling verified in rehearsal; (3) confirmed hard provider spending caps, recorded privately, with the refill rate, burst and grant lifetime | Pre-opening gate |

## What acceptance does not authorize

Acceptance by itself authorizes none of the following. Each needs its own maintainer approval:

- implementation code, commits, pushes, pull requests, merges or deployment;
- opening public task creation, which also needs confirmed hard provider caps and the ADR's
  acceptance checks;
- opening or changing public access.
