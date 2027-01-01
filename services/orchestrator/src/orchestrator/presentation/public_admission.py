"""Anonymous public demonstration mode (ADR 0018): bounded admission.

A submission passes, in order: the media type and body size guard, the
prompt-only model, then one global token bucket. Only the bucket changes state.
The bucket lives in this process and starts empty.
"""

import time
from collections.abc import Callable

from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from orchestrator.presentation.public_demo import route_path

SUBMISSION_PATH = "/api/tasks"
MAX_BODY_BYTES = 32 * 1024
MAX_PROMPT_CHARS = 2000
RATE_LIMITED = (
    "The demonstration's shared task allowance is used up. Please try again later."
)


class DemoTaskInput(BaseModel):
    """Prompt-only submission. ``capability`` may only be absent or ``null``."""

    model_config = ConfigDict(extra="forbid")

    prompt: str = Field(min_length=1, max_length=MAX_PROMPT_CHARS)
    capability: None = None

    @field_validator("prompt")
    @classmethod
    def not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("prompt must not be blank")
        return value


class TokenBucket:
    """Global admission allowance: one token per ``refill_seconds``, at most ``burst``.

    Credit is kept in seconds so that whole intervals add up exactly.
    """

    def __init__(
        self, refill_seconds: int, burst: int, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._refill = refill_seconds
        self._capacity = refill_seconds * burst
        self._clock = clock
        self._credit = 0.0
        self._updated = clock()

    def try_take(self) -> bool:
        """Check and debit in one synchronous step, so no other request can interleave."""
        now = self._clock()
        self._credit = min(self._capacity, self._credit + (now - self._updated))
        self._updated = now
        if self._credit < self._refill:
            return False
        self._credit -= self._refill
        return True


class SubmissionGuard:
    """Refuse a submission by media type or size before the framework buffers it."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if not _is_submission(scope):
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        content_types = headers.getlist("content-type")
        if len(content_types) != 1 or not _is_json(content_types[0]):
            await _refuse(415, "Content-Type must be application/json", scope, receive, send)
            return

        declared = headers.get("content-length", "")
        if declared.isdecimal() and int(declared) > MAX_BODY_BYTES:
            await _refuse(413, "Request body is too large", scope, receive, send)
            return

        body = bytearray()
        more_body = True
        while more_body:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            if len(body) + len(chunk) > MAX_BODY_BYTES:
                await _refuse(413, "Request body is too large", scope, receive, send)
                return
            body += chunk
            more_body = message.get("more_body", False)

        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if replayed:
                return await receive()
            replayed = True
            return {"type": "http.request", "body": bytes(body), "more_body": False}

        await self.app(scope, replay, send)


def _is_submission(scope: Scope) -> bool:
    return (
        scope["type"] == "http"
        and scope["method"] == "POST"
        and route_path(scope) == SUBMISSION_PATH
    )


def _is_json(content_type: str) -> bool:
    return content_type.split(";", 1)[0].strip().lower() == "application/json"


async def _refuse(
    status: int, detail: str, scope: Scope, receive: Receive, send: Send
) -> None:
    await JSONResponse({"detail": detail}, status_code=status)(scope, receive, send)
