"""Leaf constants shared by ``gateway/run.py`` and its ``run_*`` mixin modules.

Kept import-cycle free (imports nothing from ``gateway.run``) because these values
are used as default-argument sentinels, which must resolve at ``def`` time.
"""

from __future__ import annotations

import asyncio
import re
from typing import Any

_STRUCTURED_REPLY_START_RE = re.compile(r"(?m)^(?:#{1,6}\s+\S|\*\*[^*\n]+\*\*\s*$)")
_LEADING_PRETOOL_CHATTER_RE = re.compile(
    r"^(?:boa\s+(?:pergunta|provoca[cç][aã]o)|good\s+question|resposta\s+direta|"
    r"deixa\s+eu|vou|agora\s+vou|primeiro\s+vou|em\s+seguida\s+vou|vamos|enquanto|"
    r"let\s+me|i'll|i\s+will|while)\b",
    re.IGNORECASE,
)


def _is_narration_only(paragraph: str) -> bool:
    """Accept only single-purpose narration, never IDs, metrics or multi-sentence facts."""
    if re.search(r"\d|`|https?://|[.!?]\s+\S", paragraph):
        return False
    return _LEADING_PRETOOL_CHATTER_RE.match(paragraph) is not None


def _strip_leading_pretool_chatter(text: str) -> tuple[str, int]:
    """Drop narration-only paragraphs before a structured reply, never substantive prose.

    A mixed preamble or a reply without a structured section is returned byte-for-byte:
    losing part of an answer is worse than leaving a little noise in place.
    """
    structured = _STRUCTURED_REPLY_START_RE.search(text)
    if structured is None or structured.start() == 0:
        return text, 0
    prefix = text[: structured.start()].strip()
    if not prefix:
        return text, 0
    paragraphs = re.split(r"\n\s*\n", prefix)
    if any(not _is_narration_only(paragraph.strip()) for paragraph in paragraphs):
        return text, 0
    return text[structured.start() :], len(paragraphs)


# Sentinel for "caller did not pass metadata" vs "caller passed None".
_UNSET = object()


def _csv_or_list_to_set(raw: Any) -> set[str]:
    """Normalize a config list or comma-separated scalar into a string set."""
    if raw is None:
        return set()
    if isinstance(raw, list):
        return {str(part).strip() for part in raw if str(part).strip()}
    return {part.strip() for part in str(raw).split(",") if part.strip()}


def startup_should_abort(runner: Any) -> bool:
    """Single predicate for whether shutdown, drain, or restart must abort startup."""
    shutdown_event = getattr(runner, "_shutdown_event", None)
    return bool(
        getattr(runner, "_stop_task", None) is not None
        or getattr(runner, "_restart_requested", False)
        or getattr(runner, "_draining", False)
        or getattr(runner, "_stop_requested_by_signal", False)
        or getattr(runner, "_planned_takeover_shutdown", False)
        or (isinstance(shutdown_event, asyncio.Event) and shutdown_event.is_set())
    )


async def abort_startup_if_shutdown_requested(runner: Any, *, check: bool = True) -> bool:
    """Await any active stop task or invoke ``runner.stop`` when startup must abort."""
    if check and not startup_should_abort(runner):
        return False
    stop_task = getattr(runner, "_stop_task", None)
    if stop_task is not None and stop_task is not asyncio.current_task():
        await stop_task
        return True
    shutdown_event = getattr(runner, "_shutdown_event", None)
    if isinstance(shutdown_event, asyncio.Event) and shutdown_event.is_set():
        return True
    stop = getattr(runner, "stop", None)
    if callable(stop):
        await stop(
            restart=bool(getattr(runner, "_restart_requested", False)),
            detached_restart=bool(getattr(runner, "_restart_detached", False)),
            service_restart=bool(getattr(runner, "_restart_via_service", False)),
        )
    return True
