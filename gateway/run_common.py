"""Leaf constants shared by ``gateway/run.py`` and its ``run_*`` mixin modules.

Kept import-cycle free (imports nothing from ``gateway.run``) because these values
are used as default-argument sentinels, which must resolve at ``def`` time.
"""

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
