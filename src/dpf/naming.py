"""Column-name rules shared by Conform (CONF-03) and the enums check (ENUM-03)."""

from __future__ import annotations

import re

#: Characters Delta does not accept in column names.
INVALID_CHARACTERS = " ,;{}()=\n\t"

_INVALID_RUN = re.compile("[" + re.escape(INVALID_CHARACTERS) + "]+")


def has_invalid_characters(name: str) -> bool:
    return _INVALID_RUN.search(name) is not None


def fix_name(name: str) -> str:
    """Replaces each sequence of invalid characters with ``_`` and keeps the rest (CONF-03)."""
    return _INVALID_RUN.sub("_", name)
