"""Deterministic keys."""
from __future__ import annotations

import hashlib
import unicodedata


def entity_key(*stable_ids: str) -> str:
    """Deterministic key from stable identifiers (DOI, URL, resource ID)."""
    normal = "\x1f".join(
        " ".join(unicodedata.normalize("NFKC", s).split()).casefold()
        for s in stable_ids)
    return hashlib.sha256(normal.encode()).hexdigest()
