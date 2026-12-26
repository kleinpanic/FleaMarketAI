"""Regression tests for db.py — revalidation results must be recorded for existing keys."""

import sys
from pathlib import Path

# Ensure repo root is on path so `src` package resolves consistently
_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from src import db  # noqa: E402

_KEY = "***"


def test_upsert_key_records_revalidation_result(tmp_path, monkeypatch):
    """A second upsert_key() for an existing key must record the new result.

    The validator (src/validator.py) and orchestrator (src/main.py) rely on
    upsert_key() to persist every validation outcome. When the key already
    exists, insert_key() returns None and the validation result was silently
    dropped: status never transitioned (e.g. valid -> invalid on revalidation)
    and validation_count / last_validated never advanced.
    """
    monkeypatch.setattr(db, "DB_PATH", tmp_path / "keys.db")
    db.init_db()

    # First validation: key is valid.
    db.upsert_key("openai", _KEY, "https://example.com/repo", is_valid=True)
    record = db.get_key_by_hash(_KEY, "openai")
    assert record is not None
    assert record["status"] == "valid"
    assert record["validation_count"] == 1

    # Revalidation of the same key: now invalid. The result must be recorded.
    db.upsert_key(
        "openai", _KEY, "https://example.com/repo",
        is_valid=False, validation_msg="OpenAI returned 401",
    )
    record = db.get_key_by_hash(_KEY, "openai")
    assert record["status"] == "invalid", (
        "revalidation result was not recorded for an existing key"
    )
    assert record["validation_count"] == 2
