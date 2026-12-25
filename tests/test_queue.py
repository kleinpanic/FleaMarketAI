"""Regression tests for queue.py — stuck-job requeue must respect job age."""

import datetime
import sys
from pathlib import Path

# Ensure repo root is on path so `src` package resolves consistently
_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from src import queue  # noqa: E402


def _enqueue_and_dequeue():
    """Enqueue one job and mark it processing, as a live worker would."""
    assert queue.enqueue("sk-regression-key-1", "openai", "https://example.com/repo")
    job = queue.dequeue(worker_id="test-worker")
    assert job is not None
    return job


def test_requeue_stuck_jobs_keeps_fresh_job(tmp_path, monkeypatch):
    """A job that started seconds ago is not stuck and must not be re-queued."""
    monkeypatch.setattr(queue, "DB_PATH", tmp_path / "keys.db")
    queue.init_queue_tables()
    _enqueue_and_dequeue()

    # The processing row was just created; the 30-minute cutoff has not passed.
    assert queue.requeue_stuck_jobs(max_age_minutes=30) == 0
    assert queue.get_processing_count() == 1


def test_requeue_stuck_jobs_requeues_old_job(tmp_path, monkeypatch):
    """A job whose processing row is older than the cutoff is re-queued."""
    monkeypatch.setattr(queue, "DB_PATH", tmp_path / "keys.db")
    queue.init_queue_tables()
    _enqueue_and_dequeue()

    old_started = (
        datetime.datetime.utcnow() - datetime.timedelta(hours=2)
    ).strftime("%Y-%m-%d %H:%M:%S")
    with queue._connect() as conn:
        conn.execute("UPDATE queue_processing SET started_at = ?", (old_started,))
        conn.commit()

    assert queue.requeue_stuck_jobs(max_age_minutes=60) == 1
    assert queue.get_processing_count() == 0
