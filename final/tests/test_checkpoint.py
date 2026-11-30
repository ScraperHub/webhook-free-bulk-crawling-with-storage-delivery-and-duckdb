from __future__ import annotations

from pathlib import Path

from checkpoint import CheckpointDB


def test_checkpoint_records_and_resumes(tmp_path: Path) -> None:
    db_path = tmp_path / "state.sqlite"
    db = CheckpointDB(db_path)
    db.record_push("https://example.com/1", "rid-1", "demo", wave=0)
    db.record_push("https://example.com/2", "rid-2", "demo", wave=0)
    db.record_push("https://other.example/a", "rid-a", "other-crawler", wave=0)
    db.close()

    # Reopen from disk to simulate process restart after crash/kill.
    db2 = CheckpointDB(db_path)
    pushed = db2.get_pushed_urls("demo")
    assert pushed == {"https://example.com/1", "https://example.com/2"}
    assert db2.get_pushed_rids("demo") == {"rid-1", "rid-2"}
    assert db2.count("demo") == 2

    # Deleting a missing RID allows targeted re-push without touching others.
    deleted = db2.delete_by_rids(["rid-2"])
    assert deleted == 1
    assert db2.get_pushed_urls("demo") == {"https://example.com/1"}
    db2.close()
