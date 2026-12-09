from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any


class ProcessCommitLog:
    """Durable exactly-once commit boundary shared by worker processes."""

    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self.connection = sqlite3.connect(self.path, timeout=5.0)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA busy_timeout=5000")
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS application_commits (
                commit_key TEXT PRIMARY KEY,
                connection_id TEXT NOT NULL,
                stream_id INTEGER NOT NULL,
                offset INTEGER NOT NULL,
                worker_id TEXT NOT NULL,
                committed_at REAL NOT NULL
            )
            """
        )
        self.connection.commit()

    def commit_frame(
        self,
        *,
        commit_key: str,
        connection_id: str,
        stream_id: int,
        offset: int,
        worker_id: str,
        committed_at: float,
    ) -> bool:
        try:
            self.connection.execute(
                """
                INSERT INTO application_commits
                    (commit_key, connection_id, stream_id, offset, worker_id, committed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (commit_key, connection_id, stream_id, offset, worker_id, committed_at),
            )
            self.connection.commit()
            return True
        except sqlite3.IntegrityError:
            self.connection.rollback()
            return False

    def count(self) -> int:
        row = self.connection.execute("SELECT COUNT(*) AS count FROM application_commits").fetchone()
        return int(row["count"])

    def records(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            "SELECT commit_key, connection_id, stream_id, offset, worker_id, committed_at "
            "FROM application_commits ORDER BY commit_key"
        ).fetchall()
        return [dict(row) for row in rows]

    def close(self) -> None:
        self.connection.close()
