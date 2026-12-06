"""SQLite WAL persistence for idempotent incremental-release receipts and box provenance.

The release engine runs a single ``BEGIN IMMEDIATE`` transaction so that the
idempotency record, the new generation row, and the active pointer move together:
a lost receipt can be retried safely because the unique idempotency key makes a
second application impossible and the original receipt is returned instead.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from biobank_cryo_index.core.cryo_sqlite import open_wal_db

RELEASE_RECEIPTS_DDL = """
CREATE TABLE IF NOT EXISTS cryo_incremental_release_receipts (
    idempotency_key TEXT PRIMARY KEY,
    receipt_id TEXT UNIQUE NOT NULL,
    request_fingerprint TEXT NOT NULL,
    base_generation_id INTEGER NOT NULL,
    new_generation_id INTEGER NOT NULL,
    status_code TEXT NOT NULL,
    accepted INTEGER NOT NULL,
    released_at_utc TEXT NOT NULL,
    receipt_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cryo_box_provenance (
    generation_id INTEGER NOT NULL,
    box_id TEXT NOT NULL,
    winning_event_id TEXT NOT NULL,
    winning_rule_id TEXT NOT NULL,
    rule_priority INTEGER NOT NULL,
    event_ts_utc TEXT NOT NULL,
    op_type TEXT NOT NULL,
    PRIMARY KEY (generation_id, box_id)
);
"""


def ensure_release_tables(db_path: str | Path) -> None:
    """Create incremental-release tables if missing (idempotent schema bootstrap)."""
    conn = open_wal_db(db_path)
    try:
        conn.executescript(RELEASE_RECEIPTS_DDL)
    finally:
        conn.close()


class IncrementalReleaseStore:
    """Read/write access to release receipts and per-box arbitration provenance."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        ensure_release_tables(self.db_path)

    def open_tx(self) -> sqlite3.Connection:
        conn = open_wal_db(self.db_path)
        conn.execute("BEGIN IMMEDIATE;")
        return conn

    def fetch_receipt(self, idempotency_key: str) -> dict[str, Any] | None:
        conn = open_wal_db(self.db_path)
        try:
            row = conn.execute(
                "SELECT receipt_json, request_fingerprint FROM cryo_incremental_release_receipts "
                "WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if row is None:
                return None
            return {
                "receipt": json.loads(str(row["receipt_json"])),
                "request_fingerprint": str(row["request_fingerprint"]),
            }
        finally:
            conn.close()

    def fetch_receipt_within_tx(
        self, conn: sqlite3.Connection, idempotency_key: str
    ) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT receipt_json, request_fingerprint FROM cryo_incremental_release_receipts "
            "WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        if row is None:
            return None
        return {
            "receipt": json.loads(str(row["receipt_json"])),
            "request_fingerprint": str(row["request_fingerprint"]),
        }

    def save_receipt_within_tx(
        self,
        conn: sqlite3.Connection,
        idempotency_key: str,
        receipt_id: str,
        request_fingerprint: str,
        base_generation_id: int,
        new_generation_id: int,
        status_code: str,
        accepted: bool,
        released_at_utc: str,
        receipt: dict[str, Any],
    ) -> None:
        conn.execute(
            """
            INSERT INTO cryo_incremental_release_receipts (
                idempotency_key, receipt_id, request_fingerprint, base_generation_id,
                new_generation_id, status_code, accepted, released_at_utc, receipt_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                idempotency_key,
                receipt_id,
                request_fingerprint,
                base_generation_id,
                new_generation_id,
                status_code,
                1 if accepted else 0,
                released_at_utc,
                json.dumps(receipt, sort_keys=True, ensure_ascii=False),
            ),
        )

    def replace_box_provenance_within_tx(
        self,
        conn: sqlite3.Connection,
        generation_id: int,
        rows: tuple[dict[str, Any], ...],
    ) -> None:
        """Snapshot the winning event metadata of every box in the new generation."""
        conn.execute(
            "DELETE FROM cryo_box_provenance WHERE generation_id = ?",
            (generation_id,),
        )
        conn.executemany(
            """
            INSERT INTO cryo_box_provenance (
                generation_id, box_id, winning_event_id, winning_rule_id,
                rule_priority, event_ts_utc, op_type
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    generation_id,
                    r["box_id"],
                    r["winning_event_id"],
                    r["winning_rule_id"],
                    int(r["rule_priority"]),
                    r["event_ts_utc"],
                    r["op_type"],
                )
                for r in rows
            ],
        )

    def load_box_provenance(self, generation_id: int) -> dict[str, dict[str, Any]]:
        conn = open_wal_db(self.db_path)
        try:
            rows = conn.execute(
                "SELECT box_id, winning_event_id, winning_rule_id, rule_priority, event_ts_utc, op_type "
                "FROM cryo_box_provenance WHERE generation_id = ?",
                (generation_id,),
            ).fetchall()
            return {
                str(r["box_id"]): {
                    "event_id": str(r["winning_event_id"]),
                    "rule_id": str(r["winning_rule_id"]),
                    "rule_priority": int(r["rule_priority"]),
                    "event_ts_utc": str(r["event_ts_utc"]),
                    "op_type": str(r["op_type"]),
                }
                for r in rows
            }
        finally:
            conn.close()

    def list_receipts(self) -> list[dict[str, Any]]:
        conn = open_wal_db(self.db_path)
        try:
            rows = conn.execute(
                "SELECT idempotency_key, receipt_id, base_generation_id, new_generation_id, "
                "status_code, accepted, released_at_utc "
                "FROM cryo_incremental_release_receipts ORDER BY rowid ASC"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()
