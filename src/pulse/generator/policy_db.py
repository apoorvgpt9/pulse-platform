"""Write the generator's policy-admin data into the policy admin Postgres database (the CDC source)."""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

DDL = Path(__file__).resolve().parents[3] / "infra" / "local" / "postgres" / "policy_admin.sql"
POLICY_COLS = ("policy_id", "version_no", "effective_from", "recorded_at", "status", "policy_type", "city",
               "start_date", "sum_insured_paise", "si_utilised_paise", "room_cap")  # fmt: skip
MEMBER_COLS = ("member_token", "version_no", "effective_from", "recorded_at", "policy_id", "status", "covered_from",
               "relation", "age_band", "gender", "ped_codes")  # fmt: skip
COLUMNS = {"policy_versions": POLICY_COLS, "member_versions": MEMBER_COLS}


def apply_ddl(dsn: str) -> None:
    """Run the DDL (idempotent). psql meta-commands are stripped; the rest is plain SQL."""
    ddl = "\n".join(ln for ln in DDL.read_text().splitlines() if not ln.startswith("\\"))
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(ddl)  # trusted: the repository's own DDL file


def reset(dsn: str) -> None:
    """Empty both tables (TRUNCATE bypasses the insert-only row triggers; used by tests and demos only)."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("TRUNCATE policy_versions, member_versions")


def copy_rows(dsn: str, table: str, rows: Iterable[dict[str, Any]]) -> int:
    cols = COLUMNS[table]
    n = 0
    stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, cols))
    )
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        with cur.copy(stmt) as cp:
            for r in rows:
                cp.write_row([r[c] for c in cols])
                n += 1
        conn.commit()
    return n


class PolicyAdminWriter:
    """Inserts versions one transaction at a time, as the policy admin application would."""

    def __init__(self, dsn: str) -> None:
        self.conn = psycopg.connect(dsn, autocommit=True)
        self.inserted = 0

    def insert(self, table: str, row: dict[str, Any]) -> None:
        cols = COLUMNS[table]  # KeyError for anything but the two known tables
        stmt = sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
            sql.Identifier(table),
            sql.SQL(", ").join(map(sql.Identifier, cols)),
            sql.SQL(", ").join(sql.Placeholder() * len(cols)),
        )
        self.conn.execute(stmt, [row[c] for c in cols])
        self.inserted += 1

    def close(self) -> None:
        self.conn.close()
