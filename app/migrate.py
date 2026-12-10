"""Apply pending SQL migrations from migrations/versions, in filename order.

Usage: python -m app.migrate

Each file runs in its own transaction and is recorded in schema_migrations,
so a failed migration leaves nothing half-applied and reruns are no-ops.
An advisory lock stops two app instances migrating at the same time.
"""

import os
import sys
from pathlib import Path

import psycopg

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations" / "versions"
LOCK_ID = 727_001  # arbitrary, fixed advisory-lock key for migrations


def pending(conn: psycopg.Connection, files: list[Path]) -> list[Path]:
    applied = {row[0] for row in conn.execute("SELECT version FROM schema_migrations")}
    return [f for f in files if f.stem not in applied]


def migrate(database_url: str) -> list[str]:
    files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    done: list[str] = []
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_ID,))
        try:
            for path in pending(conn, files):
                with conn.transaction():
                    conn.execute(path.read_text(encoding="utf-8"))
                    conn.execute(
                        "INSERT INTO schema_migrations (version) VALUES (%s)", (path.stem,)
                    )
                done.append(path.stem)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_ID,))
    return done


def main() -> None:
    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("DATABASE_URL is not set")
    applied = migrate(url)
    print(f"applied {len(applied)} migration(s): {', '.join(applied) or 'none'}")


if __name__ == "__main__":
    main()
