"""Applique les fichiers *.sql de ce dossier, dans l'ordre, une seule fois chacun.

Suit les migrations déjà appliquées dans une table `schema_migrations` (bookkeeping
minimal, pas de framework externe) pour rester idempotent : relancer ce script
après ajout d'un nouveau fichier ne réexécute pas les précédents.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import psycopg2

MIGRATIONS_DIR = Path(__file__).parent


def get_connection():
    return psycopg2.connect(
        host=os.environ["SERVING_PG_HOST"],
        port=os.environ.get("SERVING_PG_PORT", "5432"),
        dbname=os.environ["SERVING_PG_DB"],
        user=os.environ["SERVING_PG_USER"],
        password=os.environ["SERVING_PG_PASSWORD"],
    )


def ensure_bookkeeping_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                filename    TEXT PRIMARY KEY,
                applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
            )
            """
        )
    conn.commit()


def already_applied(conn) -> set[str]:
    with conn.cursor() as cur:
        cur.execute("SELECT filename FROM schema_migrations")
        return {row[0] for row in cur.fetchall()}


def apply_migration(conn, sql_file: Path) -> None:
    sql = sql_file.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
        cur.execute(
            "INSERT INTO schema_migrations (filename) VALUES (%s)",
            (sql_file.name,),
        )
    conn.commit()


def main() -> int:
    sql_files = sorted(MIGRATIONS_DIR.glob("*.sql"))
    if not sql_files:
        print("Aucun fichier .sql trouvé.")
        return 0

    conn = get_connection()
    try:
        ensure_bookkeeping_table(conn)
        applied = already_applied(conn)

        for sql_file in sql_files:
            if sql_file.name in applied:
                print(f"[SKIP] {sql_file.name} (déjà appliquée)")
                continue
            try:
                apply_migration(conn, sql_file)
                print(f"[OK]   {sql_file.name}")
            except Exception as exc:
                conn.rollback()
                print(f"[FAIL] {sql_file.name} : {exc}", file=sys.stderr)
                return 1

        print("Migrations à jour.")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
