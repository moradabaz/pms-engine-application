"""Apply immutable numbered SQL migrations in a transaction."""
import hashlib
import os
from pathlib import Path
import psycopg

root = Path(__file__).resolve().parents[1]
with psycopg.connect(os.environ['DATABASE_URL']) as conn:
    with conn.cursor() as cur:
        cur.execute('SELECT pg_advisory_xact_lock(319281)')
        cur.execute('CREATE SCHEMA IF NOT EXISTS pms_meta')
        cur.execute('CREATE TABLE IF NOT EXISTS pms_meta.migrations (name TEXT PRIMARY KEY, sha256 TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())')
        for path in sorted((root / 'db/migrations').glob('*.sql')):
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            cur.execute('SELECT sha256 FROM pms_meta.migrations WHERE name = %s', (path.name,))
            previous = cur.fetchone()
            if previous:
                if previous[0] != digest:
                    raise RuntimeError(f'Migration modified after application: {path.name}')
                continue
            cur.execute(path.read_text())
            cur.execute('INSERT INTO pms_meta.migrations (name, sha256) VALUES (%s, %s)', (path.name, digest))
            print('Applied', path.name, flush=True)
