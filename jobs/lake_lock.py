"""Postgres advisory lock shared by lake maintenance and offline audit.

Session-level lock: if a process dies, closing its Postgres connection releases it.
"""
from contextlib import contextmanager

LAKE_LOCK_ID = 727274001


@contextmanager
def lake_lock():
    from common import connect_db

    conn = connect_db()
    try:
        conn.execute("SELECT pg_advisory_lock(%s::bigint)", (LAKE_LOCK_ID,))
        try:
            yield
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s::bigint)", (LAKE_LOCK_ID,))
            conn.commit()
    finally:
        conn.close()
