import pytest


class _Conn:
    def __init__(self):
        self.calls = []
        self.closed = False

    def execute(self, sql, params=()):
        self.calls.append((sql, params))

    def commit(self):
        self.calls.append(("COMMIT", ()))

    def close(self):
        self.closed = True


def _conn_calls(conn, name):
    return [sql for sql, _ in conn.calls if name in sql]


def test_lake_lock_acquires_and_releases_advisory_lock(monkeypatch):
    from jobs import lake_lock as lock_mod

    conn = _Conn()
    monkeypatch.setattr("common.connect_db", lambda: conn)

    with lock_mod.lake_lock():
        assert _conn_calls(conn, "pg_advisory_lock")

    assert _conn_calls(conn, "pg_advisory_unlock")
    assert conn.closed


def test_lake_lock_releases_on_error(monkeypatch):
    from jobs import lake_lock as lock_mod

    conn = _Conn()
    monkeypatch.setattr("common.connect_db", lambda: conn)

    with pytest.raises(RuntimeError, match="boom"):
        with lock_mod.lake_lock():
            raise RuntimeError("boom")

    assert _conn_calls(conn, "pg_advisory_unlock")
    assert conn.closed
