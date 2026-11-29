"""Shared test helpers: sqlite-backed stand-ins for PostgresDatabase."""

import pytest
from sqlalchemy import create_engine

from easy_etl_pg.database.postgres import PostgresDatabase


class SqliteDB(PostgresDatabase):
    """A PostgresDatabase whose engine is a local sqlite file (no server)."""

    def __init__(self, path):
        super().__init__({})
        self.engine = create_engine(f"sqlite:///{path}")

    def connect(self):  # engine already exists
        pass

    def fetch(self, query, params=None):
        if "information_schema" in query:
            return []  # sqlite has no information_schema; extractor falls back to *
        return super().fetch(query, params)

    def count(self, table):
        return self.fetch(f"SELECT COUNT(*) AS n FROM {table}")[0]["n"]


class FakeConnections:
    def __init__(self, source, destination):
        self.source = source
        self.destination = destination

    def connect(self, *a, **k):
        pass

    def close(self):
        pass


class RecordingDB:
    """Records calls made by the Loader/Seeder; can be told to fail."""

    def __init__(self, fail_batches=False, fail_values=()):
        self.calls = []
        self.fail_batches = fail_batches
        self.fail_values = set(fail_values)

    def bulk_insert(self, table, rows, **kwargs):
        self.calls.append(("bulk_insert", table, list(rows), kwargs))
        if self.fail_batches and len(rows) > 1:
            raise RuntimeError("batch failed")
        if any(r.get("id") in self.fail_values for r in rows):
            raise RuntimeError("row failed")
        return len(rows)

    def replace_rows(self, table, rows, key_columns):
        self.calls.append(("replace_rows", table, list(rows), list(key_columns)))
        if self.fail_batches and len(rows) > 1:
            raise RuntimeError("batch failed")
        if any(r.get("id") in self.fail_values for r in rows):
            raise RuntimeError("row failed")
        return len(rows)

    def execute(self, query, params=None):
        self.calls.append(("execute", query, params))

    def fetch(self, query, params=None):
        self.calls.append(("fetch", query, params))
        return []


@pytest.fixture
def make_db(tmp_path):
    def factory(name):
        return SqliteDB(tmp_path / f"{name}.db")

    return factory
