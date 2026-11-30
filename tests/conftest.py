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
    """Records calls made by the Loader/Seeder and behaves like a small table.

    It keeps the rows it has been given (``rows``, starting from ``existing``),
    so conflict handling gives realistic counts: ``ignore`` (and an update
    with no columns to update) returns only the rows really written, upserts
    update the row with the same conflict key, a plain insert of a key that
    exists fails like a unique violation, and a row without the key column gets
    a generated key. ``fetch`` answers the loader's key lookups. It can be told
    to fail whole batches (``fail_batches``) or rows with given ids.
    """

    def __init__(self, fail_batches=False, fail_values=(), existing=None, key="id",
                 error=None):
        self.calls = []
        self.fail_batches = fail_batches
        self.fail_values = set(fail_values)
        self.key = key
        self.rows = [dict(r) for r in (existing or [])]
        self.error = error  # exception raised instead of the default failures
        self._next_key = 1000

    def _fail(self, rows):
        if self.fail_batches and len(rows) > 1:
            raise (self.error or RuntimeError("batch failed"))
        if any(r.get(self.key) in self.fail_values for r in rows):
            raise (self.error or RuntimeError("row failed"))

    def _find(self, row, columns):
        values = [row.get(c) for c in columns]
        if any(v is None for v in values):
            return None
        for existing in self.rows:
            if [existing.get(c) for c in columns] == values:
                return existing
        return None

    def _add(self, row):
        row = dict(row)
        if row.get(self.key) is None:
            self._next_key += 1
            row[self.key] = self._next_key
        if any(r.get(self.key) == row[self.key] for r in self.rows):
            raise RuntimeError("unique violation")
        self.rows.append(row)

    def bulk_insert(self, table, rows, **kwargs):
        self.calls.append(("bulk_insert", table, list(rows), kwargs))
        self._fail(rows)
        conflict = kwargs.get("conflict_columns")
        update = kwargs.get("update_columns")
        if (kwargs.get("ignore") or update is not None) and not conflict:
            raise ValueError("ignore and update_columns need conflict_columns")
        written = 0
        for row in rows:
            existing = self._find(row, conflict) if conflict else None
            if existing is None:
                self._add(row)
                written += 1
            elif kwargs.get("ignore") or update == []:
                continue
            else:
                cols = update if update is not None else [c for c in row if c not in conflict]
                existing.update({c: row[c] for c in cols if c in row})
                written += 1
        return written

    def replace_rows(self, table, rows, key_columns):
        self.calls.append(("replace_rows", table, list(rows), list(key_columns)))
        self._fail(rows)
        for row in rows:
            self.rows = [
                r for r in self.rows
                if [r.get(c) for c in key_columns] != [row.get(c) for c in key_columns]
            ]
            self._add(row)
        return len(rows)

    def execute(self, query, params=None):
        self.calls.append(("execute", query, params))

    def fetch(self, query, params=None):
        params = params or {}
        self.calls.append(("fetch", query, params))
        if "_etl_n" not in query:
            return []
        import re
        out = []
        for branch in query.split(" UNION ALL "):
            n = int(re.search(r"SELECT (\d+) AS _etl_n", branch).group(1))
            key = re.search(r"(\w+) AS _etl_key", branch).group(1)
            pairs = re.findall(r"(\w+) = (?:CAST\()?:(\w+)", branch)
            for row in self.rows:
                # The real database converts types; the fake compares type and
                # value, so it never hides a text/date mismatch.
                if all(type(row.get(c)) is type(params[p]) and row.get(c) == params[p]
                       for c, p in pairs):
                    out.append({"_etl_n": n, "_etl_key": row[key]})
                    break
        return out


@pytest.fixture
def make_db(tmp_path):
    def factory(name):
        return SqliteDB(tmp_path / f"{name}.db")

    return factory
