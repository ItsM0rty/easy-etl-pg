"""Loader, seeder, database layer, connection manager, CLI and logger behaviour."""

import datetime
import io
import json
import logging
import sqlite3
import sys

import psycopg
import pytest
import yaml
from conftest import RecordingDB
from sqlalchemy import exc as sa_exc

from easy_etl_pg import cli
from easy_etl_pg.database.base import is_fatal_db_error
from easy_etl_pg.database.connection_manager import ConfigError, ConnectionManager
from easy_etl_pg.database.postgres import PostgresDatabase
from easy_etl_pg.engine.loader import Loader
from easy_etl_pg.engine.logger import MigrationLogger, SafeStreamHandler, safe_text
from easy_etl_pg.engine.seeder import Seeder


def counts(res):
    return {k: res[k] for k in ("inserted", "failed", "skipped")}


def wrap_db_error(orig):
    return sa_exc.OperationalError("INSERT ...", {}, orig)


# ---- item 1: bulk_insert returns the real count for ignore ----------------

def test_bulk_insert_ignore_returns_rows_really_written(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'old'), (4, 'old')")
    rows = [{"id": i, "v": "new"} for i in range(1, 7)]
    assert db.bulk_insert("t", rows, conflict_columns=["id"], ignore=True) == 4
    assert db.count("t") == 6
    assert db.bulk_insert("t", rows, conflict_columns=["id"], ignore=True) == 0


def test_bulk_insert_other_modes_return_len_rows(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'old')")
    assert db.bulk_insert("t", [{"id": 1, "v": "n"}, {"id": 2, "v": "n"}],
                          conflict_columns=["id"], update_columns=["v"]) == 2
    assert db.bulk_insert("t", [{"id": 3, "v": "n"}]) == 1


def test_unknown_rowcount_is_never_reported_as_inserted(make_db, monkeypatch, caplog):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'old')")
    real = PostgresDatabase._count_rows
    calls = []

    def unknown_first(result):
        calls.append(1)
        return None if len(calls) == 1 else real(result)

    monkeypatch.setattr(PostgresDatabase, "_count_rows", staticmethod(unknown_first))
    rows = [{"id": 1, "v": "x"}, {"id": 2, "v": "x"}]
    with caplog.at_level("WARNING"):
        assert db.bulk_insert("t", rows, conflict_columns=["id"], ignore=True) == 0
    assert "row count" in caplog.text
    assert db.count("t") == 2
    # afterwards the exact count comes from single-row statements
    assert db.bulk_insert("t", [{"id": 1, "v": "x"}, {"id": 3, "v": "x"}],
                          conflict_columns=["id"], ignore=True) == 1


# ---- item 3: rows with different keys ----------------------------------------

def test_rows_with_different_keys_keep_their_values_and_defaults(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT DEFAULT 'dA', b TEXT DEFAULT 'dB')")
    n = db.bulk_insert("t", [{"id": 1, "a": "x"}, {"id": 2, "b": "y"}, {"id": 3},
                             {"id": 4, "a": "p", "b": "q"}])
    assert n == 4
    got = {r["id"]: (r["a"], r["b"]) for r in db.fetch("SELECT * FROM t")}
    assert got == {1: ("x", "dB"), 2: ("dA", "y"), 3: ("dA", "dB"), 4: ("p", "q")}


def test_different_keys_in_one_transaction(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT)")
    with pytest.raises(sa_exc.DBAPIError):
        db.bulk_insert("t", [{"id": 1, "a": "x"}, {"id": 2}, {"id": 2, "nope": 1}])
    assert db.count("t") == 0


def test_upsert_updates_only_columns_present_in_each_group(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'a1', 'b1'), (2, 'a2', 'b2')")
    db.bulk_insert("t", [{"id": 1, "a": "A"}, {"id": 2, "b": "B"}],
                   conflict_columns=["id"], update_columns=["a", "b"])
    got = {r["id"]: (r["a"], r["b"]) for r in db.fetch("SELECT * FROM t")}
    assert got == {1: ("A", "b1"), 2: ("a2", "B")}


def test_replace_rows_with_different_keys_uses_defaults(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT DEFAULT 'dA', b TEXT DEFAULT 'dB')")
    db.execute("INSERT INTO t VALUES (1, 'old', 'old'), (2, 'old', 'old')")
    db.replace_rows("t", [{"id": 1, "a": "R"}, {"id": 2, "b": "S"}], ["id"])
    got = {r["id"]: (r["a"], r["b"]) for r in db.fetch("SELECT * FROM t")}
    assert got == {1: ("R", "dB"), 2: ("dA", "S")}


def test_loader_update_with_rows_of_different_keys(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'a1', 'b1'), (2, 'a2', 'b2')")
    schema = {"destination_table": "t", "conflict_strategy": "update"}
    res = Loader(db).load_batch([{"id": 1, "a": "A"}, {"id": 2, "b": "B"}, {"id": 3, "a": "n"}], schema)
    assert counts(res) == {"inserted": 3, "failed": 0, "skipped": 0}
    got = {r["id"]: (r["a"], r["b"]) for r in db.fetch("SELECT * FROM t")}
    assert got == {1: ("A", "b1"), 2: ("a2", "B"), 3: ("n", None)}


def test_loader_fallback_calculates_update_columns_per_row():
    db = RecordingDB(fail_batches=True)
    rows = [{"id": 1, "a": "A"}, {"id": 2, "b": "B"}]
    Loader(db).load_batch(rows, {"destination_table": "t", "conflict_strategy": "update"})
    singles = [c for c in db.calls if len(c[2]) == 1]
    assert [c[3]["update_columns"] for c in singles] == [["a"], ["b"]]


# ---- item 4: _insert_query ---------------------------------------------------

@pytest.mark.parametrize("kwargs", [{"ignore": True}, {"update_columns": ["v"]}, {"update_columns": []}])
def test_insert_query_needs_conflict_columns(kwargs):
    with pytest.raises(ValueError):
        PostgresDatabase._insert_query("t", ["id", "v"], **kwargs)
    with pytest.raises(ValueError):
        PostgresDatabase({}).bulk_insert("t", [{"id": 1}], **kwargs)


def test_empty_update_columns_means_do_nothing():
    q = PostgresDatabase._insert_query("t", ["id", "v"], ["id"], [])
    assert q.endswith("ON CONFLICT (id) DO NOTHING")
    q = PostgresDatabase._insert_query("t", ["id", "v"], ["id"], None)
    assert "DO UPDATE SET v = EXCLUDED.v" in q


def test_update_with_every_column_a_conflict_column_counts_nothing_as_inserted(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    db.execute("INSERT INTO t VALUES (1)")
    schema = {"destination_table": "t", "conflict_strategy": "update"}
    res = Loader(db).load_batch([{"id": 1}, {"id": 2}], schema)
    assert counts(res) == {"inserted": 1, "failed": 0, "skipped": 1}
    assert res["destination_ids"] == [1, 2]
    assert db.count("t") == 2


def test_conflict_column_missing_from_rows_still_inserts_generated_keys(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    assert db.bulk_insert("t", [{"v": "a"}, {"v": "b"}], conflict_columns=["id"], ignore=True) == 2
    res = Loader(db).load_batch([{"v": "c"}], {"destination_table": "t"})
    assert counts(res) == {"inserted": 1, "failed": 0, "skipped": 0}
    # The database generated the key; it is returned and is the new row's real id.
    assert res["destination_ids"] == [3]
    assert db.fetch("SELECT id FROM t WHERE v = 'c'")[0]["id"] == 3


# ---- item 2: load_batch result -------------------------------------------------

def check_totals(loader, res, n):
    assert res["inserted"] + res["failed"] + res["skipped"] == n
    assert len(res["destination_ids"]) == n
    stats = loader.get_statistics()
    assert (stats["total_inserted"], stats["total_failed"], stats["total_skipped"]) == (
        res["inserted"], res["failed"], res["skipped"])


def test_ignore_on_key_counts_skipped_rows_and_keeps_keys():
    db = RecordingDB(existing=[{"id": 2, "name": "old"}])
    loader = Loader(db)
    res = loader.load_batch([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}], {"destination_table": "t"})
    assert counts(res) == {"inserted": 1, "failed": 0, "skipped": 1}
    assert res["destination_ids"] == [1, 2]
    assert not [c for c in db.calls if c[0] == "fetch"]  # no lookup needed
    check_totals(loader, res, 2)


def test_failed_middle_row_is_none_and_totals_agree():
    db = RecordingDB(fail_batches=True, fail_values={2})
    loader = Loader(db)
    rows = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}]
    for strategy in ("ignore", "update", "replace", "insert"):
        db.rows.clear()
        res = loader.load_batch(rows, {"destination_table": "t", "conflict_strategy": strategy})
        assert counts(res) == {"inserted": 2, "failed": 1, "skipped": 0}, strategy
        assert res["destination_ids"] == [1, None, 3], strategy
    stats = loader.get_statistics()
    assert (stats["total_inserted"], stats["total_failed"]) == (8, 4)


def test_ignore_on_non_key_column_maps_skipped_rows_to_the_existing_row():
    existing = [{"id": 1, "email": "a@x"}, {"id": 5, "email": "e@x"}]
    db = RecordingDB(existing=existing)
    loader = Loader(db)
    schema = {"destination_table": "t", "conflict_columns": ["email"]}
    rows = [
        {"id": 5, "email": "a@x"},   # skipped: its own id 5 belongs to ANOTHER existing row
        {"id": 7, "email": "n@x"},   # inserted
        {"id": 8, "email": "n@x"},   # duplicate conflict key in the batch: skipped, maps to 7
        {"id": 9, "email": None},    # NULL never conflicts: inserted
    ]
    res = loader.load_batch(rows, schema)
    assert counts(res) == {"inserted": 2, "failed": 0, "skipped": 2}
    assert res["destination_ids"] == [1, 7, 7, 9]
    check_totals(loader, res, 4)
    fetches = [c for c in db.calls if c[0] == "fetch"]
    assert len(fetches) == 1 and "a@x" in fetches[0][2].values()  # one batched, bound lookup


def test_ignore_row_by_row_path_gives_the_same_answer():
    existing = [{"id": 1, "email": "a@x"}, {"id": 5, "email": "e@x"}]
    db = RecordingDB(existing=existing, fail_batches=True)
    schema = {"destination_table": "t", "conflict_columns": ["email"]}
    rows = [{"id": 5, "email": "a@x"}, {"id": 7, "email": "n@x"}, {"id": 8, "email": "n@x"}]
    res = Loader(db).load_batch(rows, schema)
    assert counts(res) == {"inserted": 1, "failed": 0, "skipped": 2}
    assert res["destination_ids"] == [1, 7, 7]


def test_inserted_only_batch_needs_no_lookup_but_generated_keys_do():
    db = RecordingDB()
    schema = {"destination_table": "t", "conflict_columns": ["email"]}
    res = Loader(db).load_batch([{"id": 1, "email": "a"}, {"id": 2, "email": "b"}], schema)
    assert res["destination_ids"] == [1, 2] and not [c for c in db.calls if c[0] == "fetch"]
    res = Loader(db).load_batch([{"email": "c"}, {"email": None}], schema)
    assert counts(res) == {"inserted": 2, "failed": 0, "skipped": 0}
    assert res["destination_ids"][0] == db.rows[2]["id"]
    assert res["destination_ids"][1] is None  # NULL conflict column: cannot be looked up


def test_composite_conflict_columns_and_non_id_destination_key():
    existing = [{"pk": 10, "a": 1, "b": 1}]
    db = RecordingDB(existing=existing, key="pk")
    schema = {"destination_table": "t", "conflict_columns": ["a", "b"], "destination_primary_key": "pk"}
    rows = [{"pk": 99, "a": 1, "b": 1}, {"pk": 11, "a": 2, "b": 2}, {"a": 3, "b": 3}]
    res = Loader(db).load_batch(rows, schema)
    assert counts(res) == {"inserted": 2, "failed": 0, "skipped": 1}
    assert res["destination_ids"][:2] == [10, 11]
    assert res["destination_ids"][2] == db.rows[-1]["pk"]


def test_update_and_replace_ids_follow_duplicate_conflict_keys_and_generated_keys():
    for strategy in ("update", "replace"):
        db = RecordingDB(existing=[{"id": 1, "email": "a", "v": 0}])
        schema = {"destination_table": "t", "conflict_columns": ["email"], "conflict_strategy": strategy}
        rows = [{"id": 2, "email": "n", "v": 1}, {"id": 3, "email": "n", "v": 2}, {"email": "a", "v": 3}]
        res = Loader(db).load_batch(rows, schema)
        assert counts(res) == {"inserted": 3, "failed": 0, "skipped": 0}
        assert res["destination_ids"][0] == res["destination_ids"][1], strategy
        assert res["destination_ids"][2] is not None, strategy


def test_loader_ids_on_real_sqlite_with_generated_keys_and_other_key_name(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (pk INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT UNIQUE, name TEXT)")
    db.execute("INSERT INTO t (email, name) VALUES ('a@x', 'A'), ('b@x', 'B')")
    schema = {"destination_table": "t", "destination_primary_key": "pk", "conflict_columns": ["email"]}
    loader = Loader(db)
    rows = [{"email": "b@x", "name": "dup"}, {"email": "n@x", "name": "N"},
            {"email": "n@x", "name": "N2"}, {"email": "a@x", "name": "dup"}]
    res = loader.load_batch(rows, schema)
    assert counts(res) == {"inserted": 1, "failed": 0, "skipped": 3}
    new_pk = db.fetch("SELECT pk FROM t WHERE email = 'n@x'")[0]["pk"]
    assert res["destination_ids"] == [2, new_pk, new_pk, 1]
    check_totals(loader, res, 4)
    assert db.count("t") == 3


def test_load_batch_empty_and_invalid_inputs():
    res = Loader(RecordingDB()).load_batch([], {"destination_table": "t"})
    assert res == {"inserted": 0, "failed": 0, "skipped": 0, "destination_ids": []}
    with pytest.raises(ValueError):
        Loader(RecordingDB()).load_batch([{"id": 1}], {"destination_table": "t", "conflict_columns": "id"})


def test_load_stream_sums_the_new_results():
    db = RecordingDB(existing=[{"id": 2}])
    loader = Loader(db, batch_size=2)
    res = loader.load_stream(iter([{"id": i} for i in range(1, 6)]), {"destination_table": "t"})
    assert res["inserted"] == 4 and res["skipped"] == 1 and res["failed"] == 0
    assert res["destination_ids"] == [1, 2, 3, 4, 5]
    assert loader.get_statistics()["batches_processed"] == 3


def test_removed_private_helpers_are_gone():
    for name in ("_insert_batch", "_insert_with_fallback", "_upsert_batch",
                 "_insert_ignore_batch", "_upsert_with_fallback"):
        assert not hasattr(Loader, name)


# ---- item 5: connection loss stops the load ---------------------------------

class FakeState:
    def __init__(self, sqlstate):
        self.sqlstate = sqlstate


def db_error(cls, sqlstate=None):
    err = cls("boom")
    if sqlstate is not None:
        err = type(f"E{sqlstate}", (cls,), {"sqlstate": sqlstate})("boom")
    return err


FATAL = [
    wrap_db_error(psycopg.errors.ConnectionTimeout("t")),
    wrap_db_error(psycopg.errors.AdminShutdown("s")),
    wrap_db_error(psycopg.OperationalError("no state")),
    wrap_db_error(psycopg.InterfaceError("closed")),
    wrap_db_error(psycopg.errors.ConnectionFailure("f")),
    wrap_db_error(psycopg.errors.TooManyConnections("f")),
    ConnectionError("lost"),
    TimeoutError("slow"),
    OSError("socket"),
    psycopg.errors.CrashShutdown("c"),
]
ROW_LEVEL = [
    sa_exc.IntegrityError("s", {}, psycopg.errors.UniqueViolation("u")),
    sa_exc.DataError("s", {}, psycopg.errors.InvalidTextRepresentation("d")),
    sa_exc.ProgrammingError("s", {}, psycopg.errors.UndefinedColumn("p")),
    sa_exc.ProgrammingError("s", {}, psycopg.ProgrammingError("cannot adapt type 'dict'")),
    wrap_db_error(psycopg.errors.DeadlockDetected("d")),
    wrap_db_error(psycopg.errors.SerializationFailure("d")),
    wrap_db_error(psycopg.errors.QueryCanceled("57014: a statement timeout may be one slow row")),
    sa_exc.OperationalError("s", {}, sqlite3.OperationalError("database is locked")),
    sa_exc.IntegrityError("s", {}, sqlite3.IntegrityError("UNIQUE")),
    ValueError("bad row"),
]


@pytest.mark.parametrize("exc", FATAL, ids=lambda e: type(e).__name__)
def test_fatal_errors_are_recognised(exc):
    assert is_fatal_db_error(exc)


@pytest.mark.parametrize("exc", ROW_LEVEL, ids=lambda e: type(getattr(e, "orig", e)).__name__)
def test_row_level_errors_keep_the_fallback(exc):
    assert not is_fatal_db_error(exc)


def test_invalidated_connection_is_fatal():
    err = sa_exc.DBAPIError("s", {}, sqlite3.OperationalError("x"), connection_invalidated=True)
    assert is_fatal_db_error(err)


@pytest.mark.parametrize("exc", FATAL[:6], ids=lambda e: type(getattr(e, "orig", e)).__name__)
def test_loader_stops_on_the_first_fatal_error(exc):
    db = RecordingDB(fail_batches=True, error=exc)
    rows = [{"id": i} for i in range(50)]
    for strategy in ("ignore", "update", "replace", "insert"):
        db.calls.clear()
        with pytest.raises(type(exc)):
            Loader(db).load_batch(rows, {"destination_table": "t", "conflict_strategy": strategy})
        assert len(db.calls) == 1, strategy


def test_loader_stops_when_the_connection_drops_part_way_through_the_rows():
    class Dropping(RecordingDB):
        def bulk_insert(self, table, rows, **kw):
            if len(rows) == 1 and rows[0]["id"] == 3:
                self.calls.append(("bulk_insert", table, list(rows), kw))
                raise ConnectionError("lost")
            return super().bulk_insert(table, rows, **kw)

    db = Dropping(fail_batches=True)
    loader = Loader(db)
    with pytest.raises(ConnectionError):
        loader.load_batch([{"id": i} for i in range(1, 10)], {"destination_table": "t"})
    assert len(db.calls) == 1 + 3  # the batch, then rows 1..3
    assert loader.get_statistics()["total_inserted"] == 2


def test_loader_row_level_errors_still_fall_back():
    db = RecordingDB(fail_batches=True, fail_values={2}, error=ROW_LEVEL[0])
    res = Loader(db).load_batch([{"id": 1}, {"id": 2}, {"id": 3}], {"destination_table": "t"})
    assert counts(res) == {"inserted": 2, "failed": 1, "skipped": 0}


def test_seeder_stops_on_fatal_error_but_keeps_going_on_row_errors():
    db = RecordingDB(fail_batches=True, error=ConnectionError("lost"))
    with pytest.raises(ConnectionError):
        Seeder(db).seed_table("t", [{"id": i} for i in range(20)])
    assert len(db.calls) == 1
    db = RecordingDB(fail_batches=True, fail_values={2}, error=ROW_LEVEL[0])
    seeder = Seeder(db)
    res = seeder.seed_table("t", [{"id": 1}, {"id": 2}, {"id": 3}], "replace", ["id"])
    assert res == {"inserted": 2, "failed": 1}
    assert seeder.get_statistics()["total_failed"] == 1


# ---- item 6: JSON values --------------------------------------------------------

def test_dicts_and_lists_become_json_text_on_sqlite(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, j TEXT)")
    when = datetime.datetime(2024, 1, 2, 3, 4)
    db.bulk_insert("t", [{"id": 1, "j": {"a": [1, 2], "when": when}}, {"id": 2, "j": [1, "x"]},
                         {"id": 3, "j": '{"already": "text"}'}])
    db.replace_rows("t", [{"id": 2, "j": {"r": 1}}], ["id"])
    got = {r["id"]: r["j"] for r in db.fetch("SELECT * FROM t")}
    assert json.loads(got[1]) == {"a": [1, 2], "when": "2024-01-02T03:04:00"}
    assert json.loads(got[2]) == {"r": 1}
    assert got[3] == '{"already": "text"}'


@pytest.fixture(autouse=True)
def logging_enabled(monkeypatch):
    # another test module disables logging globally at import time
    monkeypatch.setattr(logging.root.manager, "disable", 0)


@pytest.fixture
def pg_like(make_db, monkeypatch):
    """A database that behaves as PostgreSQL for the JSON preparation only."""
    db = make_db("a")
    monkeypatch.setattr(db, "_is_postgres", lambda: True)
    lookups = []
    types = {"id": "integer", "j": "jsonb", "j2": "json", "arr": "integer[]", "ja": "jsonb[]", "t": "text"}

    def column_types(table):
        lookups.append(table)
        return types

    monkeypatch.setattr(db, "_column_types", column_types)
    db.lookups = lookups
    return db


def test_json_columns_get_wrappers_arrays_stay_lists(pg_like):
    from psycopg.types.json import Json, Jsonb
    rows = [{"id": 1, "j": {"a": 1}, "j2": [1], "arr": [1, 2], "ja": [{"k": 1}], "t": "x", "n": None},
            {"id": 2, "j": '{"s": 1}', "j2": 5, "arr": None, "ja": None, "t": None}]
    out = pg_like._prepare_json("t", rows)
    assert isinstance(out[0]["j"], Jsonb) and out[0]["j"].dumps(out[0]["j"].obj) == '{"a": 1}'
    assert isinstance(out[0]["j2"], Json) and out[0]["j2"].dumps(out[0]["j2"].obj) == "[1]"
    assert out[0]["arr"] == [1, 2] and out[0]["t"] == "x"
    assert isinstance(out[0]["ja"][0], Jsonb)
    assert out[1]["j"] == '{"s": 1}'          # already-serialised text is untouched
    assert isinstance(out[1]["j2"], Json)      # a JSON number into a json column
    assert rows[0]["j"] == {"a": 1}            # the caller's rows are not modified


def test_column_types_are_only_looked_up_when_a_batch_has_values_that_need_them(pg_like):
    # Text and NULL never need a column type. Numbers and booleans do now: a JSON
    # column needs them wrapped even when the batch has no dict or list.
    pg_like._prepare_json("t", [{"j": "text", "arr": None}])
    assert pg_like.lookups == []
    pg_like._prepare_json("t", [{"id": 1, "arr": [1]}])
    pg_like._prepare_json("t", [{"j": True}])
    assert pg_like.lookups == ["t", "t"]


def test_nested_values_serialise_exactly_or_fail_clearly(pg_like):
    import decimal
    import uuid
    row = {"id": 1, "j": {"d": datetime.date(2024, 1, 2), "u": uuid.UUID(int=1),
                          "dec": decimal.Decimal("1.10"), "t": datetime.time(1, 2)}}
    wrapped = pg_like._prepare_json("t", [row])[0]["j"]
    assert json.loads(wrapped.dumps(wrapped.obj)) == {
        "d": "2024-01-02", "u": "00000000-0000-0000-0000-000000000001", "dec": 1.1, "t": "01:02:00"}
    for bad in (decimal.Decimal("1.00000000000000000001"), float("nan"), b"bytes", {1, 2}):
        with pytest.raises(ValueError) as err:
            pg_like._prepare_json("t", [{"id": 1, "j": {"v": bad}}])
        assert "j" in str(err.value) and "00000000000000000001" not in str(err.value)


def test_unknown_table_leaves_rows_alone(make_db, monkeypatch):
    db = make_db("a")
    monkeypatch.setattr(db, "_is_postgres", lambda: True)
    monkeypatch.setattr(db, "_column_types", lambda table: None)
    rows = [{"id": 1, "j": {"a": 1}}]
    assert db._prepare_json("nope", rows) is rows


# ---- item 7: validation ------------------------------------------------------------

@pytest.mark.parametrize("value", [0, -1, None, "5", 1.5, True])
def test_batch_size_must_be_a_positive_integer(value):
    with pytest.raises(ValueError, match="batch_size"):
        Loader(RecordingDB(), batch_size=value)
    with pytest.raises(ValueError, match="batch_size"):
        Seeder(RecordingDB(), batch_size=value)


@pytest.mark.parametrize("strategy", ["append", "", "IGNORE", None, 3])
def test_unknown_strategy_is_rejected_before_any_write(strategy):
    db = RecordingDB()
    with pytest.raises(ValueError, match="conflict_strategy"):
        Loader(db).load_batch([{"id": 1}], {"destination_table": "t", "conflict_strategy": strategy})
    with pytest.raises(ValueError, match="conflict_strategy"):
        Seeder(db).seed_table("t", [{"id": 1}], strategy)
    assert db.calls == []


@pytest.mark.parametrize("columns", ["id", [], [""], [1], ["a", None]])
def test_bad_conflict_columns_are_rejected(columns):
    db = RecordingDB()
    with pytest.raises(ValueError, match="conflict_columns"):
        Seeder(db).seed_table("t", [{"id": 1}], "ignore", columns)
    assert db.calls == []


def write_seed(tmp_path, name, content):
    seeds = tmp_path / "seeds"
    seeds.mkdir(exist_ok=True)
    path = seeds / name
    path.write_text(content if isinstance(content, str) else yaml.safe_dump(content), encoding="utf-8")
    return seeds, path


def test_read_seed_file_returns_the_validated_content(tmp_path):
    seeds, path = write_seed(tmp_path, "a.yaml", {
        "destination_table": "roles", "conflict_strategy": "update", "conflict_columns": ["code"],
        "data": [{"id": 1, "code": "x"}]})
    seed = Seeder(RecordingDB(), seed_dir=str(seeds)).read_seed_file(path)
    assert seed == {"destination_table": "roles", "data": [{"id": 1, "code": "x"}],
                    "conflict_strategy": "update", "conflict_columns": ["code"]}
    _, path = write_seed(tmp_path, "b.yaml", {"destination_table": "roles", "data": []})
    seed = Seeder(RecordingDB()).read_seed_file(path)
    assert seed["data"] == [] and seed["conflict_strategy"] is None and seed["conflict_columns"] is None


@pytest.mark.parametrize("content, message", [
    ("this: [is: not valid\n", "not valid YAML"),
    ("- a\n- b\n", "mapping"),
    ({"data": [{"id": 1}]}, "destination_table"),
    ({"destination_table": "", "data": []}, "destination_table"),
    ({"destination_table": "t", "data": {"id": 1}}, "list of mappings"),
    ({"destination_table": "t", "data": ["SECRETVALUE"]}, "not a mapping"),
    ({"destination_table": "t", "data": [{1: "x"}]}, "column name"),
    ({"destination_table": "t", "data": [], "conflict_strategy": "append"}, "conflict_strategy"),
    ({"destination_table": "t", "data": [], "conflict_columns": "id"}, "conflict_columns"),
])
def test_read_seed_file_rejects_bad_files(tmp_path, content, message):
    _, path = write_seed(tmp_path, "bad.yaml", content)
    with pytest.raises(ValueError, match=message) as err:
        Seeder(RecordingDB()).read_seed_file(path)
    assert "SECRETVALUE" not in str(err.value)


def test_read_seed_file_missing_file_and_load_from_yaml_uses_it(tmp_path):
    seeds, _ = write_seed(tmp_path, "bad.yaml", {"destination_table": "t", "data": "nope"})
    seeder = Seeder(RecordingDB(), seed_dir=str(seeds))
    with pytest.raises(FileNotFoundError):
        seeder.read_seed_file(tmp_path / "missing.yaml")
    with pytest.raises(FileNotFoundError):
        seeder.load_from_yaml("missing.yaml")
    with pytest.raises(ValueError, match="list of mappings"):
        seeder.load_from_yaml("bad.yaml")
    write_seed(tmp_path, "ok.yaml", {"destination_table": "t", "data": [{"id": 1}, {"id": 2}]})
    assert seeder.load_from_yaml("ok.yaml") == {"inserted": 2, "failed": 0}


def test_seeder_statistics_agree_when_a_later_batch_fails():
    db = RecordingDB(fail_values={3})
    seeder = Seeder(db, batch_size=2)
    res = seeder.seed_table("t", [{"id": i} for i in range(1, 6)], "insert")
    assert res == {"inserted": 4, "failed": 1}
    assert seeder.get_statistics() == {"total_inserted": 4, "total_failed": 1, "total_skipped": 0}


def test_seeder_ignore_counts_only_new_rows():
    db = RecordingDB(existing=[{"id": 1}])
    seeder = Seeder(db)
    assert seeder.seed_table("t", [{"id": 1}, {"id": 2}]) == {"inserted": 1, "failed": 0}
    assert seeder.get_statistics()["total_skipped"] == 1


def test_seeder_update_with_rows_of_different_keys(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'a1', 'b1')")
    Seeder(db).seed_table("t", [{"id": 1, "a": "A"}, {"id": 2, "b": "B"}], "update", ["id"])
    got = {r["id"]: (r["a"], r["b"]) for r in db.fetch("SELECT * FROM t")}
    assert got == {1: ("A", "b1"), 2: (None, "B")}


# ---- item 8: ConnectionManager ----------------------------------------------------

def write_config(path, password="pw", username="user", extra=""):
    path.write_text(
        f"database:\n  host: h\n  name: n\n  username: {username}\n  password: {password}\n{extra}",
        encoding="utf-8")


def test_source_pool_is_closed_when_the_destination_cannot_connect(tmp_path, monkeypatch):
    write_config(tmp_path / "source.yaml")
    (tmp_path / "destination.yaml").write_text(
        "database:\n  host: h\n  name: n\n  username: u\n", encoding="utf-8")  # no password
    closed = []
    monkeypatch.setattr(PostgresDatabase, "connect", lambda self: None)
    monkeypatch.setattr(PostgresDatabase, "close", lambda self: closed.append(self))
    manager = ConnectionManager(config_dir=str(tmp_path))
    source_cfg = ConnectionManager().load_yaml(tmp_path / "source.yaml")["database"]

    def connect(self):
        if self.config != source_cfg:
            raise ValueError("destination refused")

    monkeypatch.setattr(PostgresDatabase, "connect", connect)
    with pytest.raises(ValueError, match="destination refused"):
        manager.connect()
    assert len(closed) == 2 and manager.source is None and manager.destination is None


@pytest.mark.parametrize("raw", ["yes", "0123", "12345", "1.0e+3", "true", "no", "0.5"])
@pytest.mark.parametrize("key", ["password", "username"])
def test_unquoted_yaml_values_that_are_not_text_are_rejected_without_the_value(tmp_path, raw, key):
    write_config(tmp_path / "s.yaml", **{key: raw})
    with pytest.raises(ConfigError) as err:
        ConnectionManager().load_yaml(tmp_path / "s.yaml")
    message = str(err.value)
    assert f"database.{key}" in message and "quote" in message
    for digits in ("0123", "12345", "1.0e+3", "0.5", "83"):  # the value, or what YAML made of it
        assert digits not in message


def test_quoted_and_env_values_stay_text_and_missing_password_is_unchanged(tmp_path, monkeypatch):
    monkeypatch.setenv("ETL_TEST_PW", "0123")
    write_config(tmp_path / "s.yaml", password="'0123'")
    assert ConnectionManager().load_yaml(tmp_path / "s.yaml")["database"]["password"] == "0123"
    write_config(tmp_path / "s.yaml", password="${ETL_TEST_PW}")
    assert ConnectionManager().load_yaml(tmp_path / "s.yaml")["database"]["password"] == "0123"
    write_config(tmp_path / "s.yaml", password="")  # null password: same as before
    config = ConnectionManager().load_yaml(tmp_path / "s.yaml")["database"]
    assert config["password"] is None
    with pytest.raises(ValueError, match="password"):
        PostgresDatabase(config).connect()


# ---- item 9: CLI ----------------------------------------------------------------------

@pytest.mark.parametrize("argv", [
    ["--validate-config", "--seed"],
    ["--validate-config", "--reset-sequences", "x.txt"],
    ["--seed", "--reset-sequences", "x.txt"],
    ["--seed-files", "a.yaml"],
    ["--seed", "--tables", "users"],
    ["--reset-sequences", "x.txt", "--tables", "users"],
])
def test_mode_flag_conflicts_are_usage_errors(argv, capsys):
    assert cli.main(argv) == 2
    assert "usage" in capsys.readouterr().err.lower()


@pytest.mark.parametrize("error", [
    FileNotFoundError("Seed file not found: seeds/a.yaml"),
    ValueError("Unknown table(s): userz"),
    ValueError("No schemas found in schemas"),
    ConfigError("config invalid"),
])
def test_cli_reports_known_errors_briefly_with_exit_1(monkeypatch, capsys, tmp_path, error):
    class Boom:
        def __init__(self, *a, **k):
            pass

        def run_migration(self, **k):
            raise error

        run_seed = run_migration

    class CM:
        def __init__(self, config_dir=None):
            pass

        def connect(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(cli, "MigrationRunner", Boom)
    monkeypatch.setattr(cli, "ConnectionManager", CM)
    for extra in ([], ["--seed"], ["--seed", "--dry-run"]):
        assert cli.main(["--log-dir", str(tmp_path / "l"), *extra]) == 1
        err = capsys.readouterr().err.strip().splitlines()
        assert err[-1] == f"Error: {error}"


def cp1252_stream():
    return io.TextIOWrapper(io.BytesIO(), encoding="cp1252", write_through=True)


def test_say_and_log_handler_survive_a_cp1252_console(monkeypatch):
    out = cp1252_stream()
    monkeypatch.setattr(sys, "stdout", out)
    cli._say("reset caf\u0142: 5 \u2192 done")
    assert b"\\u0142" in out.buffer.getvalue() and b"done" in out.buffer.getvalue()
    assert safe_text("a\u2192b", cp1252_stream()) == "a\\u2192b"
    assert safe_text("plain", io.StringIO()) == "plain"

    stream = cp1252_stream()
    handler = SafeStreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger = logging.Logger("cp1252-test")  # noqa: LOG001
    logger.addHandler(handler)
    logger.warning("table \u2192 customers_\u0142")
    assert b"customers_\\u0142" in stream.buffer.getvalue()


def test_migration_logger_console_survives_cp1252(tmp_path, monkeypatch):
    err = cp1252_stream()
    monkeypatch.setattr(sys, "stderr", err)
    log = MigrationLogger(str(tmp_path / "l"), "u", console=True)
    log.log_info("table \u2192 customers_\u0142")
    log.log_info("after")
    log.close()
    assert b"after" in err.buffer.getvalue()
    assert "customers_\u0142" in (tmp_path / "l" / "migration.log").read_text(encoding="utf-8")


# ---- item 10: logger --------------------------------------------------------------------

def test_log_error_handles_datetimes_and_odd_values(tmp_path):
    log = MigrationLogger(str(tmp_path), "m1", console=False)
    when = datetime.datetime(2024, 1, 2, 3, 4)
    log.log_error("boom", table="t", data={"when": when, "d": datetime.date(2024, 1, 2), "o": object()})
    assert log.stats["total_errors"] == 1
    detail = json.loads((tmp_path / "error_details_m1.log").read_text().splitlines()[0])
    assert detail["data"]["when"] == str(when)
    log.close()


def test_two_loggers_do_not_share_handlers_or_files(tmp_path):
    a = MigrationLogger(str(tmp_path / "A"), "a", console=False)
    b = MigrationLogger(str(tmp_path / "B"), "b", console=False)
    a.log_info("message from A")
    b.log_info("message from B")
    a.close()
    b.log_info("B still logging after A closed")
    b.close()
    a_text = (tmp_path / "A" / "migration.log").read_text()
    b_text = (tmp_path / "B" / "migration.log").read_text()
    assert "message from A" in a_text and "message from B" not in a_text
    assert "B still logging" in b_text and "message from A" not in b_text


def test_loggers_started_with_the_same_name_get_separate_files(tmp_path):
    a = MigrationLogger(str(tmp_path), "migration_20240101_000000", console=False)
    b = MigrationLogger(str(tmp_path), "migration_20240101_000000", console=False)
    assert a.migration_name != b.migration_name
    a.log_error("from a", data={"k": 1})
    b.log_error("from b", data={"k": 2})
    a.log_summary()
    b.log_summary()
    files = {p.name for p in tmp_path.glob("error_details_*.log")}
    assert len(files) == 2
    for path in tmp_path.glob("error_details_*.log"):
        assert len(path.read_text().splitlines()) == 1
    assert len(list(tmp_path.glob("summary_*.json"))) == 2
    # the name can be used again once its owner is closed
    c = MigrationLogger(str(tmp_path), "migration_20240101_000000", console=False)
    assert c.migration_name == "migration_20240101_000000"
    c.close()


def test_close_is_repeatable_and_releases_the_files(tmp_path):
    log = MigrationLogger(str(tmp_path), "m", console=False)
    log.log_info("hello")
    log.close()
    log.close()
    log._close_loggers()
    log.log_info("after close does not raise")
    (tmp_path / "migration.log").unlink()  # fails on Windows if the file is still open
    (tmp_path / "data_m.log").unlink()
    (tmp_path / "errors.log").unlink()


def test_progress_totals_are_not_double_counted(tmp_path):
    log = MigrationLogger(str(tmp_path), "m", console=False)
    log.log_table_start("t")
    log.log_table_progress("t", rows_read=10)
    log.log_table_progress("t", rows_read=20)
    assert log.stats["tables"]["t"]["rows_read"] == 20 and log.stats["total_rows_read"] == 20
    log.log_batch_result("t", 1, 5, 0, 0, 0.1)
    log.log_table_progress("t", rows_inserted=5)
    assert log.stats["tables"]["t"]["rows_inserted"] == 5 and log.stats["total_rows_inserted"] == 5
    log.close()


# ---- ad hoc sanity: the replace strategy keeps working through the new loader ---------

def test_replace_through_loader_returns_ids(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    db.execute("INSERT INTO t VALUES (1, 'old')")
    res = Loader(db).load_batch([{"id": 1, "v": "n"}, {"id": 2, "v": "n"}],
                                {"destination_table": "t", "conflict_strategy": "replace"})
    assert counts(res) == {"inserted": 2, "failed": 0, "skipped": 0}
    assert res["destination_ids"] == [1, 2]


# ---- destination key lookups are matched by the database, by ordinal ---------

class OrdinalDB(RecordingDB):
    """Answers lookups like a database that converts types: any key matches."""

    def __init__(self, answer, **kw):
        super().__init__(**kw)
        self.answer = answer  # function(ordinal, params) -> key or None

    def fetch(self, query, params=None):
        import re
        self.calls.append(("fetch", query, params))
        out = []
        for branch in query.split(" UNION ALL "):
            n = int(re.search(r"SELECT (\d+) AS _etl_n", branch).group(1))
            key = self.answer(n, params)
            if key is not None:
                out.append({"_etl_n": n, "_etl_key": key})
        return out


def fetch_calls(db):
    return [c for c in db.calls if c[0] == "fetch"]


class SkipAll(OrdinalDB):
    """Every row is reported as already present."""

    def bulk_insert(self, table, rows, **kw):
        self.calls.append(("bulk_insert", table, list(rows), kw))
        return 0


def test_lookup_result_is_matched_by_ordinal_not_by_comparing_values():
    # the database says the text date matches an existing row; Python would
    # never find it by comparing the row value with what the database returns
    schema = {"destination_table": "t", "conflict_columns": ["d"]}
    res = Loader(SkipAll(lambda n, p: 500)).load_batch([{"id": 2, "d": "2020-01-02"}], schema)
    assert res["destination_ids"] == [500]
    res = Loader(SkipAll(lambda n, p: None)).load_batch([{"id": 2, "d": "x"}], schema)
    assert res["destination_ids"] == [None]  # not certain: never guess the row's own key


def test_ignore_skipped_row_with_equivalent_text_gets_the_existing_key():
    class Skipping(OrdinalDB):
        def bulk_insert(self, table, rows, **kw):
            self.calls.append(("bulk_insert", table, list(rows), kw))
            return 0  # the database recognised every row as already present

    db = Skipping(lambda n, p: 500)
    schema = {"destination_table": "t", "conflict_columns": ["d"]}
    res = Loader(db).load_batch([{"id": 2, "d": "2020-01-02"}], schema)
    assert counts(res) == {"inserted": 0, "failed": 0, "skipped": 1}
    assert res["destination_ids"] == [500]
    sql, params = fetch_calls(db)[0][1:]
    assert "UNION ALL" not in sql and "_etl_n" in sql and params == {"p0": "2020-01-02"}


def test_keys_are_combined_only_when_value_and_type_are_identical():
    class Skipping(OrdinalDB):
        def bulk_insert(self, table, rows, **kw):
            return 0

    db = Skipping(lambda n, p: 100 + n)
    keys = [True, 1, 1.0, "1", 1, "ab", "ab   "]
    rows = [{"id": i, "k": k} for i, k in enumerate(keys)]
    res = Loader(db).load_batch(rows, {"destination_table": "t", "conflict_columns": ["k"]})
    sql = fetch_calls(db)[0][1]
    assert sql.count("UNION ALL") == 5  # six distinct (type, value) keys
    assert res["destination_ids"][1] == res["destination_ids"][4]  # identical 1 and 1
    assert len(set(res["destination_ids"])) == 6


def test_lookup_queries_stay_within_parameter_and_branch_limits():
    class Skipping(OrdinalDB):
        def bulk_insert(self, table, rows, **kw):
            return 0

    db = Skipping(lambda n, p: n)
    rows = [{"id": i, "a": i, "b": str(i)} for i in range(1, 1001)]
    res = Loader(db, batch_size=1000).load_batch(
        rows, {"destination_table": "t", "conflict_columns": ["a", "b"]})
    calls = fetch_calls(db)
    assert len(calls) == 5
    assert all(len(c[2]) <= 900 and c[1].count("UNION ALL") < 200 for c in calls)
    assert all(i is not None for i in res["destination_ids"])


@pytest.mark.parametrize("strategy", ["update", "replace"])
@pytest.mark.parametrize("pair", [("2020-01-02", datetime.date(2020, 1, 2)), (5, "5"), ("ab", "ab   ")])
def test_equivalent_duplicate_keys_are_resolved_by_a_lookup_after_the_write(strategy, pair):
    db = OrdinalDB(lambda n, p: 900)  # the database knows both rows are one row
    schema = {"destination_table": "t", "conflict_columns": ["k"], "conflict_strategy": strategy}
    rows = [{"id": 1, "k": pair[0], "v": 1}, {"id": 2, "k": pair[1], "v": 2}]
    res = Loader(db).load_batch(rows, schema)
    assert res["destination_ids"] == [900, 900]  # never the stale id 1
    assert len(fetch_calls(db)) == 1


@pytest.mark.parametrize("strategy", ["update", "replace"])
def test_unresolvable_duplicates_return_none_not_a_stale_id(strategy):
    db = OrdinalDB(lambda n, p: None)
    schema = {"destination_table": "t", "conflict_columns": ["k"], "conflict_strategy": strategy}
    rows = [{"id": 1, "k": "a", "v": 1}, {"id": 2, "k": "A ", "v": 2}]
    assert Loader(db).load_batch(rows, schema)["destination_ids"] == [None, None]


def test_integer_keys_need_no_lookup_and_identical_duplicates_share_the_last_id():
    db = RecordingDB(existing=[{"id": 1, "n": 5, "v": 0}])
    schema = {"destination_table": "t", "conflict_columns": ["n"], "conflict_strategy": "update"}
    rows = [{"id": 2, "n": 7, "v": 1}, {"id": 3, "n": 7, "v": 2}, {"id": 4, "n": 8, "v": 3}]
    res = Loader(db).load_batch(rows, schema)
    assert res["destination_ids"] == [3, 3, 4]
    assert fetch_calls(db) == []
