"""Offline tests: identifier handling, JSON strings and numbers, connect_timeout, lookback.

The PostgreSQL versions of the same behaviour are in test_postgres_integration.py.
"""

import json
import socket
import time

import pytest
import yaml
from psycopg.pq import Format

from easy_etl_pg import Loader, Mapper
from easy_etl_pg.database.base import BaseDatabase
from easy_etl_pg.database.connection_manager import ConfigError, ConnectionManager
from easy_etl_pg.database.identifiers import (
    AmbiguousNameError,
    escape_colons,
    fold_ident,
    match_column,
    parse_name,
    quote_ident,
)
from easy_etl_pg.database.jsonvalues import (
    JsonNumber,
    JsonString,
    dumps_json,
    plain_str,
    register_json_loaders,
)
from easy_etl_pg.database.postgres import PostgresDatabase, parse_connect_timeout
from easy_etl_pg.engine.schema_loader import SchemaLoader

# ---- identifiers ---------------------------------------------------------------

@pytest.mark.parametrize("text, parts", [
    ("users", [("users", False)]),
    ('"Order"', [("Order", True)]),
    ("public.users", [("public", False), ("users", False)]),
    ('"My Schema"."T:1"', [("My Schema", True), ("T:1", True)]),
    ('"a""b"', [('a"b', True)]),
    ("my table", [("my table", False)]),
    ('my"table', [('my"table', False)]),
    ("p%s:x", [("p%s:x", False)]),
    (" s . t ", [("s", False), ("t", False)]),
])
def test_parse_name(text, parts):
    assert parse_name(text) == parts


@pytest.mark.parametrize("text", ["", '"abc', '""', "a..b", '"a"b', "a."])
def test_parse_name_rejects_malformed_names(text):
    assert parse_name(text) is None


def test_quote_and_colon_escape_and_ascii_only_folding():
    assert quote_ident('a"b') == '"a""b"'
    assert escape_colons('"a:b"') == '"a\\:b"'
    assert fold_ident("UserID") == "userid"
    assert fold_ident("Élan") == "Élan"  # PostgreSQL folds ASCII letters only


def test_match_column_candidates_and_ambiguity():
    assert match_column("UserID", {"userid": "int"}) == "userid"
    assert match_column("userid", {"UserID": "int"}) is None
    assert match_column("UserID", {"UserID": "int"}) == "UserID"
    assert match_column('"UserID"', {"userid": "int", "UserID": "int"}) == "UserID"
    assert match_column("userid", {"userid": "int", "UserID": "int"}) == "userid"
    with pytest.raises(AmbiguousNameError) as err:
        match_column("UserID", {"userid": "int", "UserID": "int"})
    assert '"userid"' in str(err.value) and '"UserID"' in str(err.value)


def test_base_database_defaults_return_the_name_as_given(make_db):
    class Plain(BaseDatabase):
        connect = fetch = execute = bulk_insert = lambda *a, **k: None

    plain = Plain()
    assert plain.table_sql("Users") == "Users" and plain.column_sql("Users", "Id") == "Id"
    assert plain.column_names("Users") is None
    db = make_db("a")  # sqlite: not PostgreSQL
    assert db.table_sql("Users") == "Users" and db.column_names("users") is None


# ---- JsonString ------------------------------------------------------------------

def test_json_string_is_a_normal_str():
    value = JsonString("abc")
    assert value == "abc" and isinstance(value, str) and hash(value) == hash("abc")
    assert json.dumps({"k": value}) == '{"k": "abc"}'
    assert type(plain_str(value)) is str and type(value.upper()) is str


def test_loaders_are_registered_on_one_connection_only():
    class Adapters:
        def __init__(self):
            self.loaders = {}

        def register_loader(self, name, loader):
            self.loaders[(name, loader.format)] = loader

    class Conn:
        adapters = Adapters()

    register_json_loaders(Conn())
    # json and jsonb, in the text and the binary protocol
    assert {name for name, _ in Conn.adapters.loaders} == {"json", "jsonb"}
    assert len(Conn.adapters.loaders) == 4
    for (name, fmt), loader in Conn.adapters.loaders.items():
        marker = loader(0)
        prefix = b"" if (name == "jsonb" and fmt == Format.BINARY) else b""
        assert type(marker.load(prefix + b'"x"')) is JsonString
        assert marker.load(prefix + b'{"a": "b"}') == {"a": "b"}
        assert type(marker.load(prefix + b'{"a": "b"}')["a"]) is str  # nested strings stay plain
        assert marker.load(prefix + b"5") == 5 and marker.load(prefix + b"null") is None


def test_json_numbers_keep_all_their_digits():
    loader = register_and_get_loader()
    value = loader.load(b"[1.00000000000000000001, 0.1, 12345678901234567890]")
    assert type(value[1]) is float and value[2] == 12345678901234567890
    assert isinstance(value[0], JsonNumber)
    assert dumps_json(value) == "[1.00000000000000000001, 0.1, 12345678901234567890]"
    assert dumps_json({"n": JsonNumber("1E+3")}) == '{"n": 1E+3}'


def register_and_get_loader():
    class Adapters:
        def __init__(self):
            self.loaders = {}

        def register_loader(self, name, loader):
            self.loaders[(name, loader.format)] = loader

    class Conn:
        adapters = Adapters()

    register_json_loaders(Conn())
    return Conn.adapters.loaders[("jsonb", Format.TEXT)](0)


def test_mapper_keeps_the_json_string_marker_only_for_text_results():
    mapper = Mapper()
    mapper.register_transformer("up", lambda v: v.upper())
    mapper.register_transformer("size", lambda v: len(v))
    schema = {"mappings": [
        {"source_field": "j", "destination_field": "plain"},
        {"source_field": "j", "destination_field": "up", "transform": "up"},
        {"source_field": "j", "destination_field": "size", "transform": "size"},
        {"source_field": "j", "destination_field": "enum", "enum": {"abc": "XYZ"}},
        {"source_field": "j", "destination_field": "cond",
         "condition": {"field": "j", "op": "eq", "value": "abc", "then": "yes"}},
        {"source_field": "s", "destination_field": "from_text", "transform": "up"},
        {"destination_field": "const", "constant": "k"},
    ]}
    out = mapper.map_row({"j": JsonString("abc"), "s": "abc"}, schema)
    assert all(type(out[k]) is JsonString for k in ("plain", "up", "enum", "cond"))
    assert out["up"] == "ABC" and out["enum"] == "XYZ" and out["cond"] == "yes"
    assert type(out["size"]) is int
    assert type(out["from_text"]) is str and type(out["const"]) is str


def test_json_values_for_a_postgres_like_destination(make_db, monkeypatch):
    from psycopg.types.json import Jsonb
    db = make_db("a")
    monkeypatch.setattr(db, "_is_postgres", lambda: True)
    types = {"id": "integer", "j": "jsonb", "t": "text", "ja": "jsonb[]"}
    monkeypatch.setattr(db, "_column_types", lambda table: types)
    rows = [{"id": 1, "j": JsonString("abc"), "t": JsonString("abc"), "ja": [JsonString("x"), 2]},
            {"id": 2, "j": True, "t": "x", "ja": None},
            {"id": 3, "j": "5", "t": None, "ja": None}]
    out = db._prepare_json("t", rows)
    assert out[0]["j"].dumps(out[0]["j"].obj) == '"abc"'          # a JSON string again
    assert type(out[0]["t"]) is str and out[0]["t"] == "abc"       # plain text
    assert [e.dumps(e.obj) for e in out[0]["ja"]] == ['"x"', "2"]
    assert isinstance(out[1]["j"], Jsonb) and out[1]["j"].dumps(out[1]["j"].obj) == "true"
    assert out[2]["j"] == "5"                                      # plain text is serialised JSON
    assert type(rows[0]["t"]) is JsonString                        # the caller's rows are unchanged


def test_json_string_in_a_text_column_on_sqlite_is_plain_text(make_db):
    db = make_db("a")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    db.bulk_insert("t", [{"id": 1, "v": JsonString("hello")}])
    assert db.fetch("SELECT v FROM t")[0]["v"] == "hello"


# ---- connect_timeout ---------------------------------------------------------------

@pytest.mark.parametrize("value, expected", [(None, 10), (1, 1), (30, 30), ("5", 5), (" 7 ", 7)])
def test_connect_timeout_accepts_whole_seconds(value, expected):
    assert parse_connect_timeout(value) == expected


@pytest.mark.parametrize("value", [0, -1, 1.5, 2.0, True, "", "abc", "1.5", "-3", [], {}])
def test_connect_timeout_rejects_everything_else(value):
    with pytest.raises(ValueError, match="connect_timeout"):
        parse_connect_timeout(value)


def test_connect_timeout_in_yaml_and_env(tmp_path, monkeypatch):
    base = {"host": "h", "name": "n", "username": "u", "password": "p"}
    path = tmp_path / "s.yaml"
    monkeypatch.setenv("TIMEOUT_VAR", "4")
    path.write_text(yaml.safe_dump({"database": {**base, "connect_timeout": "${TIMEOUT_VAR}"}}))
    assert ConnectionManager().load_yaml(path)["database"]["connect_timeout"] == 4
    for bad in (0, 1.5, "x", True):
        path.write_text(yaml.safe_dump({"database": {**base, "connect_timeout": bad}}))
        with pytest.raises(ConfigError, match="connect_timeout"):
            ConnectionManager().load_yaml(path)
    path.write_text(yaml.safe_dump({"database": base}))
    assert "connect_timeout" not in ConnectionManager().load_yaml(path)["database"]


def test_connect_timeout_is_passed_to_the_driver(monkeypatch):
    seen = {}

    def fake_create_engine(url, **kwargs):
        seen.update(kwargs)
        raise RuntimeError("stop")

    monkeypatch.setattr("easy_etl_pg.database.postgres.create_engine", fake_create_engine)
    config = {"host": "h", "name": "n", "username": "u", "password": "p"}
    for given, expected in ((None, 10), (3, 3)):
        with pytest.raises(RuntimeError):
            PostgresDatabase({**config, **({} if given is None else {"connect_timeout": given})}).connect()
        assert seen["connect_args"] == {"connect_timeout": expected}


def test_connect_timeout_is_enforced_against_a_server_that_never_answers():
    # A local socket that accepts connections but never speaks PostgreSQL.
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(5)
    try:
        db = PostgresDatabase({"host": "127.0.0.1", "port": server.getsockname()[1], "name": "n",
                               "username": "u", "password": "p", "connect_timeout": 1})
        db.connect()
        start = time.monotonic()
        with pytest.raises(Exception) as err:
            db.fetch("SELECT 1")
        assert time.monotonic() - start < 8
        assert "timeout" in str(err.value).lower() or "timed out" in str(err.value).lower()
        db.close()
    finally:
        server.close()


# ---- lookback ---------------------------------------------------------------------------

def _schema_with(incremental):
    return {"source_table": "t", "destination_table": "d", "mappings": [], "incremental": incremental}


@pytest.mark.parametrize("lookback", [5, 0.5, "1 hour", 0, -1, True, "", [1], {"a": 1}])
def test_lookback_is_rejected_because_it_is_not_supported(tmp_path, lookback):
    path = tmp_path / "t.yaml"
    path.write_text(yaml.safe_dump(_schema_with({"enabled": True, "column": "c", "lookback": lookback})))
    with pytest.raises(ValueError, match="lookback is not supported"):
        SchemaLoader(tmp_path).load_file(path)


def test_incremental_without_lookback_loads(tmp_path):
    path = tmp_path / "t.yaml"
    path.write_text(yaml.safe_dump(_schema_with({"enabled": True, "column": "c"})))
    assert SchemaLoader(tmp_path).load_file(path)["incremental"]["column"] == "c"


# ---- generated keys (sqlite supports INSERT ... RETURNING) --------------------------

def _gen_db(make_db):
    db = make_db("gen")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, marker TEXT UNIQUE, v TEXT)")
    return db


def _schema(strategy):
    return {"destination_table": "t", "conflict_strategy": strategy}


def _marker_of(db, key):
    return db.fetch("SELECT marker FROM t WHERE id = :i", {"i": key})[0]["marker"]


@pytest.mark.parametrize("strategy", ["ignore", "update", "insert"])
def test_every_generated_id_belongs_to_its_row(make_db, strategy):
    db = _gen_db(make_db)
    db.execute("INSERT INTO t (id, marker) VALUES (100, 'old')")
    rows = [{"marker": f"m{i}", "v": "a"} for i in range(6)]
    res = Loader(db).load_batch(rows, _schema(strategy))
    assert (res["inserted"], res["failed"], res["skipped"]) == (6, 0, 0)
    assert [_marker_of(db, i) for i in res["destination_ids"]] == [r["marker"] for r in rows]


def test_known_ids_ignore_skips_rows_that_exist_and_inserts_the_rest(make_db):
    db = _gen_db(make_db)
    first = Loader(db).load_batch([{"marker": "a"}, {"marker": "b"}], _schema("ignore"))["destination_ids"]
    db.execute("DELETE FROM t WHERE marker = 'b'")
    res = Loader(db).load_batch(
        [{"marker": "a", "v": "x"}, {"marker": "b", "v": "x"}, {"marker": "c", "v": "x"}],
        _schema("ignore"), known_ids=[first[0], first[1], None])
    assert (res["inserted"], res["skipped"], res["failed"]) == (2, 1, 0)
    ids = res["destination_ids"]
    assert ids[0] == first[0] and ids[1] != first[1]
    assert [_marker_of(db, i) for i in ids] == ["a", "b", "c"]
    assert db.fetch("SELECT v FROM t WHERE marker = 'a'")[0]["v"] is None  # not touched


def test_known_ids_update_changes_the_row_in_place_and_survives_a_deleted_row(make_db):
    db = _gen_db(make_db)
    first = Loader(db).load_batch([{"marker": "a", "v": "1"}, {"marker": "b", "v": "1"}],
                                  _schema("update"))["destination_ids"]
    db.execute("DELETE FROM t WHERE marker = 'b'")
    # ids saved in a state file come back as text
    res = Loader(db).load_batch([{"marker": "a", "v": "2"}, {"marker": "b", "v": "2"}],
                                _schema("update"), known_ids=[str(first[0]), str(first[1])])
    assert (res["inserted"], res["skipped"], res["failed"]) == (2, 0, 0)
    assert res["destination_ids"][0] == first[0] and res["destination_ids"][1] != first[1]
    assert {r["marker"]: r["v"] for r in db.fetch("SELECT marker, v FROM t")} == {"a": "2", "b": "2"}


@pytest.mark.parametrize("strategy", ["ignore", "update"])
def test_rows_that_share_a_known_id_never_create_a_second_row(make_db, strategy):
    db = _gen_db(make_db)
    res = Loader(db).load_batch([{"marker": "a", "v": "1"}, {"marker": "b", "v": "2"}],
                                _schema(strategy), known_ids=[77, 77])
    assert db.fetch("SELECT count(*) AS n FROM t")[0]["n"] == 1
    assert res["destination_ids"][0] == res["destination_ids"][1] is not None
    assert (res["inserted"], res["skipped"]) == ((2, 0) if strategy == "update" else (1, 1))


def test_insert_ignores_known_ids_and_rows_with_a_key_ignore_them_too(make_db):
    db = _gen_db(make_db)
    first = Loader(db).load_batch([{"marker": "a"}], _schema("insert"))["destination_ids"]
    res = Loader(db).load_batch([{"marker": "b"}], _schema("insert"), known_ids=first)
    assert res["inserted"] == 1 and res["destination_ids"] != first
    res = Loader(db).load_batch([{"id": 500, "marker": "k"}, {"marker": "g"}], _schema("ignore"),
                                known_ids=[first[0], None])
    assert res["destination_ids"][0] == 500 and _marker_of(db, res["destination_ids"][1]) == "g"


def test_a_failed_middle_row_rolls_back_the_batch_and_only_that_row_fails(make_db):
    db = _gen_db(make_db)
    rows = [{"marker": "a"}, {"marker": "a"}, {"marker": "c"}]
    res = Loader(db).load_batch(rows, _schema("ignore"))
    assert (res["inserted"], res["failed"]) == (2, 1)
    ids = res["destination_ids"]
    assert ids[1] is None and [_marker_of(db, ids[0]), _marker_of(db, ids[2])] == ["a", "c"]
    assert db.fetch("SELECT count(*) AS n FROM t")[0]["n"] == 2


def test_known_ids_must_match_the_rows(make_db):
    with pytest.raises(ValueError, match="known_ids"):
        Loader(_gen_db(make_db)).load_batch([{"marker": "a"}], _schema("ignore"), known_ids=[1, 2])


def test_load_stream_passes_known_ids_along(make_db):
    db = _gen_db(make_db)
    first = Loader(db).load_batch([{"marker": "a"}, {"marker": "b"}, {"marker": "c"}],
                                  _schema("ignore"))["destination_ids"]
    res = Loader(db, batch_size=2).load_stream(
        iter([{"marker": "a"}, {"marker": "b"}, {"marker": "c"}]), _schema("ignore"), known_ids=first)
    assert res["skipped"] == 3 and res["destination_ids"] == first


def test_an_ambiguous_column_name_is_an_error_before_anything_is_written(make_db):
    class Ambiguous(type(make_db("x"))):
        def column_names(self, table):
            return {"id": "integer", "userid": "integer", "UserID": "integer"}

    db = Ambiguous(make_db("x").engine.url.database)
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, userid INTEGER)")
    with pytest.raises(AmbiguousNameError):
        Loader(db).load_batch([{"id": 1, "UserID": 1}], _schema("ignore"))
    with pytest.raises(AmbiguousNameError):
        Loader(db).load_batch([{"id": 1, "userid": 1, "UserID": 2}], _schema("ignore"))
    assert db.fetch("SELECT count(*) AS n FROM t")[0]["n"] == 0


# ---- generated keys: a rerun must never duplicate rows -------------------


def _db_error(sqlstate):
    from sqlalchemy import exc as sa_exc

    class DriverError(Exception):
        pass

    orig = DriverError("driver error")
    orig.sqlstate = sqlstate
    return sa_exc.DBAPIError("SELECT 1", {}, orig)


@pytest.mark.parametrize("sqlstate", ["42501", "55P03", "40P01", "57014", None])
@pytest.mark.parametrize("strategy", ["ignore", "update"])
def test_failed_existence_check_never_inserts_a_second_row(make_db, monkeypatch, sqlstate, strategy):
    db = make_db("dst")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
    schema = {"destination_table": "t", "conflict_strategy": strategy}
    first = Loader(db).load_batch([{"v": "a"}, {"v": "b"}], schema)

    def fail(*args, **kwargs):
        raise _db_error(sqlstate)

    monkeypatch.setattr(db, "_existing_chunk", fail)
    again = Loader(db).load_batch([{"v": "a"}, {"v": "b"}], schema, known_ids=first["destination_ids"])
    assert (again["inserted"], again["failed"]) == (0, 2)
    assert again["destination_ids"] == [None, None]
    assert db.count("t") == 2


@pytest.mark.parametrize("sqlstate", ["22P02", "22003", "42846"])
def test_known_id_that_does_not_fit_the_key_type_means_the_row_is_missing(make_db, monkeypatch, sqlstate):
    db = make_db("dst")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")

    def fail(*args, **kwargs):
        raise _db_error(sqlstate)

    monkeypatch.setattr(db, "_existing_chunk", fail)
    assert db.existing_ids("t", "id", ["not-a-number"]) == [None]


@pytest.mark.parametrize("strategy, kept", [("update", "new"), ("ignore", "old")])
def test_row_by_row_fallback_never_creates_a_second_row_for_one_known_id(make_db, strategy, kept):
    db = make_db("dst")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
    result = Loader(db).load_batch(
        [{"v": "old"}, {"v": None}, {"v": "new"}],
        {"destination_table": "t", "conflict_strategy": strategy},
        known_ids=[77, None, 77],
    )
    stored = [(r["id"], r["v"]) for r in db.fetch("SELECT id, v FROM t")]
    assert len(stored) == 1 and stored[0][1] == kept
    assert result["destination_ids"] == [stored[0][0], None, stored[0][0]]
    assert result["failed"] == 1
