"""Regression tests for data-safety fixes: resume, checkpoints, replace, CLI, mapper."""

import datetime as dt
import decimal
import json
import os
import uuid

import pytest
import yaml
from conftest import FakeConnections
from test_runner import make_runner, setup_pipeline

from easy_etl_pg import cli
from easy_etl_pg.engine.extractor import Extractor
from easy_etl_pg.engine.loader import Loader
from easy_etl_pg.engine.mapper import Mapper
from easy_etl_pg.engine.migration_runner import MigrationRunner
from easy_etl_pg.engine.seeder import Seeder
from easy_etl_pg.state.id_mapper import IDMapper
from easy_etl_pg.state.migration_state import MigrationState


def state_of(tmp_path):
    return MigrationState(str(tmp_path / "state" / "migration_state.json"))


# ---- item 1: resume -----------------------------------------------------

def test_resume_runs_table_that_failed_before_a_later_completed_table(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    dst.execute("DROP TABLE app_users")  # users cannot load, orders still completes
    make_runner(tmp_path, src, dst, schemas).run_migration()
    assert state_of(tmp_path).get_completed_tables() == ["orders"]

    dst.execute("CREATE TABLE app_users (id INTEGER PRIMARY KEY, email TEXT, name TEXT)")
    stats = make_runner(tmp_path, src, dst, schemas).run_migration(resume=True)
    assert set(stats["tables"]) == {"users"}
    assert dst.count("app_users") == 2
    assert state_of(tmp_path).get_completed_tables() == ["orders", "users"]


def test_validation_rejections_do_not_block_completion(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    stats = make_runner(tmp_path, src, dst, schemas).run_migration()
    assert stats["tables"]["users"]["errors"] == 1  # one row rejected by validation
    assert "users" in state_of(tmp_path).get_completed_tables()


def test_plain_run_clears_old_completed_marks_of_selected_tables_only(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    make_runner(tmp_path, src, dst, schemas).run_migration()
    assert state_of(tmp_path).get_completed_tables() == ["users", "orders"]

    dst.execute("DROP TABLE app_users")
    make_runner(tmp_path, src, dst, schemas).run_migration(tables=["users"])
    # users was re-run without --resume and failed: its old mark must be gone, orders kept
    assert state_of(tmp_path).get_completed_tables() == ["orders"]
    # ID maps from the first run are kept
    ids = IDMapper(str(tmp_path / "state" / "id_mappings.json"))
    assert ids.get_destination_id("users", 1) == 1001

    dst.execute("CREATE TABLE app_users (id INTEGER PRIMARY KEY, email TEXT, name TEXT)")
    stats = make_runner(tmp_path, src, dst, schemas).run_migration(resume=True)
    assert set(stats["tables"]) == {"users"}
    assert dst.count("app_users") == 2


def test_dry_run_leaves_saved_state_untouched(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    make_runner(tmp_path, src, dst, schemas).run_migration()
    path = tmp_path / "state" / "migration_state.json"
    ids_path = tmp_path / "state" / "id_mappings.json"
    before = (path.read_bytes(), ids_path.read_bytes())
    make_runner(tmp_path, src, dst, schemas).run_migration(dry_run=True)
    assert (path.read_bytes(), ids_path.read_bytes()) == before


# ---- item 2: incremental checkpoints ------------------------------------

def make_events(tmp_path, make_db, rows, extra=None, dst_ddl=None):
    src, dst = make_db("src"), make_db("dst")
    src.execute("CREATE TABLE events (event_id INTEGER PRIMARY KEY, seq INTEGER, label TEXT)")
    for r in rows:
        src.execute("INSERT INTO events VALUES (:a, :b, :c)", {"a": r[0], "b": r[1], "c": r[2]})
    dst.execute(dst_ddl or "CREATE TABLE app_events (id INTEGER PRIMARY KEY, seq INTEGER, label TEXT)")
    schemas = tmp_path / "schemas"
    schemas.mkdir(exist_ok=True)
    schema = {
        "source_table": "events", "destination_table": "app_events", "primary_key": "event_id",
        "incremental": {"enabled": True, "column": "seq"},
        "mappings": [
            {"source_field": "event_id", "destination_field": "id"},
            {"source_field": "seq", "destination_field": "seq"},
            {"source_field": "label", "destination_field": "label"}],
    }
    schema.update(extra or {})
    (schemas / "events.yaml").write_text(yaml.safe_dump(schema))
    return src, dst, schemas


def checkpoint(tmp_path):
    return state_of(tmp_path).get_last_value("events", "seq")


# (event_id, seq, label): insertion order is not seq order, labels reverse the id order
UNORDERED = [(5, 30, "e5"), (1, 10, "e9"), (4, 20, "e6"), (2, 10, "e8"), (3, 20, "e7"),
             (6, 30, "e4"), (7, 40, "e1")]


def test_checkpoint_is_max_even_with_unordered_rows_and_user_order(tmp_path, make_db):
    src, dst, schemas = make_events(
        tmp_path, make_db, UNORDERED, extra={"extract_order_by": ["label"]})
    stats = make_runner(tmp_path, src, dst, schemas, chunk_size=2).run_migration()
    assert dst.count("app_events") == 7
    assert checkpoint(tmp_path) == 40

    src.execute("INSERT INTO events VALUES (8, 50, 'e0')")
    stats = make_runner(tmp_path, src, dst, schemas, chunk_size=2).run_migration()
    assert stats["tables"]["events"]["rows_read"] == 1
    assert checkpoint(tmp_path) == 50


def test_incremental_order_is_incremental_column_then_pk_with_ties_across_chunks(tmp_path, make_db):
    src, _, _ = make_events(tmp_path, make_db, UNORDERED)
    schema = {"source_table": "events", "primary_key": "event_id"}
    chunks = list(Extractor(src, chunk_size=2).extract_chunked(
        schema, order_by=["label"], incremental=True, incremental_column="seq"))
    got = [(r["seq"], r["event_id"]) for c in chunks for r in c]
    assert got == sorted(got) and len(got) == 7


def test_incremental_order_by_is_table_qualified():
    queries = []

    class Src:
        def fetch(self, query, params=None):
            if "information_schema" in query:
                return [{"column_name": "id", "data_type": "integer"},
                        {"column_name": "updated_at", "data_type": "timestamp without time zone"}]
            queries.append(" ".join(query.split()))
            if "AS etl_ub" in query:  # the upper bound query: there is something to read
                return [{"etl_ub": "2024-01-01T00:00:00"}]
            return []

    schema = {"source_table": "events", "primary_key": "id"}
    list(Extractor(Src(), chunk_size=5).extract_chunked(
        schema, order_by=["id"], incremental=True, incremental_column="updated_at"))
    # The page query orders by the stored columns (qualified), not by the text outputs.
    page = next(q for q in queries if "ORDER BY events.updated_at, events.id" in q)
    assert "LIMIT 5" in page and "OFFSET" not in page


def test_checkpoint_not_advanced_when_rows_fail_to_load(tmp_path, make_db):
    src, dst, schemas = make_events(
        tmp_path, make_db, [(1, 10, "a"), (2, 20, "b")],
        dst_ddl="CREATE TABLE app_events (id INTEGER PRIMARY KEY, seq INTEGER, "
                "label TEXT CHECK (label <> 'bad'))")
    make_runner(tmp_path, src, dst, schemas).run_migration()
    assert checkpoint(tmp_path) == 20

    src.execute("INSERT INTO events VALUES (3, 30, 'c')")
    src.execute("INSERT INTO events VALUES (4, 40, 'bad')")
    stats = make_runner(tmp_path, src, dst, schemas, chunk_size=1).run_migration()
    assert stats["total_rows_failed"] == 1
    assert checkpoint(tmp_path) == 20  # previous checkpoint kept
    assert "events" not in state_of(tmp_path).get_completed_tables()


def test_checkpoint_skips_null_incremental_values(tmp_path, make_db):
    rows = [(1, 10, "a"), (2, 30, "b"), (3, 20, "c"), (4, None, "d"), (5, None, "e")]
    src, dst, schemas = make_events(tmp_path, make_db, rows)
    make_runner(tmp_path, src, dst, schemas, chunk_size=2).run_migration()
    assert dst.count("app_events") == 5
    assert checkpoint(tmp_path) == 30


def test_checkpoint_of_another_column_is_not_used(tmp_path, make_db):
    src, dst, schemas = make_events(tmp_path, make_db, [(1, 10, "a"), (2, 20, "b")])
    state = state_of(tmp_path)
    state.update_progress("events", 0, last_value=999, incremental_column="other_col")
    assert state.get_last_value("events", "seq") is None
    assert state.get_last_value("events", "other_col") == 999

    stats = make_runner(tmp_path, src, dst, schemas).run_migration()
    assert stats["tables"]["events"]["rows_read"] == 2
    assert checkpoint(tmp_path) == 20
    assert state_of(tmp_path).get_last_value("events", "other_col") is None


def test_incremental_column_missing_from_extracted_rows_is_an_error(tmp_path, make_db):
    src, dst, schemas = make_events(
        tmp_path, make_db, [(1, 10, "a")], extra={"extract_columns": ["event_id", "label"]})
    with pytest.raises(ValueError, match="seq"):
        make_runner(tmp_path, src, dst, schemas).run_migration(stop_on_error=True)
    assert dst.count("app_events") == 0


@pytest.mark.parametrize("value, expected", [
    (7, 7),
    ("abc", "abc"),
    (dt.datetime(2024, 1, 2, 3, 4, 5, 123456), "2024-01-02T03:04:05.123456"),
    (dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc), "2024-01-02T03:04:05+00:00"),
    (dt.date(2024, 1, 2), "2024-01-02"),
    (decimal.Decimal("1.50"), "1.50"),
    (uuid.UUID("12345678-1234-5678-1234-567812345678"), "12345678-1234-5678-1234-567812345678"),
])
def test_checkpoint_survives_json_round_trip(tmp_path, value, expected):
    path = tmp_path / "ms.json"
    MigrationState(str(path)).update_progress("t", 1, last_value=value, incremental_column="c")
    json.loads(path.read_text())  # valid JSON, not truncated
    assert MigrationState(str(path)).get_last_value("t", "c") == expected


def test_state_write_is_atomic(tmp_path):
    path = tmp_path / "ms.json"
    s = MigrationState(str(path))
    s.mark_completed("t")
    good = path.read_text()
    s.state["bad"] = object()  # cannot be serialised
    with pytest.raises(TypeError):
        s.save()
    assert path.read_text() == good
    assert os.listdir(tmp_path) == ["ms.json"]


# ---- item 3: CLI usage --------------------------------------------------

def test_reset_sequences_with_dry_run_is_a_usage_error(tmp_path, monkeypatch, capsys):
    def boom(*a, **k):
        raise AssertionError("must not connect")

    monkeypatch.setattr(cli, "ConnectionManager", boom)
    tables = tmp_path / "tables.txt"
    tables.write_text("users\n")
    assert cli.main(["--reset-sequences", str(tables), "--dry-run"]) == 2
    assert "dry-run" in capsys.readouterr().err


# ---- item 4: replace strategy -------------------------------------------

@pytest.fixture
def kv(make_db):
    db = make_db("kv")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
    db.execute("INSERT INTO t VALUES (1, 'orig')")
    return db


def names(db):
    return {r["id"]: r["name"] for r in db.fetch("SELECT * FROM t")}


def test_seeder_replace_keeps_original_row_when_insert_fails(kv):
    res = Seeder(kv).seed_table("t", [{"id": 1, "name": None}], "replace", ["id"])
    assert res == {"inserted": 0, "failed": 1}
    assert names(kv) == {1: "orig"}


def test_seeder_replace_is_atomic_per_row_in_a_mixed_batch(kv):
    rows = [{"id": 2, "name": "new2"}, {"id": 1, "name": None}, {"id": 1, "name": "ok"}]
    res = Seeder(kv).seed_table("t", rows, "replace", ["id"])
    assert res == {"inserted": 2, "failed": 1}
    assert names(kv) == {1: "ok", 2: "new2"}


def test_loader_replace_keeps_original_row_when_insert_fails(kv):
    schema = {"destination_table": "t", "conflict_strategy": "replace", "conflict_columns": ["id"]}
    res = Loader(kv).load_batch([{"id": 1, "name": None}], schema)
    assert res["inserted"] == 0 and res["failed"] == 1
    assert names(kv) == {1: "orig"}


@pytest.mark.parametrize("bad_row", [{"a": 1, "v": "x"}, {"a": 1, "b": None, "v": "x"}])
def test_replace_with_incomplete_composite_key_deletes_nothing(make_db, bad_row):
    db = make_db("ck")
    db.execute("CREATE TABLE c (a INTEGER, b INTEGER, v TEXT, PRIMARY KEY (a, b))")
    db.execute("INSERT INTO c VALUES (1, 1, 'p'), (1, 2, 'q')")

    res = Seeder(db).seed_table("c", [bad_row], "replace", ["a", "b"])
    assert res == {"inserted": 0, "failed": 1}
    schema = {"destination_table": "c", "conflict_strategy": "replace", "conflict_columns": ["a", "b"]}
    assert Loader(db).load_batch([bad_row], schema)["failed"] == 1
    assert db.count("c") == 2


def test_replace_rows_requires_a_key_column(kv):
    with pytest.raises(ValueError, match="key"):
        kv.replace_rows("t", [{"id": 1, "name": "x"}], [])
    assert names(kv) == {1: "orig"}


def test_replace_failure_reaches_seed_result_and_logs_no_values(tmp_path, make_db, caplog):
    dst = make_db("dst")
    dst.execute("CREATE TABLE roles (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
    dst.execute("INSERT INTO roles VALUES (1, 'orig')")
    seeds = tmp_path / "seeds"
    seeds.mkdir()
    (seeds / "roles.yaml").write_text(yaml.safe_dump({
        "destination_table": "roles", "data": [{"id": 1, "label": None, "note": "ROWSECRET"}]}))
    runner = MigrationRunner(
        FakeConnections(None, dst), schema_dir=str(tmp_path), log_dir=str(tmp_path / "logs"),
        state_dir=str(tmp_path / "state"), seed_dir=str(seeds))
    with caplog.at_level("DEBUG"):
        res = runner.run_seed(conflict_strategy="replace", conflict_columns=["id"])
    assert res["failed"] >= 1 and res["inserted"] == 0
    assert dst.fetch("SELECT label FROM roles")[0]["label"] == "orig"
    assert "ROWSECRET" not in caplog.text


# ---- item 5: transformers -----------------------------------------------

def test_missing_requested_transformer_module_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="no_such_module_xyz"):
        Mapper(["easy_etl_pg.transformers.common", "no_such_module_xyz"])
    with pytest.raises(ValueError, match="gone.py"):
        Mapper([str(tmp_path / "gone.py")])


def test_cli_missing_transformer_module_exits_1_and_loads_nothing(tmp_path, monkeypatch, make_db, capsys):
    src, dst = make_db("src"), make_db("dst")
    src.execute("CREATE TABLE users (user_id INTEGER PRIMARY KEY, name TEXT)")
    src.execute("INSERT INTO users VALUES (1, 'a')")
    dst.execute("CREATE TABLE app_users (id INTEGER PRIMARY KEY, name TEXT)")
    schemas = tmp_path / "schemas"
    schemas.mkdir()
    (schemas / "users.yaml").write_text(yaml.safe_dump({
        "source_table": "users", "destination_table": "app_users", "primary_key": "user_id",
        "mappings": [{"source_field": "user_id", "destination_field": "id"},
                     {"source_field": "name", "destination_field": "name"}],
    }))

    class CM(FakeConnections):
        def __init__(self, config_dir="config"):
            super().__init__(src, dst)

    monkeypatch.setattr(cli, "ConnectionManager", CM)
    args = ["--schema-dir", str(schemas), "--log-dir", str(tmp_path / "logs"),
            "--state-dir", str(tmp_path / "state")]
    code = cli.main(args + ["--transformer-modules", "no_such_module_xyz"])
    assert code == 1
    assert "no_such_module_xyz" in capsys.readouterr().err
    assert dst.count("app_users") == 0
    assert cli.main(args) == 0  # control: without the bad module the same run loads the row


@pytest.mark.parametrize("value", ["SECRETVALUE", None])
def test_unknown_transform_names_transform_and_field_but_not_value(value):
    mapping = {"source_field": "a", "destination_field": "dest_col", "transform": "nope"}
    with pytest.raises(ValueError) as err:
        Mapper().map_row({"a": value}, {"mappings": [mapping]})
    assert "nope" in str(err.value) and "dest_col" in str(err.value)
    assert "SECRETVALUE" not in str(err.value)


def test_unknown_formatter_is_an_error_not_a_silent_pass_through():
    mapping = {"source_field": "a", "destination_field": "dest_col", "format": "bogus"}
    with pytest.raises(ValueError) as err:
        Mapper().map_row({"a": 5}, {"mappings": [mapping]})
    assert "bogus" in str(err.value) and "dest_col" in str(err.value)

