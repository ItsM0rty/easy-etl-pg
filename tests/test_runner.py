"""State persistence and end-to-end runs against sqlite stand-ins."""

import json

import pytest
import yaml
from conftest import FakeConnections, RecordingDB

from easy_etl_pg import MigrationRunner
from easy_etl_pg.engine.seeder import Seeder
from easy_etl_pg.state.id_mapper import IDMapper
from easy_etl_pg.state.migration_state import MigrationState


def test_id_mapper_round_trip(tmp_path):
    path = tmp_path / "sub" / "ids.json"
    m = IDMapper(str(path))
    assert not path.exists()  # constructing writes nothing
    m.store_mapping("users", 1, 100)
    m.store_mapping("users", "2", 200)
    m.save()
    again = IDMapper(str(path))
    assert again.get_destination_id("users", 1) == 100
    assert again.get_destination_id("users", 2) == 200
    assert again.get_destination_id("users", 3) is None
    assert again.get_all_mappings("users") == {"1": 100, "2": 200}
    again.clear_table("users")
    assert IDMapper(str(path)).get_all_mappings("users") == {}


def test_id_mapper_refuses_corrupt_file(tmp_path):
    # a corrupt file used to be reset silently (and overwritten by the next save)
    p = tmp_path / "ids.json"
    p.write_text("{not json")
    with pytest.raises(ValueError, match="ids.json"):
        IDMapper(str(p))
    assert p.read_text() == "{not json"


def test_migration_state_round_trip(tmp_path):
    path = tmp_path / "state" / "ms.json"
    s = MigrationState(str(path))
    assert not path.exists()
    s.update_progress("users", 10, last_value=42, incremental_column="id")
    s.mark_completed("users")
    s.mark_completed("users")
    again = MigrationState(str(path))
    assert again.get_completed_tables() == ["users"]
    assert again.is_completed("users") and again.get_last_completed() == "users"
    assert again.get_last_value("users", "id") == 42
    assert json.loads(path.read_text())["current_table"] is None
    again.reset()
    assert MigrationState(str(path)).get_completed_tables() == []


# ---- runner -------------------------------------------------------------

def setup_pipeline(tmp_path, make_db, extra_users=()):
    src, dst = make_db("src"), make_db("dst")
    src.execute("CREATE TABLE users (user_id INTEGER PRIMARY KEY, email TEXT, name TEXT)")
    src.execute("CREATE TABLE orders (order_id INTEGER PRIMARY KEY, user_id INTEGER, total REAL)")
    users = [(1, "A@X.IO", "Ann"), (2, "B@X.IO", "Bob"), (3, "bad", "Cy"), *extra_users]
    for u in users:
        src.execute("INSERT INTO users VALUES (:a, :b, :c)", {"a": u[0], "b": u[1], "c": u[2]})
    for o in [(10, 1, 5.5), (11, 2, 7.0), (12, 99, 1.0)]:
        src.execute("INSERT INTO orders VALUES (:a, :b, :c)", {"a": o[0], "b": o[1], "c": o[2]})
    dst.execute("CREATE TABLE app_users (id INTEGER PRIMARY KEY, email TEXT, name TEXT)")
    dst.execute("CREATE TABLE app_orders (id INTEGER PRIMARY KEY, owner_id INTEGER, total REAL)")

    schemas = tmp_path / "schemas"
    schemas.mkdir()
    (schemas / "orders.yaml").write_text(yaml.safe_dump({
        "source_table": "orders", "destination_table": "app_orders",
        "primary_key": "order_id", "depends_on": ["users"],
        "mappings": [
            {"source_field": "order_id", "destination_field": "id"},
            {"source_field": "user_id", "destination_field": "owner_id"},
            {"source_field": "total", "destination_field": "total"}],
        # an unknown parent loads with NULL (the default, "reject", would drop the row)
        "relations": [{"source_field": "owner_id", "source_table": "users",
                       "destination_table": "app_users", "on_missing": "null"}],
    }))
    (schemas / "users.yaml").write_text(yaml.safe_dump({
        "source_table": "users", "destination_table": "app_users", "primary_key": "user_id",
        "mappings": [
            {"source_field": "user_id", "destination_field": "id", "transform": "plus1000"},
            {"source_field": "email", "destination_field": "email", "transform": "lowercase"},
            {"source_field": "name", "destination_field": "name"}],
        "validation": {"email": {"format": "email"}},
    }))
    return src, dst, schemas


def make_runner(tmp_path, src, dst, schemas, **kwargs):
    runner = MigrationRunner(
        FakeConnections(src, dst),
        schema_dir=str(schemas), log_dir=str(tmp_path / "logs"),
        state_dir=str(tmp_path / "state"), **kwargs)
    runner.register_transformer("plus1000", lambda v: v + 1000)
    return runner


def test_runner_end_to_end(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    runner = make_runner(tmp_path, src, dst, schemas, batch_size=2, chunk_size=2)
    stats = runner.run_migration()

    users = {r["id"]: (r["email"], r["name"]) for r in dst.fetch("SELECT * FROM app_users")}
    assert users == {1001: ("a@x.io", "Ann"), 1002: ("b@x.io", "Bob")}  # 'bad' email rejected
    orders = {r["id"]: r["owner_id"] for r in dst.fetch("SELECT * FROM app_orders")}
    # users were migrated first and the foreign keys follow the id mapping;
    # the order of an unknown user keeps no parent (None)
    assert orders == {10: 1001, 11: 1002, 12: None}

    assert stats["total_rows_read"] == 6
    assert stats["total_rows_inserted"] == 5
    assert stats["tables"]["users"]["rows_inserted"] == 2
    assert stats["tables"]["users"]["errors"] == 1
    assert stats["failed_tables"] == []

    state = MigrationState(str(tmp_path / "state" / "migration_state.json"))
    assert state.get_completed_tables() == ["users", "orders"]
    ids = IDMapper(str(tmp_path / "state" / "id_mappings.json"))
    assert ids.get_destination_id("users", 1) == 1001
    assert (tmp_path / "logs").is_dir()
    assert any(p.name.startswith("validation_errors_") for p in (tmp_path / "logs").iterdir())


def test_runner_dry_run_writes_nothing(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    runner = make_runner(tmp_path, src, dst, schemas)
    stats = runner.run_migration(dry_run=True)
    assert dst.count("app_users") == 0 and dst.count("app_orders") == 0
    assert stats["total_rows_read"] == 6
    assert stats["total_rows_transformed"] == 6
    assert stats["total_rows_inserted"] == 0
    # no resume state or id mappings are recorded for a dry run
    assert not (tmp_path / "state").exists()


def test_runner_tables_filter_and_resume(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    make_runner(tmp_path, src, dst, schemas).run_migration(tables=["users"])
    assert dst.count("app_users") == 2 and dst.count("app_orders") == 0

    # a fresh runner resumes: users is completed, so only orders is processed
    runner = make_runner(tmp_path, src, dst, schemas)
    stats = runner.run_migration(resume=True)
    assert set(stats["tables"]) == {"orders"}
    assert dst.count("app_orders") == 3
    # id mappings from the first run were loaded, so FKs resolve
    assert {r["id"]: r["owner_id"] for r in dst.fetch("SELECT * FROM app_orders")}[10] == 1001


def test_runner_reports_failed_table_and_continues(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    dst.execute("DROP TABLE app_users")
    stats = make_runner(tmp_path, src, dst, schemas).run_migration()
    assert "orders" in stats["tables"]
    assert stats["tables"]["users"]["rows_inserted"] == 0
    assert stats["total_errors"] >= 2


def test_runner_where_clause_is_applied_in_keyset_extraction(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    path = schemas / "users.yaml"
    schema = yaml.safe_load(path.read_text())
    schema["where_clause"] = "user_id > 1 OR name = 'zzz'"
    path.write_text(yaml.safe_dump(schema))
    make_runner(tmp_path, src, dst, schemas, chunk_size=1).run_migration(tables=["users"])
    assert {r["id"] for r in dst.fetch("SELECT id FROM app_users")} == {1002}  # id 3 invalid


def test_runner_default_transformer_modules_are_packaged(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    runner = make_runner(tmp_path, src, dst, schemas)
    assert runner.mapper.transformer_registry["lowercase"].__module__.startswith("easy_etl_pg.")


def test_runner_seed(tmp_path, make_db):
    dst = make_db("dst")
    dst.execute("CREATE TABLE roles (id INTEGER PRIMARY KEY, label TEXT)")
    seeds = tmp_path / "seeds"
    seeds.mkdir()
    (seeds / "roles.yaml").write_text(yaml.safe_dump({
        "destination_table": "roles",
        "data": [{"id": 1, "label": "editor"}, {"id": 2, "label": "user"}]}))
    runner = MigrationRunner(
        FakeConnections(None, dst), schema_dir=str(tmp_path), log_dir=str(tmp_path / "logs"),
        state_dir=str(tmp_path / "state"), seed_dir=str(seeds))
    assert runner.run_seed(dry_run=True) == {"inserted": 0, "failed": 0}
    assert dst.count("roles") == 0
    assert runner.run_seed() == {"inserted": 2, "failed": 0}
    # re-seeding with the default "ignore" strategy is idempotent
    assert runner.run_seed(seed_files=["roles.yaml"])["failed"] == 0
    assert dst.count("roles") == 2


def test_seeder_strategies_via_fake():
    rows = [{"id": 1, "label": "a"}]
    db = RecordingDB()
    Seeder(db).seed_table("t", rows)
    assert db.calls[0][3] == {"conflict_columns": ["id"], "ignore": True}
    db = RecordingDB()
    Seeder(db).seed_table("t", rows, "update", ["id"])
    assert db.calls[0][3] == {"conflict_columns": ["id"], "update_columns": ["label"]}
    db = RecordingDB()
    Seeder(db).seed_table("t", rows, "replace", ["id"])
    assert db.calls[0][0] == "replace_rows" and db.calls[0][3] == ["id"]


def test_runner_strict_mode_fails_table_on_validation_errors(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    stats = make_runner(tmp_path, src, dst, schemas).run_migration(
        tables=["users"], strict_mode=True)
    assert stats["failed_tables"] == ["users"]
    assert dst.count("app_users") == 0


def test_runner_stop_on_error_raises(tmp_path, make_db):
    import pytest
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    with pytest.raises(ValueError, match="Stopping due to errors"):
        make_runner(tmp_path, src, dst, schemas).run_migration(stop_on_error=True)


def test_runner_reports_load_failures(tmp_path, make_db):
    src, dst, schemas = setup_pipeline(tmp_path, make_db)
    dst.execute("DROP TABLE app_users")
    stats = make_runner(tmp_path, src, dst, schemas).run_migration(tables=["users"])
    assert stats["total_rows_failed"] == 2
    assert stats["total_rows_inserted"] == 0
