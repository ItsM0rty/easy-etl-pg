"""Schema loader, mapper, validator, relation ordering and loader SQL modes."""

import pytest
import yaml
from conftest import RecordingDB, SqliteDB
from sqlalchemy import exc as sa_exc

from easy_etl_pg.engine.loader import Loader
from easy_etl_pg.engine.mapper import Mapper
from easy_etl_pg.engine.relation import RelationResolver
from easy_etl_pg.engine.schema_loader import SchemaLoader
from easy_etl_pg.engine.validator import Validator
from easy_etl_pg.state.id_mapper import IDMapper


def write_schema(directory, name, **overrides):
    schema = {
        "source_table": name,
        "destination_table": f"dest_{name}",
        "mappings": [{"source_field": "id", "destination_field": "id"}],
    }
    schema.update(overrides)
    (directory / f"{name}.yaml").write_text(yaml.safe_dump(schema))


# ---- schema loader ------------------------------------------------------

def test_schema_loader_loads_and_reports_dependencies(tmp_path):
    write_schema(tmp_path, "users")
    write_schema(tmp_path, "orders", depends_on=["users"])
    loader = SchemaLoader(tmp_path)
    schemas = loader.load_all()
    assert set(schemas) == {"users", "orders"}
    assert loader.get_dependencies() == {"users": [], "orders": ["users"]}
    assert loader.get_schema("users")["destination_table"] == "dest_users"


def test_schema_loader_validation_errors(tmp_path):
    with pytest.raises(FileNotFoundError):
        SchemaLoader(tmp_path / "missing").load_all()

    (tmp_path / "a.yaml").write_text("source_table: a\nmappings: []\n")
    with pytest.raises(ValueError, match="destination_table"):
        SchemaLoader(tmp_path).load_all()
    (tmp_path / "a.yaml").write_text("")
    with pytest.raises(ValueError, match="mapping"):
        SchemaLoader(tmp_path).load_all()
    (tmp_path / "a.yaml").write_text(
        "source_table: a\ndestination_table: b\nmappings:\n  - source_field: x\n")
    with pytest.raises(ValueError, match="destination_field"):
        SchemaLoader(tmp_path).load_all()
    (tmp_path / "a.yaml").write_text(
        "source_table: a\ndestination_table: b\nmappings:\n  - destination_field: x\n")
    with pytest.raises(ValueError, match="source_field"):
        SchemaLoader(tmp_path).load_all()


def test_schema_loader_uses_safe_yaml(tmp_path):
    (tmp_path / "a.yaml").write_text("source_table: !!python/object/apply:os.getcwd []\n")
    with pytest.raises(yaml.YAMLError):
        SchemaLoader(tmp_path).load_all()


# ---- mapper -------------------------------------------------------------

SCHEMA = {
    "mappings": [
        {"source_field": "user_id", "destination_field": "id"},
        {"source_field": "email", "destination_field": "email_address", "transform": "lowercase"},
        {"source_field": "name", "destination_field": "name", "transform": "trim"},
        {"source_field": "status", "destination_field": "status_code",
         "enum": {"active": 1, "inactive": 0}, "enum_default": -1},
        {"source_field": "nickname", "destination_field": "nick", "default": "anon"},
        {"constant": True, "destination_field": "is_active"},
        {"source_field": "age", "destination_field": "age_group",
         "condition": {"field": "age", "op": "gte", "value": 18, "then": "adult", "else": "minor"}},
    ]
}


def test_mapper_maps_row():
    row = {"user_id": 7, "email": " A@B.COM", "name": "  Ann ", "status": "active",
           "nickname": None, "age": 20}
    out = Mapper().map_row(row, SCHEMA)
    assert out == {"id": 7, "email_address": " a@b.com", "name": "Ann", "status_code": 1,
                   "nick": "anon", "is_active": True, "age_group": "adult"}
    row.update(status="other", age=3)
    out = Mapper().map_row(row, SCHEMA)
    assert out["status_code"] == -1 and out["age_group"] == "minor"


def test_mapper_batch_and_helpers():
    m = Mapper()
    assert m.map_batch([], SCHEMA) == []
    assert m.map_row({}, SCHEMA) == {}
    assert m.get_destination_fields(SCHEMA)[:2] == ["id", "email_address"]
    assert "user_id" in m.get_required_fields(SCHEMA)


def test_mapper_unknown_transform_and_operator():
    m = Mapper()
    with pytest.raises(ValueError, match="nope"):
        m.map_row({"a": 1}, {"mappings": [
            {"source_field": "a", "destination_field": "b", "transform": "nope"}]})
    with pytest.raises(ValueError, match="Unknown operator"):
        m.map_row({"a": 1}, {"mappings": [
            {"source_field": "a", "destination_field": "b",
             "condition": {"field": "a", "op": "zzz", "value": 1}}]})


def test_mapper_legacy_module_names_point_at_package():
    m = Mapper(["transformers.common", "transformers.dates", "transformers.enums"])
    assert m.transformer_registry["lowercase"].__module__ == "easy_etl_pg.transformers.common"
    assert m.transformer_registry["to_int_or_null"]("12") == 12


def test_mapper_accepts_user_module_names_and_paths(tmp_path, monkeypatch):
    (tmp_path / "my_transforms.py").write_text(
        "def shout(value):\n    return value.upper() + '!'\n"
        "def _private(value):\n    return value\n")
    path_mapper = Mapper(["easy_etl_pg.transformers.common", str(tmp_path / "my_transforms.py")])
    assert path_mapper.transformer_registry["shout"]("a") == "A!"
    assert "_private" not in path_mapper.transformer_registry

    monkeypatch.syspath_prepend(str(tmp_path))
    name_mapper = Mapper(["my_transforms"])
    assert name_mapper.transformer_registry["shout"]("b") == "B!"

    # a module the caller asked for must load; a missing one is an error, not a warning
    with pytest.raises(ValueError, match="no_such_module_xyz"):
        Mapper(["no_such_module_xyz"])
    with pytest.raises(ValueError, match="gone.py"):
        Mapper([str(tmp_path / "gone.py")])


def test_mapper_register_transformer_with_context_args():
    m = Mapper()
    m.register_transformer("pair", lambda v, row, mapping, ctx: f"{v}-{row['b']}")
    out = m.map_row({"a": 1, "b": 2}, {"mappings": [
        {"source_field": "a", "destination_field": "x", "transform": "pair"}]})
    assert out == {"x": "1-2"}


def test_generic_transformers_have_no_domain_leftovers():
    reg = Mapper().transformer_registry
    for name in ("map_fuel_type", "map_gender", "combine_remarks", "map_call_status",
                 "lookup_part_name", "map_password_change_status"):
        assert name not in reg
    assert reg["to_date_or_null"]("2024-02-03 10:00:00") == "2024-02-03"
    assert reg["to_timestamp"]("garbage", None, {"default": "d"}, None) == "d"
    assert reg["to_boolean"]("Yes") is True
    assert reg["concat"](None, {"a": "x", "b": "y"}, {"concat_fields": ["a", "b"]}) == "x y"


# ---- validator ----------------------------------------------------------

def validate(rows, rules, **kw):
    return Validator().validate_batch(rows, {"validation": rules}, **kw)


def test_validator_rules():
    rules = {
        "name": {"required": True, "length": {"min": 2, "max": 5}},
        "email": {"format": "email"},
        "age": {"type": "int", "range": {"min": 0, "max": 150}},
        "code": {"enum": [0, 1]},
    }
    good = {"name": "Ann", "email": "a@b.io", "age": 3, "code": 1}
    bad = {"name": "A", "email": "nope", "age": 200, "code": 9}
    res = validate([good, bad, {"email": "a@b.io"}], rules)
    assert res["valid_rows"] == [good]
    assert res["valid_count"] == 1 and res["invalid_count"] == 2
    errors = res["invalid_rows"][0]["errors"]
    assert len(errors) == 4
    assert any("email" in e for e in errors) and any("at most 150" in e for e in errors)
    assert any("required" in e for e in res["invalid_rows"][1]["errors"])


def test_validator_unique_tracks_across_batches_with_shared_context():
    rules = {"email": {"unique": True}}
    ctx = {"unique_tracker": {}}
    v = Validator()
    schema = {"validation": rules}
    assert v.validate_batch([{"email": "a"}], schema, context=ctx)["valid_count"] == 1
    res = v.validate_batch([{"email": "a"}, {"email": "b"}], schema, context=ctx)
    assert res["valid_count"] == 1 and res["invalid_count"] == 1


def test_validator_cross_and_custom():
    schema = {
        "validation": {"name": {"custom": {"name": "no_x"}}},
        "cross_validation": [{"type": "one_of", "fields": ["phone", "email"]},
                             {"type": "dependency", "dependent": "city", "dependency": "country"}],
    }
    v = Validator(custom_validators={"no_x": lambda f, val, params, row, ctx: "has x" if "x" in val else True})
    res = v.validate_batch(
        [{"name": "ok", "email": "e"}, {"name": "ax"}, {"name": "ok", "phone": "1", "city": "c"}],
        schema)
    assert res["valid_count"] == 1
    msgs = [e for r in res["invalid_rows"] for e in r["errors"]]
    assert "has x" in msgs
    assert any("At least one of" in m for m in msgs)
    assert any("requires field 'country'" in m for m in msgs)


def test_validator_no_rules_passes_everything():
    assert validate([{"a": 1}], {})["valid_count"] == 1
    assert Validator().validate_row({}, {"validation": {"a": {"required": True}}})["valid"] is False


# ---- relations ----------------------------------------------------------

def test_migration_order_respects_dependencies():
    order = RelationResolver(IDMapper(storage_file="/nonexistent/x.json")).get_migration_order(
        {"items": ["orders", "products"], "orders": ["users"], "users": [], "products": []})
    assert order.index("users") < order.index("orders") < order.index("items")
    assert order.index("products") < order.index("items")


def test_migration_order_cycle_is_reported():
    resolver = RelationResolver(IDMapper(storage_file="/nonexistent/x.json"))
    with pytest.raises(ValueError, match="Circular dependency.*a.*b"):
        resolver.get_migration_order({"a": ["b"], "b": ["a"], "c": []})
    with pytest.raises(ValueError, match="Circular"):
        resolver.get_migration_order({"a": ["a"]})


def test_migration_order_ignores_unknown_dependencies(caplog):
    resolver = RelationResolver(IDMapper(storage_file="/nonexistent/x.json"))
    with caplog.at_level("WARNING"):
        assert resolver.get_migration_order({"a": ["ghost"]}) == ["a"]
    assert "ghost" in caplog.text


def test_resolve_foreign_keys(tmp_path):
    mapper = IDMapper(str(tmp_path / "ids.json"))
    mapper.store_mapping("users", 1, 101)
    resolver = RelationResolver(mapper)
    schema = {"relations": [{"source_field": "user_id", "target_field": "owner_id",
                             "source_table": "users", "destination_table": "app_users"}]}
    rows = resolver.resolve_relationships_batch(
        [{"user_id": 1}, {"user_id": 2}, {"user_id": None}], schema, {})
    assert [r["owner_id"] for r in rows] == [101, None, None]


# ---- loader SQL modes ---------------------------------------------------

ROWS = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]


def kwargs_of(db):
    return db.calls[0][3]


def test_loader_ignore_update_plain_and_replace_modes():
    db = RecordingDB()
    loader = Loader(db)
    assert loader.load_batch(ROWS, {"destination_table": "t"})["inserted"] == 2
    assert kwargs_of(db) == {"conflict_columns": ["id"], "ignore": True}

    db = RecordingDB()
    Loader(db).load_batch(ROWS, {"destination_table": "t", "conflict_strategy": "update",
                                 "conflict_columns": ["id"]})
    assert kwargs_of(db) == {"conflict_columns": ["id"], "update_columns": ["name"]}

    db = RecordingDB()
    Loader(db).load_batch(ROWS, {"destination_table": "t", "conflict_strategy": "insert"})
    assert kwargs_of(db) == {}

    db = RecordingDB()
    res = Loader(db).load_batch(ROWS, {"destination_table": "t", "conflict_strategy": "replace"})
    assert res["inserted"] == 2
    # delete+insert is delegated to the database as one transactional call per batch
    # (previously separate autocommitted DELETE statements)
    assert db.calls == [("replace_rows", "t", ROWS, ["id"])]


def test_loader_falls_back_to_rows_and_counts_failures():
    db = RecordingDB(fail_batches=True, fail_values={2})
    res = Loader(db).load_batch(ROWS + [{"id": 3, "name": "c"}], {"destination_table": "t"})
    assert {k: res[k] for k in ("inserted", "failed", "skipped")} == {"inserted": 2, "failed": 1, "skipped": 0}
    assert res["destination_ids"] == [1, None, 3]


def test_loader_requires_table_and_handles_empty():
    assert Loader(RecordingDB()).load_batch([], {"destination_table": "t"})["inserted"] == 0
    with pytest.raises(ValueError):
        Loader(RecordingDB()).load_batch(ROWS, {})


def test_loader_failure_logs_no_row_values(caplog):
    db = RecordingDB(fail_batches=True, fail_values={1, 2})
    rows = [{"id": 1, "note": "ROWSECRET"}, {"id": 2, "note": "ROWSECRET"}]
    with caplog.at_level("DEBUG"):
        Loader(db).load_batch(rows, {"destination_table": "t"})
    assert "ROWSECRET" not in caplog.text


def test_real_sql_conflict_modes_on_sqlite(tmp_path):
    db = SqliteDB(tmp_path / "t.db")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
    db.bulk_insert("t", [{"id": 1, "name": "a"}])
    db.bulk_insert("t", [{"id": 1, "name": "changed"}, {"id": 2, "name": "b"}],
                   conflict_columns=["id"], ignore=True)
    assert {r["id"]: r["name"] for r in db.fetch("SELECT * FROM t")} == {1: "a", 2: "b"}
    db.bulk_insert("t", [{"id": 1, "name": "new"}], conflict_columns=["id"])
    assert db.fetch("SELECT name FROM t WHERE id = 1")[0]["name"] == "new"
    with pytest.raises(sa_exc.DBAPIError):
        db.bulk_insert("t", [{"id": 1, "name": "dup"}])
    assert db.bulk_insert("t", []) == 0
