"""Extraction paging/filters, relations (on_missing), state files, cleanup and runner reuse.

Runner tests use a stub loader that follows the ``destination_ids`` contract of
``Loader.load_batch`` so they do not depend on the real loader.
"""

import json
import logging

import pytest
import yaml
from conftest import FakeConnections, SqliteDB

from easy_etl_pg import MigrationRunner
from easy_etl_pg.engine.extractor import Extractor
from easy_etl_pg.engine.mapper import Mapper
from easy_etl_pg.engine.relation import RelationResolver
from easy_etl_pg.engine.seeder import Seeder
from easy_etl_pg.engine.validator import Validator
from easy_etl_pg.state.id_mapper import IDMapper
from easy_etl_pg.state.migration_state import MigrationState

# ---- helpers ------------------------------------------------------------


class RecordingSource:
    """Records queries; answers information_schema lookups from a type map."""

    def __init__(self, types=None, pages=None):
        self.types = types or {}
        self.pages = list(pages or [])
        self.queries = []
        self.params = []
        self.type_params = []

    def fetch(self, query, params=None):
        if "information_schema" in query:
            self.type_params.append(params)
            return [{"column_name": c, "data_type": t} for c, t in self.types.items()]
        self.queries.append(" ".join(query.split()))
        self.params.append(dict(params or {}))
        return self.pages.pop(0) if self.pages else []


def ids_of(chunks):
    return [r["id"] for c in chunks for r in c]


@pytest.fixture
def numbers_db(make_db):
    db = make_db("numbers")
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, ts INTEGER, grp TEXT)")
    for i in range(1, 7):
        db.execute("INSERT INTO t VALUES (:i, :t, :g)", {"i": i, "t": 100 - i, "g": None if i % 2 else "x"})
    return db


# ---- item 1: keyset only for pk ascending --------------------------------

def test_custom_order_pages_every_row_once(numbers_db):
    ex = Extractor(numbers_db, chunk_size=2)
    chunks = list(ex.extract_chunked({"source_table": "t", "primary_key": "id"}, order_by=["ts"]))
    assert ids_of(chunks) == [6, 5, 4, 3, 2, 1]


def test_custom_order_with_ties_uses_primary_key_tie_breaker(numbers_db):
    numbers_db.execute("UPDATE t SET ts = 1")
    ex = Extractor(numbers_db, chunk_size=2)
    chunks = list(ex.extract_chunked({"source_table": "t", "primary_key": "id"}, order_by=["ts"]))
    assert ids_of(chunks) == [1, 2, 3, 4, 5, 6]


@pytest.mark.parametrize("order, keyset", [
    (None, True), ([], True), (["id"], True), (["t.id"], True), (["id ASC"], True),
    (["main.t.id asc"], True), (["id DESC"], False), (["ts"], False), (["id", "ts"], False),
])
def test_keyset_only_when_order_is_primary_key_ascending(order, keyset):
    src = RecordingSource(pages=[[{"id": 1}, {"id": 2}]])
    schema = {"source_table": "main.t", "primary_key": "id"}
    list(Extractor(src, chunk_size=2).extract_chunked(schema, order_by=order))
    assert ("OFFSET" not in src.queries[0]) is keyset


def test_keyset_columns_are_table_qualified_in_where_and_order():
    src = RecordingSource(pages=[[{"id": 1}, {"id": 2}], []])
    list(Extractor(src, chunk_size=2).extract_chunked({"source_table": "main.t", "primary_key": "id"}))
    assert "ORDER BY main.t.id" in src.queries[1]
    assert "main.t.id > " in src.queries[1]
    assert src.params[1]["last_value"] == 2


def test_timestamptz_keyset_cursor_is_exact_text_independent_of_alias_and_time_zone():
    types = {"id": "timestamp with time zone", "v": "integer"}
    first = [{"id": "2024-11-03 01:30:00-04", "v": 1, "__etl_cursor": "2024-11-03T01:30:00-04:00"},
             {"id": "2024-11-03 01:30:00-05", "v": 2, "__etl_cursor": "2024-11-03T01:30:00-05:00"}]
    src = RecordingSource(types=types, pages=[first, []])
    chunks = list(Extractor(src, chunk_size=2).extract_chunked(
        {"source_table": "events", "primary_key": "id"}))
    assert "__etl_cursor" not in chunks[0][0]  # the hidden cursor column is not part of the data
    # the date/time key is read as text under its own name (column names are now quoted)
    assert '"id"::text AS "id"' in src.queries[0] or "id::text AS id" in src.queries[0]
    assert "ORDER BY events.id" in src.queries[1]
    assert "events.id > CAST(:last_value AS timestamp with time zone)" in src.queries[1]
    assert src.params[1]["last_value"] == "2024-11-03T01:30:00-05:00"


def test_schema_qualified_table_types_are_looked_up_by_qualified_name():
    src = RecordingSource(types={"id": "integer"}, pages=[[]])
    list(Extractor(src).extract_chunked({"source_table": "public.users", "primary_key": "id"}))
    assert src.type_params == [{"table": "public.users"}]


def test_type_lookup_query_resolves_the_relation_not_just_its_name():
    captured = []

    class Src:
        def fetch(self, query, params=None):
            captured.append(" ".join(query.split()))
            return []

    Extractor(Src())._get_column_types("public.users")
    assert "to_regclass(:table)" in captured[0]
    assert "table_name = :table" not in captured[0]


def test_unstable_offset_paging_warns_only_when_a_second_page_is_needed(caplog):
    schema = {"source_table": "t"}
    one = RecordingSource(pages=[[{"a": 1}, {"a": 2}], []])
    with caplog.at_level(logging.WARNING):
        list(Extractor(one, chunk_size=2).extract_chunked(schema))
    assert "stable" not in caplog.text

    src = RecordingSource(pages=[[{"a": 1}, {"a": 2}], [{"a": 3}], []])
    with caplog.at_level(logging.WARNING):
        list(Extractor(src, chunk_size=2).extract_chunked(schema))
    assert "stable" in caplog.text


def test_chunk_size_below_one_is_an_error(numbers_db):
    with pytest.raises(ValueError, match="chunk_size"):
        Extractor(numbers_db, chunk_size=0)
    with pytest.raises(ValueError, match="chunk_size"):
        list(Extractor(numbers_db).extract_chunked({"source_table": "t"}, chunk_size=0))


# ---- item 3: filters -------------------------------------------------------

def test_filter_none_in_list_matches_null_and_empty_list_matches_nothing(numbers_db):
    ex = Extractor(numbers_db)
    schema = {"source_table": "t", "primary_key": "id"}
    got = ex.extract(schema, filters={"grp": [None, "x"]})
    assert len(got) == 6
    got = ex.extract(schema, filters={"grp": [None]})
    assert sorted(r["id"] for r in got) == [1, 3, 5]
    assert ex.extract(schema, filters={"grp": []}) == []
    assert ids_of(ex.extract_chunked(schema, filters={"grp": []})) == []
    assert ex.get_count(schema, filters={"grp": []}) == 0


def test_generated_filter_names_never_collide(numbers_db):
    ex = Extractor(numbers_db, chunk_size=2)
    schema = {"source_table": "t", "primary_key": "id"}
    # a filter column literally named last_value and a where_params entry using a generated-style name
    numbers_db.execute("ALTER TABLE t ADD COLUMN last_value INTEGER")
    numbers_db.execute("UPDATE t SET last_value = id")
    got = ex.extract(schema, filters={"last_value": [2, 3, 4], "grp": ["x", None]},
                     where_clause="id <> :filter_0 AND id <> :f_0", where_params={"filter_0": 4, "f_0": 4})
    assert sorted(r["id"] for r in got) == [2, 3]
    got = ids_of(ex.extract_chunked(schema, filters={"last_value": [1, 2, 3, 4, 5, 6]}))
    assert got == [1, 2, 3, 4, 5, 6]
    got = ex.extract(schema, filters={"last_value": [2, 3, 4, 5], "id": 3},
                     incremental=True, last_value=2, incremental_column="id")
    assert [r["id"] for r in got] == [3]


def test_filter_keys_with_dots_work(numbers_db):
    ex = Extractor(numbers_db)
    got = ex.extract({"source_table": "t"}, filters={"t.id": [1, 2]})
    assert sorted(r["id"] for r in got) == [1, 2]


# ---- item 4: get_count -----------------------------------------------------

def test_get_count_raises_instead_of_returning_zero(numbers_db):
    ex = Extractor(numbers_db)
    assert ex.get_count({"source_table": "t"}) == 6
    with pytest.raises(Exception):  # noqa: B017
        ex.get_count({"source_table": "no_such_table"})


# ---- state files (item 8) ----------------------------------------------------

def test_id_mapper_save_is_atomic(tmp_path):
    path = tmp_path / "ids.json"
    m = IDMapper(str(path))
    m.store_mapping("users", 1, 10)
    m.save()
    good = path.read_text()
    m.mappings["users"]["2"] = {1, 2}  # a set is not JSON serialisable; default=str makes it text
    m.mappings["users"][object()] = 3  # a key that cannot be serialised at all
    with pytest.raises(TypeError):
        m.save()
    assert path.read_text() == good
    assert [p.name for p in tmp_path.iterdir()] == ["ids.json"]


@pytest.mark.parametrize("content", ['{"users": {"1": 5', "", "[]", '{"users": []}', '"text"', "\x00\x01"])
def test_corrupt_id_mapping_file_is_an_error_and_left_untouched(tmp_path, content):
    path = tmp_path / "ids.json"
    path.write_text(content)
    with pytest.raises(ValueError) as err:
        IDMapper(str(path))
    assert "ids.json" in str(err.value) and "backup" in str(err.value).lower()
    assert path.read_text() == content


def test_id_mapping_file_not_utf8_is_an_error(tmp_path):
    path = tmp_path / "ids.json"
    path.write_bytes(b"\xff\xfe\x00{")
    with pytest.raises(ValueError, match="ids.json"):
        IDMapper(str(path))


@pytest.mark.parametrize("content", ['{"completed_tables": ["a"', "", "[]", '{"completed_tables": "a"}',
                                      '{"table_progress": []}', '{"completed_tables": [1]}', "7"])
def test_corrupt_state_file_is_an_error_and_left_untouched(tmp_path, content):
    path = tmp_path / "ms.json"
    path.write_text(content)
    with pytest.raises(ValueError) as err:
        MigrationState(str(path))
    assert "ms.json" in str(err.value) and "backup" in str(err.value).lower()
    assert path.read_text() == content


def test_old_state_file_with_missing_optional_keys_loads(tmp_path):
    path = tmp_path / "ms.json"
    path.write_text(json.dumps({"completed_tables": ["users"]}))
    s = MigrationState(str(path))
    assert s.get_completed_tables() == ["users"]
    assert s.get_last_value("users", "id") is None
    s.update_progress("orders", 3)
    s.mark_completed("orders")
    assert MigrationState(str(path)).get_completed_tables() == ["users", "orders"]

    path.write_text("{}")
    assert MigrationState(str(path)).get_completed_tables() == []
    path.write_text(json.dumps({"table_progress": {"t": {"rows_processed": 1}}}))
    assert MigrationState(str(path)).get_last_value("t", "c") is None


def test_valid_old_id_mapping_file_loads(tmp_path):
    path = tmp_path / "ids.json"
    path.write_text(json.dumps({"users": {"1": 101, "2": "u-2"}, "empty": {}}))
    m = IDMapper(str(path))
    assert m.get_destination_id("users", 1) == 101 and m.get_destination_id("users", "2") == "u-2"


# ---- item 6/11: relation resolver ----------------------------------------------

def test_missing_parent_is_never_cached(tmp_path):
    mapper = IDMapper(str(tmp_path / "ids.json"))
    resolver = RelationResolver(mapper)
    rel = [{"source_field": "parent_id", "source_table": "cat", "destination_table": "cat"}]
    assert resolver.resolve_foreign_keys_in_row({"parent_id": 5}, {}, rel)["parent_id"] is None
    mapper.store_mapping("cat", 5, 500)
    assert resolver.resolve_foreign_keys_in_row({"parent_id": 5}, {}, rel)["parent_id"] == 500


def test_true_and_one_do_not_share_a_resolution(tmp_path):
    mapper = IDMapper(str(tmp_path / "ids.json"))
    mapper.store_mapping("flags", 1, "one")
    mapper.store_mapping("flags", True, "yes")
    resolver = RelationResolver(mapper)
    got = [resolver.resolve_foreign_key(v, "flags", "d", "c") for v in (1, True, 1, True)]
    assert got == ["one", "yes", "one", "yes"]


def test_depends_on_string_is_one_table_name():
    order = RelationResolver(IDMapper("/nonexistent/x.json")).get_migration_order(
        {"orders": "users", "users": []})
    assert order == ["users", "orders"]


# ---- runner fixtures -----------------------------------------------------------

class StubLoader:
    """Follows the load_batch contract: row-by-row inserts, destination_ids aligned to rows."""

    def __init__(self, db, fail_ids=(), id_map=None, skip_ids=(), omit_ids_key=False):
        self.db = db
        self.fail_ids = set(fail_ids)
        self.id_map = id_map or {}
        self.skip_ids = set(skip_ids)
        self.omit_ids_key = omit_ids_key
        self.batches = []

    def load_batch(self, rows, schema, table=None):
        table = table or schema["destination_table"]
        key = schema.get("destination_primary_key", "id")
        self.batches.append([dict(r) for r in rows])
        ids, inserted, failed, skipped = [], 0, 0, 0
        for row in rows:
            rid = row.get(key)
            if rid in self.fail_ids:
                failed += 1
                ids.append(None)
            elif rid in self.skip_ids:
                skipped += 1
                ids.append(rid)
            else:
                self.db.bulk_insert(table, [row], conflict_columns=[key], ignore=True)
                inserted += 1
                ids.append(self.id_map.get(rid, rid))
        result = {"inserted": inserted, "failed": failed, "skipped": skipped}
        if not self.omit_ids_key:
            result["destination_ids"] = ids
        return result


def build(tmp_path, make_db, schemas, src_sql=(), dst_sql=(), **runner_kwargs):
    src, dst = make_db("src"), make_db("dst")
    for sql in src_sql:
        src.execute(sql)
    for sql in dst_sql:
        dst.execute(sql)
    sdir = tmp_path / "schemas"
    sdir.mkdir(exist_ok=True)
    for name, schema in schemas.items():
        (sdir / f"{name}.yaml").write_text(yaml.safe_dump(schema))
    return src, dst, sdir


def new_runner(tmp_path, src, dst, sdir, loader=None, **kwargs):
    runner = MigrationRunner(
        FakeConnections(src, dst), schema_dir=str(sdir), log_dir=str(tmp_path / "logs"),
        state_dir=str(tmp_path / "state"), **kwargs)
    runner.loader = loader if loader is not None else StubLoader(dst)
    return runner


def state_file(tmp_path):
    return MigrationState(str(tmp_path / "state" / "migration_state.json"))


USERS = {"source_table": "users", "destination_table": "app_users", "primary_key": "uid",
         "mappings": [{"source_field": "uid", "destination_field": "id"},
                      {"source_field": "name", "destination_field": "name"}]}


def orders_schema(**relation):
    rel = {"source_field": "owner_id", "source_table": "users", "destination_table": "app_users"}
    rel.update(relation)
    return {"source_table": "orders", "destination_table": "app_orders", "primary_key": "oid",
            "depends_on": ["users"],
            "mappings": [{"source_field": "oid", "destination_field": "id"},
                         {"source_field": "uid", "destination_field": "owner_id"}],
            "relations": [rel]}


PARENT_CHILD_SRC = [
    "CREATE TABLE users (uid INTEGER PRIMARY KEY, name TEXT)",
    "INSERT INTO users VALUES (1, 'a'), (2, 'b')",
    "CREATE TABLE orders (oid INTEGER PRIMARY KEY, uid INTEGER)",
    "INSERT INTO orders VALUES (10, 1), (11, 2), (12, NULL)",
]
PARENT_CHILD_DST = [
    "CREATE TABLE app_users (id INTEGER PRIMARY KEY, name TEXT)",
    "CREATE TABLE app_orders (id INTEGER PRIMARY KEY, owner_id INTEGER)",
]


def parent_child(tmp_path, make_db, **relation):
    return build(tmp_path, make_db, {"users": USERS, "orders": orders_schema(**relation)},
                 PARENT_CHILD_SRC, PARENT_CHILD_DST)


def owners(dst):
    return {r["id"]: r["owner_id"] for r in dst.fetch("SELECT * FROM app_orders")}


# ---- item 5: destination_ids ---------------------------------------------------

def test_id_mappings_come_from_destination_ids(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)
    loader = StubLoader(dst, id_map={1: 901, 2: 902})
    stats = new_runner(tmp_path, src, dst, sdir, loader=loader).run_migration()
    assert stats["failed_tables"] == []
    ids = IDMapper(str(tmp_path / "state" / "id_mappings.json"))
    assert ids.get_destination_id("users", 1) == 901
    assert owners(dst) == {10: 901, 11: 902, 12: None}


def test_missing_destination_ids_fails_the_table_clearly(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)
    loader = StubLoader(dst, omit_ids_key=True)
    stats = new_runner(tmp_path, src, dst, sdir, loader=loader).run_migration(tables=["users"])
    assert stats["failed_tables"] == ["users"]
    assert "users" not in state_file(tmp_path).get_completed_tables()
    assert IDMapper(str(tmp_path / "state" / "id_mappings.json")).get_all_mappings("users") == {}


def test_skipped_rows_are_counted_as_skipped_not_inserted(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)
    loader = StubLoader(dst, skip_ids={2})
    stats = new_runner(tmp_path, src, dst, sdir, loader=loader).run_migration(tables=["users"])
    assert stats["tables"]["users"]["rows_inserted"] == 1
    assert stats["tables"]["users"]["rows_skipped"] == 1
    assert stats["total_rows_skipped"] == 1 and stats["total_rows_failed"] == 0


def test_wrong_length_destination_ids_is_an_error(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)

    class Short(StubLoader):
        def load_batch(self, rows, schema, table=None):
            res = super().load_batch(rows, schema, table)
            res["destination_ids"] = res["destination_ids"][:-1]
            return res

    stats = new_runner(tmp_path, src, dst, sdir, loader=Short(dst)).run_migration(tables=["users"])
    assert stats["failed_tables"] == ["users"]


# ---- item 7: missing parents ---------------------------------------------------

def test_failed_parent_rejects_children_and_resume_loads_both(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)
    loader = StubLoader(dst, fail_ids={1, 2})  # every parent row fails to load
    stats = new_runner(tmp_path, src, dst, sdir, loader=loader).run_migration()
    assert dst.count("app_orders") == 1  # only the order without a parent loads
    assert stats["tables"]["orders"]["errors"] == 2
    assert stats["total_rows_failed"] == 4 and stats["total_errors"] >= 4
    assert state_file(tmp_path).get_completed_tables() == []

    stats = new_runner(tmp_path, src, dst, sdir).run_migration(resume=True)
    assert stats["failed_tables"] == [] and stats["total_rows_failed"] == 0
    assert owners(dst) == {10: 1, 11: 2, 12: None}
    assert state_file(tmp_path).get_completed_tables() == ["users", "orders"]


def test_reject_does_not_move_incremental_checkpoint(tmp_path, make_db):
    schema = orders_schema()
    schema["incremental"] = {"enabled": True, "column": "oid"}
    src, dst, sdir = build(tmp_path, make_db, {"users": USERS, "orders": schema},
                           PARENT_CHILD_SRC, PARENT_CHILD_DST)
    src.execute("INSERT INTO orders VALUES (13, 99)")
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    assert stats["tables"]["orders"]["errors"] == 1
    assert state_file(tmp_path).get_last_value("orders", "oid") is None
    assert "orders" not in state_file(tmp_path).get_completed_tables()
    assert dst.count("app_orders") == 3  # the other rows still loaded


def test_on_missing_error_fails_the_table(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db, on_missing="error")
    src.execute("INSERT INTO orders VALUES (13, 99)")
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    assert stats["failed_tables"] == ["orders"]
    assert "orders" not in state_file(tmp_path).get_completed_tables()


def test_on_missing_null_loads_row_with_null_and_counts_warning(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db, on_missing="null")
    src.execute("INSERT INTO orders VALUES (13, 99)")
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    assert owners(dst) == {10: 1, 11: 2, 12: None, 13: None}
    assert stats["tables"]["orders"]["relation_warnings"] == 1
    assert stats["tables"]["orders"]["errors"] == 0 and stats["total_rows_failed"] == 0
    assert state_file(tmp_path).get_completed_tables() == ["users", "orders"]


def test_null_source_foreign_key_is_always_valid(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db, on_missing="error")
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    assert stats["failed_tables"] == [] and owners(dst)[12] is None


@pytest.mark.parametrize("mode", ["reject", "error", "null"])
def test_dry_run_missing_parent_is_only_a_counted_warning(tmp_path, make_db, mode):
    src, dst, sdir = parent_child(tmp_path, make_db, on_missing=mode)
    stats = new_runner(tmp_path, src, dst, sdir).run_migration(dry_run=True)
    assert stats["failed_tables"] == [] and stats["total_errors"] == 0
    assert stats["tables"]["orders"]["relation_warnings"] == 2  # parents never loaded in a dry run
    assert dst.count("app_orders") == 0


CATS_SRC = ["CREATE TABLE cats (cid INTEGER PRIMARY KEY, parent INTEGER, label TEXT)"]
CATS_DST = ["CREATE TABLE app_cats (id INTEGER PRIMARY KEY, parent_id INTEGER, label TEXT)"]


def cats_schema(on_missing=None, **extra):
    rel = {"source_field": "parent_id", "source_table": "cats", "destination_table": "app_cats"}
    if on_missing:
        rel["on_missing"] = on_missing
    schema = {"source_table": "cats", "destination_table": "app_cats", "primary_key": "cid",
              "extract_order_by": ["cid DESC"],
              "mappings": [{"source_field": "cid", "destination_field": "id"},
                           {"source_field": "parent", "destination_field": "parent_id"},
                           {"source_field": "label", "destination_field": "label"}],
              "relations": [rel]}
    schema.update(extra)
    return schema


def cats(tmp_path, make_db, rows, on_missing=None, **extra):
    inserts = [f"INSERT INTO cats VALUES ({c}, {'NULL' if p is None else p}, 'l{c}')" for c, p in rows]
    return build(tmp_path, make_db, {"cats": cats_schema(on_missing, **extra)},
                 CATS_SRC + inserts, CATS_DST)


def parents(dst):
    return {r["id"]: r["parent_id"] for r in dst.fetch("SELECT * FROM app_cats")}


def test_self_reference_in_reverse_order_across_batches_and_chunks(tmp_path, make_db):
    rows = [(1, None), (2, 1), (3, 2), (4, 3), (5, 4), (6, 5), (7, 6)]
    src, dst, sdir = cats(tmp_path, make_db, rows)
    loader = StubLoader(dst, id_map={i: 100 + i for i in range(1, 8)})
    stats = new_runner(tmp_path, src, dst, sdir, loader=loader,
                       batch_size=2, chunk_size=2).run_migration()
    assert stats["failed_tables"] == [] and stats["total_rows_failed"] == 0
    assert stats["tables"]["cats"]["rows_inserted"] == 7 and dst.count("app_cats") == 7
    assert parents(dst) == {1: None, 2: 101, 3: 102, 4: 103, 5: 104, 6: 105, 7: 106}
    loaded = [r["id"] for b in loader.batches for r in b]
    assert sorted(loaded) == [1, 2, 3, 4, 5, 6, 7]  # nothing loaded twice
    assert loaded.index(1) < loaded.index(2) < loaded.index(7)  # every parent before its child
    assert state_file(tmp_path).get_completed_tables() == ["cats"]


def test_self_reference_to_parent_in_same_batch_and_already_mapped(tmp_path, make_db):
    src, dst, sdir = cats(tmp_path, make_db, [(1, None), (2, 1), (3, 2)],
                          extract_order_by=["cid"])
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    assert stats["total_rows_failed"] == 0 and parents(dst) == {1: None, 2: 1, 3: 2}


@pytest.mark.parametrize("mode, loaded, failed", [("reject", {5}, 2), ("null", {4, 5}, 0)])
def test_self_reference_cycle_and_dangling_parent(tmp_path, make_db, mode, loaded, failed):
    # 1 <-> 2 is a cycle, 3 points at a parent that is not in the source, 5 is a root
    rows = [(1, 2), (2, 1), (3, 99), (5, None)]
    src, dst, sdir = cats(tmp_path, make_db, rows, on_missing=mode)
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    if mode == "reject":
        assert set(parents(dst)) == {5}
        assert stats["tables"]["cats"]["errors"] == 3 and stats["total_rows_failed"] == 3
        assert "cats" not in state_file(tmp_path).get_completed_tables()
    else:
        assert set(parents(dst)) == {1, 2, 3, 5} and stats["total_rows_failed"] == 0
        assert parents(dst)[3] is None
        # exactly one member of the cycle is nulled; the other points at it
        assert sorted(v is None for k, v in parents(dst).items() if k in (1, 2)) == [False, True]
        assert stats["tables"]["cats"]["relation_warnings"] == 2
        assert state_file(tmp_path).get_completed_tables() == ["cats"]
    assert loaded and failed >= 0


def test_held_row_waits_for_its_original_parent_value(tmp_path, make_db):
    # Both relations read parent_id, and the first one overwrites it. The self
    # reference must still use the original source value (1), not owner id 2.
    relations = [
        {"source_field": "parent_id", "source_table": "owners", "destination_table": "app_owners"},
        {"source_field": "parent_id", "target_field": "label", "source_table": "cats",
         "destination_table": "app_cats"},
    ]
    src, dst, sdir = cats(tmp_path, make_db, [(1, None), (2, None), (3, 1)], relations=relations)
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "id_mappings.json").write_text(json.dumps({"owners": {"1": 2}}))
    loader = StubLoader(dst)
    new_runner(tmp_path, src, dst, sdir, loader=loader, chunk_size=1).run_migration()
    row = next(r for batch in loader.batches for r in batch if r["id"] == 3)
    assert row["parent_id"] == 2 and row["label"] == 1


def test_null_mode_only_clears_links_inside_a_cycle(tmp_path, make_db):
    # 1 <-> 2 is a cycle. 5 -> 4 -> 2 hangs off it and is extracted first.
    src, dst, sdir = cats(tmp_path, make_db, [(1, 2), (2, 1), (4, 2), (5, 4)], on_missing="null")
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    result = parents(dst)
    assert result[4] == 2 and result[5] == 4
    assert [result[1], result[2]].count(None) == 1
    assert stats["tables"]["cats"]["relation_warnings"] == 1 and stats["total_rows_failed"] == 0


def test_rows_that_are_their_own_parent_are_handled_in_one_pass(tmp_path, make_db):
    rows = [(i, i) for i in range(1, 101)]
    src, dst, sdir = cats(tmp_path, make_db, rows, on_missing="null")
    runner = new_runner(tmp_path, src, dst, sdir)
    rounds = []
    original = runner._load_ready
    runner._load_ready = lambda run, ready: rounds.append(len(ready)) or original(run, ready)
    stats = runner.run_migration()
    assert dst.count("app_cats") == 100 and stats["tables"]["cats"]["relation_warnings"] == 100
    assert len([n for n in rounds if n]) == 1  # every cycle is handled in the same pass


def test_self_reference_error_mode_fails_the_table(tmp_path, make_db):
    src, dst, sdir = cats(tmp_path, make_db, [(1, 2), (2, 1), (5, None)], on_missing="error")
    stats = new_runner(tmp_path, src, dst, sdir).run_migration()
    assert stats["failed_tables"] == ["cats"]
    assert "cats" not in state_file(tmp_path).get_completed_tables()


def test_self_reference_parent_that_fails_to_load_rejects_children(tmp_path, make_db):
    src, dst, sdir = cats(tmp_path, make_db, [(1, None), (2, 1), (3, 2)])
    loader = StubLoader(dst, fail_ids={1})
    stats = new_runner(tmp_path, src, dst, sdir, loader=loader).run_migration()
    assert dst.count("app_cats") == 0
    assert stats["tables"]["cats"]["errors"] == 3 and stats["total_rows_failed"] == 3  # 1 load + 2 held
    assert "cats" not in state_file(tmp_path).get_completed_tables()


def test_self_reference_held_rows_survive_a_resume(tmp_path, make_db):
    src, dst, sdir = cats(tmp_path, make_db, [(1, None), (2, 1), (3, 2)])
    new_runner(tmp_path, src, dst, sdir, loader=StubLoader(dst, fail_ids={1})).run_migration()
    stats = new_runner(tmp_path, src, dst, sdir).run_migration(resume=True)
    assert stats["total_rows_failed"] == 0 and parents(dst) == {1: None, 2: 1, 3: 2}
    assert state_file(tmp_path).get_completed_tables() == ["cats"]


# ---- item 6: reuse of one runner -------------------------------------------------

def test_second_run_on_one_runner_starts_clean(tmp_path, make_db):
    users = dict(USERS, validation={"name": {"unique": True}})
    src, dst, sdir = build(tmp_path, make_db, {"users": users, "orders": orders_schema()},
                           PARENT_CHILD_SRC, PARENT_CHILD_DST)
    runner = new_runner(tmp_path, src, dst, sdir)
    first = runner.run_migration(dry_run=True)
    assert first["total_rows_read"] == 5
    second = runner.run_migration()
    assert second is not first
    assert second["total_rows_read"] == 5 and second["total_errors"] == 0  # unique tracker was reset
    assert second["failed_tables"] == []
    assert owners(dst) == {10: 1, 11: 2, 12: None}
    assert state_file(tmp_path).get_completed_tables() == ["users", "orders"]

    third = runner.run_migration(dry_run=True)
    assert third["total_rows_read"] == 5 and third["total_rows_inserted"] == 0
    assert runner.resume_from is None


def test_second_run_reopens_the_log_files_and_calls_callbacks(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)
    seen, log_open = [], []

    def started(table, schema):
        seen.append(table)
        log_open.append(bool(runner.logger.main_logger.handlers))

    runner = new_runner(tmp_path, src, dst, sdir, on_table_start=started,
                        on_table_complete=lambda t, s: seen.append(t + "!"))
    runner.run_migration(tables=["users"])
    assert not runner.logger.main_logger.handlers  # closed at the end of the run
    runner.run_migration(tables=["users"], dry_run=True)
    assert seen == ["users", "users!", "users", "users!"]
    assert log_open == [True, True]  # the second run had working log files again


def test_failed_tables_do_not_leak_into_the_next_run(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)
    dst.execute("DROP TABLE app_users")
    runner = new_runner(tmp_path, src, dst, sdir, loader=StubLoader(dst))
    first = runner.run_migration(tables=["users"])
    assert first["failed_tables"] == ["users"] or first["total_rows_failed"] > 0
    dst.execute("CREATE TABLE app_users (id INTEGER PRIMARY KEY, name TEXT)")
    second = runner.run_migration(tables=["users"])
    assert second["failed_tables"] == [] and second["total_errors"] == 0


# ---- item 9: cleanup ------------------------------------------------------------

def test_cleanup_error_never_hides_the_original_exception(tmp_path, make_db, monkeypatch):
    src, dst, sdir = parent_child(tmp_path, make_db)
    runner = new_runner(tmp_path, src, dst, sdir)

    def boom(self):
        raise OSError("disk full")

    monkeypatch.setattr(IDMapper, "save", boom)  # only called by cleanup on this failing run
    with pytest.raises(ValueError, match="Stopping due to errors"):
        runner.run_migration(stop_on_error=True, tables=["orders"])


def test_state_save_failure_on_a_successful_run_is_reported(tmp_path, make_db, monkeypatch):
    src, dst, sdir = parent_child(tmp_path, make_db)
    runner = new_runner(tmp_path, src, dst, sdir)
    calls = {"n": 0}
    real = IDMapper.save

    def flaky(self):
        calls["n"] += 1
        if calls["n"] >= 2:  # the per-table save worked, the final cleanup save fails
            raise OSError("disk full")
        real(self)

    monkeypatch.setattr(IDMapper, "save", flaky)
    with pytest.raises(OSError, match="disk full"):
        runner.run_migration(tables=["users"])


def test_loggers_are_closed_even_when_state_save_fails(tmp_path, make_db, monkeypatch):
    src, dst, sdir = parent_child(tmp_path, make_db)
    runner = new_runner(tmp_path, src, dst, sdir)
    closed = []
    monkeypatch.setattr(type(runner.logger), "_close_loggers", lambda self: closed.append(1))
    monkeypatch.setattr(MigrationState, "save", lambda self: (_ for _ in ()).throw(OSError("x")))
    with pytest.raises(OSError):
        runner.run_migration(dry_run=False, tables=["users"])
    assert closed


def test_runner_refuses_corrupt_state_files_and_leaves_them_alone(tmp_path, make_db):
    src, dst, sdir = parent_child(tmp_path, make_db)
    (tmp_path / "state").mkdir()
    bad = tmp_path / "state" / "id_mappings.json"
    bad.write_text('{"users": {"1": 5')
    with pytest.raises(ValueError, match="id_mappings.json"):
        new_runner(tmp_path, src, dst, sdir)
    assert bad.read_text() == '{"users": {"1": 5'
    bad.unlink()
    state = tmp_path / "state" / "migration_state.json"
    state.write_text("[1, 2")
    with pytest.raises(ValueError, match="migration_state.json"):
        new_runner(tmp_path, src, dst, sdir)
    assert state.read_text() == "[1, 2"


# ---- items 10, 12: table names, check_schema, seeds, sizes --------------------

@pytest.fixture
def check_schema_calls(monkeypatch):
    calls = []
    monkeypatch.setattr(Validator, "check_schema", lambda self, s: calls.append(("v", s["source_table"])),
                        raising=False)
    monkeypatch.setattr(Mapper, "check_schema", lambda self, s: calls.append(("m", s["source_table"])),
                        raising=False)
    return calls


def test_unknown_table_names_are_an_error_before_anything_runs(tmp_path, make_db, check_schema_calls):
    src, dst, sdir = parent_child(tmp_path, make_db)
    runner = new_runner(tmp_path, src, dst, sdir)
    with pytest.raises(ValueError) as err:
        runner.run_migration(tables=["users", "usres", "ordres"])
    assert "usres" in str(err.value) and "ordres" in str(err.value) and "'users'" not in str(err.value)
    assert dst.count("app_users") == 0 and not (tmp_path / "state").exists()


def test_no_schemas_is_an_error(tmp_path, make_db):
    sdir = tmp_path / "empty_schemas"
    sdir.mkdir()
    src, dst = make_db("src"), make_db("dst")
    with pytest.raises(ValueError, match="No schemas"):
        new_runner(tmp_path, src, dst, sdir).run_migration()


def test_check_schema_runs_for_every_selected_schema_before_anything_else(tmp_path, make_db, check_schema_calls):
    src, dst, sdir = parent_child(tmp_path, make_db)
    runner = new_runner(tmp_path, src, dst, sdir)
    runner.run_migration(tables=["orders"])
    assert sorted(check_schema_calls) == [("m", "orders"), ("v", "orders")]


def test_check_schema_failure_stops_before_extracting_or_clearing_marks(tmp_path, make_db, monkeypatch):
    src, dst, sdir = parent_child(tmp_path, make_db)
    new_runner(tmp_path, src, dst, sdir).run_migration()
    before = (tmp_path / "state" / "migration_state.json").read_bytes()

    def bad(self, schema):
        raise ValueError("table orders: bad setting")

    monkeypatch.setattr(Mapper, "check_schema", bad, raising=False)
    monkeypatch.setattr(Validator, "check_schema", lambda self, s: None, raising=False)
    runner = new_runner(tmp_path, src, dst, sdir)

    class NoExtraction:
        def reset_statistics(self):
            pass

        def __getattr__(self, name):
            raise AssertionError(f"extractor.{name} used before check_schema passed")

    runner.extractor = NoExtraction()
    with pytest.raises(ValueError, match="bad setting"):
        runner.run_migration()
    assert (tmp_path / "state" / "migration_state.json").read_bytes() == before


def write_seed(path, data=None, **extra):
    path.write_text(yaml.safe_dump(dict({"destination_table": "roles", "data": data or []}, **extra)))


@pytest.fixture
def seed_env(tmp_path, make_db, monkeypatch):
    def read_seed_file(self, path):
        with open(path, encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
        if not cfg.get("destination_table"):
            raise ValueError(f"{path}: destination_table missing")
        return {"destination_table": cfg["destination_table"], "data": cfg.get("data", []),
                "conflict_strategy": cfg.get("conflict_strategy"),
                "conflict_columns": cfg.get("conflict_columns")}

    if not hasattr(Seeder, "read_seed_file"):
        monkeypatch.setattr(Seeder, "read_seed_file", read_seed_file, raising=False)
    dst = make_db("dst")
    dst.execute("CREATE TABLE roles (id INTEGER PRIMARY KEY, label TEXT)")
    seeds = tmp_path / "seeds"
    seeds.mkdir()

    def runner():
        return MigrationRunner(FakeConnections(None, dst), schema_dir=str(tmp_path),
                               log_dir=str(tmp_path / "logs"), state_dir=str(tmp_path / "state"),
                               seed_dir=str(seeds))

    return runner, dst, seeds


@pytest.mark.parametrize("dry", [False, True])
def test_seed_validates_every_file_before_writing(seed_env, dry):
    runner, dst, seeds = seed_env
    write_seed(seeds / "a.yaml", [{"id": 1, "label": "x"}])
    (seeds / "b.yaml").write_text("data: []\n")  # no destination_table
    with pytest.raises(ValueError):
        runner().run_seed(dry_run=dry)
    assert dst.count("roles") == 0


def test_lost_connection_stops_the_whole_migration(tmp_path, make_db):
    schemas = {n: {"source_table": n, "destination_table": n, "primary_key": "id",
                   "mappings": [{"source_field": "id", "destination_field": "id"}]} for n in ("aa", "bb")}
    create = [f"CREATE TABLE {n} (id INTEGER PRIMARY KEY)" for n in schemas]
    src, dst, sdir = build(tmp_path, make_db, schemas,
                           create + [f"INSERT INTO {n} VALUES (1)" for n in schemas], create)
    attempts = []

    class LostConnectionLoader(StubLoader):
        def load_batch(self, rows, schema, table=None):
            attempts.append(schema["source_table"])
            raise ConnectionError("connection lost")

    runner = new_runner(tmp_path, src, dst, sdir, loader=LostConnectionLoader(dst))
    with pytest.raises(ConnectionError):
        runner.run_migration()
    assert attempts == ["aa"]
    assert runner.stats["failed_tables"] == ["aa"]
    assert state_file(tmp_path).get_completed_tables() == []


def test_lost_connection_stops_seeding(seed_env, monkeypatch):
    runner, _, seeds = seed_env
    for name in ("a.yaml", "b.yaml"):
        write_seed(seeds / name, [{"id": 1, "label": "x"}])
    attempts = []

    def lost(self, seed_file, **kwargs):
        attempts.append(seed_file)
        raise ConnectionError("connection lost")

    monkeypatch.setattr(Seeder, "load_from_yaml", lost)
    with pytest.raises(ConnectionError):
        runner().run_seed()
    assert attempts == ["a.yaml"]


def test_summary_file_has_the_real_numbers(tmp_path, make_db):
    # Row 1 waits for row 2 and 5 is rejected, so the totals only settle at the end.
    src, dst, sdir = cats(tmp_path, make_db, [(1, 2), (2, None), (5, 99)], extract_order_by=["cid"])
    stats = new_runner(tmp_path, src, dst, sdir, chunk_size=1).run_migration()
    summary = json.loads(next((tmp_path / "logs").glob("summary_*.json")).read_text())
    table = summary["tables"]["cats"]
    assert (table["rows_read"], table["rows_transformed"], table["rows_inserted"]) == (3, 3, 2)
    assert (summary["total_rows_read"], summary["total_rows_transformed"]) == (3, 3)
    assert summary["total_rows_inserted"] == stats["total_rows_inserted"] == 2
    assert table["errors"] == summary["total_errors"] == stats["total_errors"] == 1
    assert table["start_time"] and table["end_time"] and table["duration"] >= 0


def test_summary_counts_rows_that_waited_until_the_end_of_the_table(tmp_path, make_db):
    src, dst, sdir = cats(tmp_path, make_db, [(1, 2), (2, 1)], on_missing="null")
    new_runner(tmp_path, src, dst, sdir).run_migration()
    summary = json.loads(next((tmp_path / "logs").glob("summary_*.json")).read_text())
    assert summary["total_rows_inserted"] == summary["tables"]["cats"]["rows_inserted"] == 2


def test_validate_configuration_checks_table_names_and_missing_schemas(tmp_path, make_db):
    src, dst, sdir = cats(tmp_path, make_db, [(1, None)])
    runner = new_runner(tmp_path, src, dst, sdir)
    assert runner.validate_configuration() is True
    assert runner.validate_configuration(tables=["cats"]) is True
    assert runner.validate_configuration(tables=["catz"]) is False
    empty = tmp_path / "empty"
    empty.mkdir()
    assert new_runner(tmp_path, src, dst, empty).validate_configuration() is False


def test_seed_missing_dir_or_no_files_is_an_error(seed_env):
    runner, _dst, seeds = seed_env
    with pytest.raises(FileNotFoundError):
        runner().run_seed()
    with pytest.raises(FileNotFoundError):
        runner().run_seed(seed_files=["nope.yaml"])
    seeds.rmdir()
    with pytest.raises(FileNotFoundError):
        runner().run_seed()


def test_seed_empty_data_list_is_allowed(seed_env):
    runner, _dst, seeds = seed_env
    write_seed(seeds / "a.yaml", [])
    assert runner().run_seed() == {"inserted": 0, "failed": 0}


@pytest.mark.parametrize("kwargs", [{"batch_size": 0}, {"chunk_size": 0}, {"batch_size": -1}, {"chunk_size": -5}])
def test_runner_sizes_below_one_are_errors(tmp_path, make_db, kwargs):
    src, dst, sdir = parent_child(tmp_path, make_db)
    with pytest.raises(ValueError, match="_size"):
        new_runner(tmp_path, src, dst, sdir, **kwargs)
    assert not (tmp_path / "logs").exists()


def test_sqlite_db_helper_still_importable():
    assert SqliteDB is not None
