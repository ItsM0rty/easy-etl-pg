"""Incremental reads: keyset paging, a fixed upper bound, boundary keys, ID journal.

Offline and deterministic (sqlite stands in for the servers). The randomised
checks against a real PostgreSQL are in test_postgres_incremental.py.
"""

import json

import pytest
from test_data_safety import make_events, state_of
from test_runner import make_runner

from easy_etl_pg.state.id_mapper import IDMapper
from easy_etl_pg.state.migration_state import MigrationState

ROWS = [(i, i * 10, f"e{i}") for i in range(1, 7)]


def dst_ids(dst):
    return sorted(r["id"] for r in dst.fetch("SELECT id FROM app_events"))


def after_page(src, number, action):
    """Run ``action`` once, right after the ``number``-th page query of the events table."""
    original = src.fetch
    seen = {"pages": 0}

    def fetch(query, params=None):
        result = original(query, params)
        if "FROM events" in query and "LIMIT 2" in query and "AS etl_ub" not in query:
            seen["pages"] += 1
            if seen["pages"] == number:
                action()
        return result

    src.fetch = fetch


def run(tmp_path, src, dst, schemas, **kwargs):
    return make_runner(tmp_path, src, dst, schemas, chunk_size=2, batch_size=2, **kwargs).run_migration()


def test_row_changed_between_pages_is_never_skipped(tmp_path, make_db):
    src, dst, schemas = make_events(tmp_path, make_db, ROWS)
    # After the first page (rows 1 and 2) row 1 moves to the end. OFFSET paging
    # used to shift the later pages and skip row 3 for good.
    after_page(src, 1, lambda: src.execute("UPDATE events SET seq = 999 WHERE event_id = 1"))
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6]
    assert stats["total_rows_failed"] == 0
    assert state_of(tmp_path).get_last_value("events", "seq") == 60  # the bound fixed at the start

    run(tmp_path, src, dst, schemas)  # the moved row is found by the next run
    assert state_of(tmp_path).get_last_value("events", "seq") == 999


def test_checkpoint_never_passes_rows_that_arrive_during_the_run(tmp_path, make_db):
    src, dst, schemas = make_events(tmp_path, make_db, ROWS)
    after_page(src, 1, lambda: src.execute("INSERT INTO events VALUES (7, 500, 'e7')"))
    run(tmp_path, src, dst, schemas)
    assert state_of(tmp_path).get_last_value("events", "seq") == 60
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6]
    run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6, 7]


@pytest.mark.parametrize("strategy", ["ignore", "update", "insert"])
def test_ties_larger_than_a_page_and_same_value_arrivals(tmp_path, make_db, strategy):
    rows = [(i, 10, f"t{i}") for i in range(1, 6)]
    src, dst, schemas = make_events(
        tmp_path, make_db, rows, extra={"conflict_strategy": strategy})
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5] and stats["total_rows_failed"] == 0

    # a row with the SAME value as the checkpoint arrives after the run
    src.execute("INSERT INTO events VALUES (6, 10, 't6')")
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6]
    # a plain INSERT would fail (key exists) if the rows already handled were read again
    assert stats["total_rows_failed"] == 0
    assert stats["tables"]["events"]["rows_read"] == (5 + 1 if strategy == "update" else 1)

    stats = run(tmp_path, src, dst, schemas)  # nothing new: nothing breaks, nothing duplicates
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6] and stats["total_rows_failed"] == 0


def test_update_strategy_rereads_rows_at_the_checkpoint(tmp_path, make_db):
    src, dst, schemas = make_events(
        tmp_path, make_db, ROWS, extra={"conflict_strategy": "update"})
    run(tmp_path, src, dst, schemas)
    src.execute("UPDATE events SET label = 'changed' WHERE event_id = 6")  # same seq
    run(tmp_path, src, dst, schemas)
    labels = {r["id"]: r["label"] for r in dst.fetch("SELECT id, label FROM app_events")}
    assert labels[6] == "changed" and labels[5] == "e5"


@pytest.mark.parametrize("strategy", ["ignore", "update", "insert"])
def test_null_rows_arriving_later_are_loaded_once(tmp_path, make_db, strategy):
    rows = [(1, 10, "a"), (2, 20, "b"), (3, None, "n3")]
    src, dst, schemas = make_events(
        tmp_path, make_db, rows, extra={"conflict_strategy": strategy})
    run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3]
    src.execute("INSERT INTO events VALUES (4, NULL, 'n4')")
    src.execute("INSERT INTO events VALUES (5, NULL, 'n5')")
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5] and stats["total_rows_failed"] == 0
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5] and stats["total_rows_failed"] == 0


def test_only_null_rows_are_remembered_between_runs(tmp_path, make_db):
    src, dst, schemas = make_events(
        tmp_path, make_db, [(1, None, "n1")], extra={"conflict_strategy": "insert"})
    run(tmp_path, src, dst, schemas)
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1] and stats["total_rows_failed"] == 0


def test_rejected_row_at_the_checkpoint_is_tried_again_after_it_is_fixed(tmp_path, make_db):
    extra = {"validation": {"label": {"pattern": "^e"}}}
    rows = [(1, 10, "e1"), (2, 20, "e2"), (3, 30, "BAD")]
    src, dst, schemas = make_events(tmp_path, make_db, rows, extra=extra)
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2] and stats["tables"]["events"]["errors"] == 1
    src.execute("UPDATE events SET label = 'e3' WHERE event_id = 3")
    run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3]


def test_failed_load_keeps_the_checkpoint_and_the_rerun_loads_the_rest(tmp_path, make_db):
    ddl = ("CREATE TABLE app_events (id INTEGER PRIMARY KEY, seq INTEGER, "
           "label TEXT CHECK (label <> 'bad'))")
    rows = [(1, 10, "a"), (2, 20, "bad"), (3, 30, "c")]
    src, dst, schemas = make_events(tmp_path, make_db, rows, dst_ddl=ddl)
    stats = run(tmp_path, src, dst, schemas)
    assert stats["total_rows_failed"] == 1 and dst_ids(dst) == [1, 3]
    assert state_of(tmp_path).get_last_value("events", "seq") is None
    src.execute("UPDATE events SET label = 'fixed' WHERE event_id = 2")
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3] and stats["total_rows_failed"] == 0


def test_unique_rule_does_not_reject_the_newer_version_of_a_row_read_twice(tmp_path, make_db):
    extra = {"validation": {"label": {"unique": True}}, "conflict_strategy": "update"}
    src, dst, schemas = make_events(tmp_path, make_db, ROWS, extra=extra)
    # row 1 is read on page 1, then moves ahead (still below the bound): read again
    after_page(src, 1, lambda: src.execute("UPDATE events SET seq = 55 WHERE event_id = 1"))
    stats = run(tmp_path, src, dst, schemas)
    assert stats["tables"]["events"]["errors"] == 0  # its own earlier value is not a duplicate
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6]


# ---- saved state: boundary keys, older state files -------------------------------

def test_state_written_before_boundary_keys_still_works(tmp_path):
    path = tmp_path / "ms.json"
    MigrationState(str(path)).update_progress("t", 1, last_value=7, incremental_column="c")
    saved = MigrationState(str(path)).get_incremental("t", "c", "id")
    assert saved["last_value"] == 7 and saved["known"] is False and saved["at_keys"] == set()
    # another column is not saved at all
    assert MigrationState(str(path)).get_incremental("t", "other", "id")["last_value"] is None


def test_boundary_keys_are_only_used_for_the_same_column_and_key(tmp_path):
    state = MigrationState(str(tmp_path / "ms.json"))
    state.save_incremental("t", 3, "c", "id", 7, {"1", "2"}, {"9"}, True)
    again = MigrationState(str(tmp_path / "ms.json"))
    ok = again.get_incremental("t", "c", "id")
    assert ok["known"] and ok["at_keys"] == {"1", "2"} and ok["null_keys"] == {"9"}
    for column, key in (("c", "other_key"), ("d", "id")):
        stale = again.get_incremental("t", column, key)
        assert not stale["known"] and not stale["at_keys"] and not stale["null_keys"]
    # a checkpoint saved without keys (old API) drops any keys saved before
    again.update_progress("t", 4, last_value=8, incremental_column="c")
    assert not again.get_incremental("t", "c", "id")["known"]


def test_older_state_does_not_duplicate_rows_with_a_plain_insert(tmp_path, make_db):
    src, dst, schemas = make_events(
        tmp_path, make_db, ROWS, extra={"conflict_strategy": "insert"})
    run(tmp_path, src, dst, schemas)
    # state as an older version wrote it: a checkpoint, no boundary keys
    state = state_of(tmp_path)
    state.update_progress("events", 6, last_value=60, incremental_column="seq")
    stats = run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6] and stats["total_rows_failed"] == 0


def test_older_state_reads_boundary_rows_again_with_a_key_and_ignore(tmp_path, make_db):
    src, dst, schemas = make_events(tmp_path, make_db, ROWS)
    run(tmp_path, src, dst, schemas)
    state_of(tmp_path).update_progress("events", 6, last_value=60, incremental_column="seq")
    src.execute("INSERT INTO events VALUES (7, 60, 'late')")  # same value as the checkpoint
    run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2, 3, 4, 5, 6, 7]


def test_changing_the_key_column_never_uses_old_keys(tmp_path, make_db):
    src, dst, schemas = make_events(tmp_path, make_db, ROWS)
    run(tmp_path, src, dst, schemas)
    data = json.loads((tmp_path / "state" / "migration_state.json").read_text())
    assert data["table_progress"]["events"]["boundary"]["primary_key"] == "event_id"
    assert data["table_progress"]["events"]["boundary"]["at_keys"] == ["6"]


# ---- ID journal -------------------------------------------------------------------

def test_journal_is_replayed_and_folded_into_the_main_file(tmp_path):
    path = str(tmp_path / "ids.json")
    m = IDMapper(path)
    m.store_mapping("t", 1, 10)
    m.journal("t", {1: 10})
    m.store_mapping("t", 2, 11)
    m.journal("t", {2: 11})
    m._close_journal()  # the process is gone
    again = IDMapper(path)  # a crash: the main file was never written
    assert again.get_destination_id("t", 1) == 10 and again.get_destination_id("t", 2) == 11
    again.save()
    assert not (tmp_path / "ids.json.journal").exists()
    assert IDMapper(path).get_all_mappings("t") == {"1": 10, "2": 11}


def test_journal_replay_is_idempotent_after_a_crash_between_save_and_delete(tmp_path):
    path = tmp_path / "ids.json"
    m = IDMapper(str(path))
    m.store_mapping("t", 1, 10)
    m.journal("t", {1: 10})
    journal = (tmp_path / "ids.json.journal").read_bytes()
    m.save()
    (tmp_path / "ids.json.journal").write_bytes(journal)  # the delete never happened
    assert IDMapper(str(path)).get_all_mappings("t") == {"1": 10}


def test_torn_last_journal_line_is_ignored_and_cut_before_the_next_append(tmp_path):
    path = str(tmp_path / "ids.json")
    m = IDMapper(path)
    m.journal("t", {1: 10})
    with open(tmp_path / "ids.json.journal", "ab") as f:
        f.write(b'{"t":"t","m":{"2":1')  # killed in the middle of a write
    again = IDMapper(path)
    assert again.get_all_mappings("t") == {"1": 10}
    again.journal("t", {3: 12})
    assert IDMapper(path).get_all_mappings("t") == {"1": 10, "3": 12}


@pytest.mark.parametrize("damage", [
    b'{"t":"t","m":{"1":10}}\nnot json\n{"t":"t","m":{"2":11}}\n',  # a middle line
    b'{"t":"t","m":{"1":10}}\nnot json\n',                          # complete last line
    b'{"t":"t","m":{"1":10}}\n{"x":1}\n',                           # wrong structure
])
def test_damaged_journal_raises_and_changes_nothing(tmp_path, damage):
    path = tmp_path / "ids.json"
    journal = tmp_path / "ids.json.journal"
    journal.write_bytes(damage)
    with pytest.raises(ValueError, match="ID mapping journal"):
        IDMapper(str(path))
    assert journal.read_bytes() == damage and not path.exists()


# ---- generated destination keys ---------------------------------------------------

GENERATED_DDL = "CREATE TABLE app_events (id INTEGER PRIMARY KEY AUTOINCREMENT, seq INTEGER, label TEXT)"
GENERATED_MAPPINGS = [
    {"source_field": "seq", "destination_field": "seq"},
    {"source_field": "label", "destination_field": "label"},
]


def generated(tmp_path, make_db, strategy, rows=ROWS):
    src, dst, schemas = make_events(
        tmp_path, make_db, rows, dst_ddl=GENERATED_DDL,
        extra={"conflict_strategy": strategy, "mappings": GENERATED_MAPPINGS})
    return src, dst, schemas


def labels(dst):
    return sorted(r["label"] for r in dst.fetch("SELECT label FROM app_events"))


BY_KEY = {"incremental": {"enabled": True, "column": "event_id"}}


@pytest.mark.parametrize("generated_ids", [False, True])
@pytest.mark.parametrize("strategy", ["insert", "ignore", "update"])
def test_primary_key_as_the_incremental_column(tmp_path, make_db, strategy, generated_ids):
    extra = dict(BY_KEY, conflict_strategy=strategy)
    if generated_ids:
        extra["mappings"] = GENERATED_MAPPINGS
    src, dst, schemas = make_events(
        tmp_path, make_db, ROWS, extra=extra, dst_ddl=GENERATED_DDL if generated_ids else None)
    for expected in (6, 6, 7, 7):
        if expected == 7 and dst.count("app_events") == 6:
            src.execute("INSERT INTO events VALUES (7, 70, 'e7')")
        stats = run(tmp_path, src, dst, schemas)
        assert stats["failed_tables"] == [] and stats["total_errors"] == 0
        assert labels(dst) == [f"e{i}" for i in range(1, expected + 1)]
        assert str(state_of(tmp_path).get_last_value("events", "event_id")) == str(expected)


def test_rejected_last_row_is_tried_again_when_the_key_is_the_incremental_column(tmp_path, make_db):
    extra = dict(BY_KEY, conflict_strategy="insert", validation={"label": {"required": True}})
    src, dst, schemas = make_events(tmp_path, make_db, [(1, 1, "e1"), (2, 2, None)], extra=extra)
    run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1]
    src.execute("UPDATE events SET label = 'e2' WHERE event_id = 2")
    run(tmp_path, src, dst, schemas)
    assert dst_ids(dst) == [1, 2]


@pytest.mark.parametrize("strategy", ["ignore", "update"])
def test_generated_keys_rerun_without_resume_creates_no_duplicates(tmp_path, make_db, strategy):
    src, dst, schemas = generated(tmp_path, make_db, strategy)
    run(tmp_path, src, dst, schemas)
    run(tmp_path, src, dst, schemas)
    src.execute("INSERT INTO events VALUES (7, 70, 'e7')")
    run(tmp_path, src, dst, schemas)
    assert labels(dst) == sorted(f"e{i}" for i in range(1, 8))


@pytest.mark.parametrize("strategy", ["ignore", "update"])
def test_generated_keys_survive_a_kill_after_the_journal_write(tmp_path, make_db, strategy,
                                                               monkeypatch):
    src, dst, schemas = generated(tmp_path, make_db, strategy)
    # a hard kill never reaches the cleanup that saves the main file
    monkeypatch.setattr(IDMapper, "save", lambda self: None)
    runner = make_runner(tmp_path, src, dst, schemas, chunk_size=2, batch_size=2)
    real = runner.loader.load_batch
    calls = []

    def dying(rows, schema, *a, **k):
        if len(calls) == 2:
            raise KeyboardInterrupt  # killed before the third batch
        calls.append(1)
        return real(rows, schema, *a, **k)

    runner.loader.load_batch = dying
    with pytest.raises(KeyboardInterrupt):
        runner.run_migration()
    assert len(labels(dst)) == 4
    monkeypatch.undo()
    run(tmp_path, src, dst, schemas)  # the journal tells which rows are already there
    assert labels(dst) == sorted(f"e{i}" for i in range(1, 7))


def test_a_kill_before_the_journal_write_duplicates_at_most_one_batch(tmp_path, make_db,
                                                                    monkeypatch):
    src, dst, schemas = generated(tmp_path, make_db, "ignore")
    monkeypatch.setattr(IDMapper, "save", lambda self: None)
    runner = make_runner(tmp_path, src, dst, schemas, chunk_size=2, batch_size=2)
    calls = []
    real_journal = IDMapper.journal

    def dying(self, table, pairs):
        if calls:
            raise KeyboardInterrupt  # the second batch is committed, its journal line is not
        calls.append(1)
        real_journal(self, table, pairs)

    monkeypatch.setattr(IDMapper, "journal", dying)
    with pytest.raises(KeyboardInterrupt):
        runner.run_migration()
    monkeypatch.undo()
    run(tmp_path, src, dst, schemas)
    found = labels(dst)
    assert set(found) == {f"e{i}" for i in range(1, 7)}  # nothing is lost
    assert len(found) - 6 <= 2  # the documented gap: at most one batch twice


# ---- a source row read twice in one run (generated keys) -----------------------------

def rows_by_label(dst):
    return sorted((r["label"], r["seq"]) for r in dst.fetch("SELECT label, seq FROM app_events"))


@pytest.mark.parametrize("strategy", ["ignore", "update"])
def test_row_read_twice_in_different_batches_makes_one_row_and_update_keeps_the_last(
        tmp_path, make_db, strategy):
    src, dst, schemas = generated(tmp_path, make_db, strategy)
    # row 1 is read and loaded on page 1, then changes and moves ahead: read again on a later page
    after_page(src, 1, lambda: src.execute(
        "UPDATE events SET seq = 55, label = 'newer' WHERE event_id = 1"))
    stats = run(tmp_path, src, dst, schemas)
    assert stats["total_rows_failed"] == 0
    found = rows_by_label(dst)
    assert len(found) == 6  # never a second destination row for the same source row
    labels_found = [label for label, _ in found]
    if strategy == "update":
        assert "newer" in labels_found and "e1" not in labels_found  # the last version wins
    else:
        assert "e1" in labels_found  # ignore never changes a row that exists


def test_row_whose_first_read_failed_is_loaded_once_by_the_second_read(tmp_path, make_db):
    ddl = ("CREATE TABLE app_events (id INTEGER PRIMARY KEY AUTOINCREMENT, seq INTEGER, "
           "label TEXT CHECK (label <> 'bad'))")
    rows = [(i, i * 10, "bad" if i == 1 else f"e{i}") for i in range(1, 7)]
    src, dst, schemas = make_events(
        tmp_path, make_db, rows, dst_ddl=ddl,
        extra={"conflict_strategy": "update", "mappings": GENERATED_MAPPINGS})
    after_page(src, 1, lambda: src.execute(
        "UPDATE events SET seq = 55, label = 'fixed' WHERE event_id = 1"))
    stats = run(tmp_path, src, dst, schemas)
    assert stats["total_rows_failed"] == 1  # the first read, which the database refused
    assert sorted(label for label, _ in rows_by_label(dst)) == ["e2", "e3", "e4", "e5", "e6", "fixed"]
    run(tmp_path, src, dst, schemas)  # the rerun adds nothing and repeats nothing
    assert len(rows_by_label(dst)) == 6
