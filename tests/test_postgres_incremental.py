"""Incremental loads against a real PostgreSQL: randomised and deterministic checks.

Skipped unless EASY_ETL_PG_TEST_HOST is set (same variables as
test_postgres_integration.py). Everything happens in temporary schemas.
EASY_ETL_INCR_SEEDS (default 2) sets how many random seeds each case runs, counting
from EASY_ETL_INCR_FIRST_SEED (default 0).

The random check changes the source between the pages of a run (inserts, updates
that move a value forward, backward, to an equal value, to and from NULL, deletes)
and runs the real MigrationRunner several times on one state folder. A change the
documented guarantee does not cover is "excused" in the model, precisely:

* between runs: a value moved BELOW the saved checkpoint;
* during a run: a non-NULL value moved to below the run's upper bound and at or
  before the position the run has already reached (or, in the NULL pass, below the
  upper bound at all).

Every other row must end up in the destination, exactly once for generated keys
(update strategy: with its latest content too).
"""

import os
import random
import uuid

import pytest
import yaml
from conftest import FakeConnections

import easy_etl_pg
from easy_etl_pg import MigrationRunner, PostgresDatabase

pytestmark = pytest.mark.skipif(
    not os.environ.get("EASY_ETL_PG_TEST_HOST"), reason="EASY_ETL_PG_TEST_HOST is not set"
)

# index -> SQL literal, strictly increasing in the column's own order
DOMAINS = {
    "timestamptz": ("timestamptz",
                    "'2024-03-30 12:00:00.123456+00'::timestamptz + {i} * interval '37.123457 seconds'"),
    "timestamp": ("timestamp", "'2024-10-27 01:30:00.5'::timestamp + {i} * interval '29 minutes 1 second'"),
    "date": ("date", "'0100-01-01 BC'::date + {i} * 100"),
    "bigint": ("bigint", "4000000000000000000::bigint + {i} * 7919"),
    "numeric": ("numeric", "({i}::numeric / 8) + 0.000"),
    "text": ("text", "'k' || lpad({i}::text, 4, '0')"),
    "uuid": ("uuid", "('00000000-0000-4000-8000-' || lpad(to_hex({i}), 12, '0'))::uuid"),
}


def connect(name: str = "") -> PostgresDatabase:
    db = PostgresDatabase({
        "host": os.environ["EASY_ETL_PG_TEST_HOST"],
        "port": int(os.environ.get("EASY_ETL_PG_TEST_PORT", "5432")),
        "name": os.environ["EASY_ETL_PG_TEST_DB"],
        "username": os.environ["EASY_ETL_PG_TEST_USER"],
        "password": os.environ["EASY_ETL_PG_TEST_PASSWORD"],
    })
    db.connect()
    return db


def seeds() -> list[int]:
    first = int(os.environ.get("EASY_ETL_INCR_FIRST_SEED", "0"))
    return list(range(first, first + int(os.environ.get("EASY_ETL_INCR_SEEDS", "2"))))


class World:
    """A source table, a destination table, a state folder and a model of the source."""

    def __init__(self, tmp_path, ctype, strategy, generated=False, chunk=3, batch=2):
        self.tmp_path = tmp_path
        self.ctype, self.strategy, self.generated = ctype, strategy, generated
        self.chunk, self.batch = chunk, batch
        self.sql_type, self.expr = DOMAINS[ctype]
        self.src, self.dst = connect(), connect()
        tag = uuid.uuid4().hex[:12]
        self.ss, self.ds = f"incr_s_{tag}", f"incr_d_{tag}"
        self.src.execute(f"CREATE SCHEMA {self.ss}")
        self.dst.execute(f"CREATE SCHEMA {self.ds}")
        self.src.execute(
            f"CREATE TABLE {self.ss}.items (id integer PRIMARY KEY, v {self.sql_type}, "
            "label text, note text)")
        key = "gid serial PRIMARY KEY, src_ref integer" if generated else "id integer PRIMARY KEY"
        self.dst.execute(
            f"CREATE TABLE {self.ds}.items ({key}, v {self.sql_type}, label text "
            "CHECK (label NOT LIKE 'fail%'))")
        self.model: dict[int, dict] = {}  # id -> idx, label, excused, ...
        self.log: list[str] = []  # what happened, for the failure message
        self.header = f"{ctype}/{strategy}/generated={generated}"
        self.checkpoint_idx = None  # model of the saved checkpoint
        self.write_schema()

    # ---- configuration ----
    def write_schema(self, extra=None):
        schemas = self.tmp_path / "schemas"
        schemas.mkdir(exist_ok=True)
        id_field = "src_ref" if self.generated else "id"
        schema = {
            "source_table": f"{self.ss}.items", "destination_table": f"{self.ds}.items",
            "primary_key": "id", "conflict_strategy": self.strategy,
            "incremental": {"enabled": True, "column": "v"},
            "mappings": [
                {"source_field": "id", "destination_field": id_field},
                {"source_field": "v", "destination_field": "v"},
                {"source_field": "label", "destination_field": "label"}],
            "validation": {"label": {"pattern": "^(?!bad)"}},
        }
        if self.generated:
            schema["destination_primary_key"] = "gid"
        schema.update(extra or {})
        (schemas / "items.yaml").write_text(yaml.safe_dump(schema))

    def runner(self):
        return MigrationRunner(
            FakeConnections(self.src, self.dst), schema_dir=str(self.tmp_path / "schemas"),
            log_dir=str(self.tmp_path / "logs"), state_dir=str(self.tmp_path / "state"),
            chunk_size=self.chunk, batch_size=self.batch)

    def close(self):
        for db, schema in ((self.src, self.ss), (self.dst, self.ds)):
            try:
                db.execute(f"DROP SCHEMA {schema} CASCADE")
            finally:
                db.engine.dispose()

    # ---- the source and its model ----
    def lit(self, idx):
        return "NULL" if idx is None else self.expr.format(i=idx)

    def put(self, rid, idx, label, new=False):
        """Insert or update a source row and record whether the change is covered."""
        old = self.model.get(rid)
        if old is None:
            self.src.execute(
                f"INSERT INTO {self.ss}.items (id, v, label, note) "
                f"VALUES (:id, {self.lit(idx)}, :l, '')", {"id": rid, "l": label})
        else:
            self.src.execute(
                f"UPDATE {self.ss}.items SET v = {self.lit(idx)}, label = :l WHERE id = :id",
                {"id": rid, "l": label})
        state = self.run_state
        excused = self.excused_for(rid, idx, in_run=False)
        self.model[rid] = {"idx": idx, "label": label, "excused": excused}
        if state is not None:  # which rule applies depends on how the run ends
            self.model[rid]["if_done"] = self.excused_for(rid, idx, in_run=True)
        self.log.append(
            f"row {rid} -> value {idx} {label}{' (excused)' if excused else ''}"
            + (f" during run, phase {state['phase']} cursor {state['cursor']} bound {state['ub']}"
               f"{' failing' if state['will_fail'] else ''}" if state else
               f" between runs, checkpoint {self.checkpoint_idx}"))

    def delete(self, rid):
        self.src.execute(f"DELETE FROM {self.ss}.items WHERE id = :id", {"id": rid})
        self.model.pop(rid, None)
        self.log.append(f"row {rid} deleted")

    def excused_for(self, rid, idx, in_run):
        """True when a row that now has value ``idx`` may legitimately never be seen.

        ``in_run`` is the rule if the run that is going on now ends successfully; otherwise
        its checkpoint does not move and only the saved checkpoint counts.
        """
        if idx is None:
            return False
        if self.checkpoint_idx is not None and idx < self.checkpoint_idx:
            return True  # below the saved checkpoint
        state = self.run_state
        if not in_run or state is None or idx >= state["ub"]:
            return False
        if state["phase"] == "B":
            return True  # the pass over the values is finished
        if not state.get("more", True):
            return True  # the pass over the values has read its last page
        return state["cursor"] is not None and (idx, rid) <= state["cursor"]

    def pick_idx(self, rng, current=None):
        """A value index: NULL, equal to the checkpoint or the current value, forward, backward."""
        top = max([m["idx"] for m in self.model.values() if m["idx"] is not None] + [5])
        base = self.checkpoint_idx if self.checkpoint_idx is not None else rng.randint(0, 5)
        choice = rng.random()
        if choice < 0.12:
            return None
        if choice < 0.30:
            return base
        if choice < 0.40 and current is not None:
            return current
        if choice < 0.55:
            return max(0, base - rng.randint(1, 4))
        return min(60, top + rng.randint(0, 6))

    def mutate(self, rng, allow_flags=True):
        """One random change of the source (an insert, update or delete)."""
        roll = rng.random()
        ids = sorted(self.model)
        self.counter = getattr(self, "counter", 0) + 1
        label = f"ok{self.counter}"
        if roll < 0.35 or not ids:
            rid = max(list(self.model) + [self.next_id]) + 1
            self.next_id = rid
            if allow_flags and rng.random() < 0.08:
                label = f"bad{self.counter}"
            self.put(rid, self.pick_idx(rng), label)
        elif roll < 0.85:
            rid = rng.choice(ids)
            current = self.model[rid]["idx"]
            if self.strategy == "insert":
                return
            self.put(rid, self.pick_idx(rng, current), label)
        else:
            self.delete(rng.choice(ids))

    next_id = 0
    run_state = None

    def flagged(self, m):
        return m["label"].startswith(("bad", "fail"))

    # ---- runs ----
    def is_page(self, query):
        return (
            f"LIMIT {self.chunk}" in query and "ORDER BY" in query and "AS etl_ub" not in query
            and self.ss in query and "pg_catalog" not in query and "pg_class" not in query
        )

    def will_fail(self):
        for m in self.model.values():
            if m["label"].startswith("fail") and (
                m["idx"] is None or self.checkpoint_idx is None or m["idx"] >= self.checkpoint_idx
            ):
                return True
        return False

    def run(self, rng=None, per_page=2, fail_batch=None, quiet=False):
        """One MigrationRunner run on the shared state folder, with changes between its pages."""
        indexes = [m["idx"] for m in self.model.values() if m["idx"] is not None]
        upper = max(indexes + ([self.checkpoint_idx] if self.checkpoint_idx is not None else []),
                    default=None)
        state = {"phase": "A", "cursor": None, "ub": upper, "more": True,
                 "will_fail": fail_batch is not None or self.will_fail()}
        self.run_state = state
        runner = self.runner()
        original = self.src.fetch

        def fetch(query, params=None):
            rows = original(query, params)
            if rng is not None and not quiet and self.is_page(query):
                state["phase"] = "B" if "IS NULL" in query else "A"
                # a short page is the last one: what arrives after it is not read by this pass
                state["more"] = len(rows) >= self.chunk
                if rows and state["phase"] == "A":
                    last = int(rows[-1]["id"])
                    if last in self.model and self.model[last]["idx"] is not None:
                        state["cursor"] = (self.model[last]["idx"], last)
                for _ in range(rng.randint(0, per_page)):
                    self.mutate(rng)
            return rows

        self.src.fetch = fetch
        if fail_batch is not None:
            real, count = runner.loader.load_batch, [0]

            def failing(*args, **kwargs):
                count[0] += 1
                if count[0] == fail_batch:
                    raise RuntimeError("injected load failure")
                return real(*args, **kwargs)

            runner.loader.load_batch = failing
        try:
            stats = runner.run_migration()
        finally:
            self.src.fetch = original
            self.run_state = None
        done = not stats["failed_tables"] and not stats["total_rows_failed"]
        self.log.append(f"RUN bound {upper} {'ok' if done else 'FAILED'} (checkpoint was "
                        f"{self.checkpoint_idx})")
        for m in self.model.values():
            if "if_done" in m:
                if done:
                    m["excused"] = m["if_done"]
                del m["if_done"]
        if done and upper is not None:
            self.checkpoint_idx = upper
        return stats

    # ---- the check ----
    def verify(self, allow_duplicates=False):
        if self.generated:
            rows = self.dst.fetch(
                f"SELECT src_ref AS id, count(*) AS n, min(label) AS label "
                f"FROM {self.ds}.items GROUP BY src_ref")
        else:
            rows = self.dst.fetch(f"SELECT id, 1 AS n, label FROM {self.ds}.items")
        loaded = {r["id"]: r for r in rows}
        problems = []
        if not allow_duplicates:
            problems += [f"row {i} loaded {r['n']} times" for i, r in loaded.items() if r["n"] > 1]
        for rid, m in sorted(self.model.items()):
            if m["excused"] or self.flagged(m):
                continue
            got = loaded.get(rid)
            if got is None:
                problems.append(f"row {rid} (value {m['idx']}) was never loaded "
                                f"(checkpoint {self.checkpoint_idx})")
            elif self.strategy == "update" and got["label"] != m["label"]:
                problems.append(f"row {rid} holds {got['label']}, the source has {m['label']}")
        assert not problems, (
            f"{self.header}: " + "; ".join(problems[:8])
            + chr(10) + chr(10).join(self.log[-60:]))

    def settle(self, rng):
        """Fix every rejected row, then run twice with the source at rest."""
        for rid, m in sorted(self.model.items()):
            if self.flagged(m):
                self.counter = getattr(self, "counter", 0) + 1
                self.put(rid, m["idx"], f"ok{self.counter}")
        for _ in range(2):
            stats = self.run(None)
            assert not stats["failed_tables"] and stats["total_rows_failed"] == 0, (
                f"{self.header}: a run at rest failed" + chr(10) + chr(10).join(self.log[-60:]))


def inject_fail(world, rng):
    """Between runs: a row the destination will refuse (its CHECK rejects the label)."""
    ids = sorted(world.model)
    if ids:
        rid = rng.choice(ids)
        world.counter = getattr(world, "counter", 0) + 1
        world.put(rid, world.model[rid]["idx"], f"fail{world.counter}")


def scenario(tmp_path, ctype, strategy, seed, generated=False):
    rng = random.Random(f"{ctype}/{strategy}/{generated}/{seed}")
    safe = strategy != "insert"  # a plain INSERT is not repeatable: no failures, no updates
    world = World(tmp_path, ctype, strategy, generated, chunk=rng.choice([1, 2, 3, 4]),
                  batch=rng.choice([1, 2, 3]))
    # every random choice comes from this seed: a failure replays exactly with the same seed
    world.header += f"/seed={seed} chunk={world.chunk} batch={world.batch}"
    try:
        for _ in range(rng.randint(8, 25)):
            world.mutate(rng)
        for _ in range(rng.randint(4, 8)):
            for _ in range(rng.randint(0, 5)):
                world.mutate(rng)
            if safe and rng.random() < 0.25:
                inject_fail(world, rng)
            fail_batch = rng.choice([1, 2, 3]) if safe and rng.random() < 0.2 else None
            world.run(rng, per_page=2, fail_batch=fail_batch)
        world.settle(rng)
        world.verify()
    finally:
        world.close()


@pytest.mark.parametrize("seed", seeds())
@pytest.mark.parametrize("strategy", ["ignore", "update", "insert"])
@pytest.mark.parametrize("ctype", sorted(DOMAINS))
def test_random_changes_between_pages_lose_no_covered_row(tmp_path, ctype, strategy, seed):
    scenario(tmp_path, ctype, strategy, seed)


@pytest.mark.parametrize("seed", seeds())
@pytest.mark.parametrize("strategy", ["ignore", "update"])
@pytest.mark.parametrize("ctype", ["timestamptz", "bigint", "text", "uuid"])
def test_random_changes_with_generated_destination_keys(tmp_path, ctype, strategy, seed):
    scenario(tmp_path, ctype, strategy, seed, generated=True)


# ---- a process killed partway through a generated-key load -----------------------

CHILD = """
import os, sys
from conftest import FakeConnections
from easy_etl_pg import MigrationRunner, PostgresDatabase
from easy_etl_pg.state.id_mapper import IDMapper

mode, nth, base, chunk, batch = sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
cfg = {"host": os.environ["EASY_ETL_PG_TEST_HOST"],
       "port": int(os.environ.get("EASY_ETL_PG_TEST_PORT", "5432")),
       "name": os.environ["EASY_ETL_PG_TEST_DB"], "username": os.environ["EASY_ETL_PG_TEST_USER"],
       "password": os.environ["EASY_ETL_PG_TEST_PASSWORD"]}
src, dst = PostgresDatabase(cfg), PostgresDatabase(cfg)
src.connect(); dst.connect()
runner = MigrationRunner(FakeConnections(src, dst), schema_dir=base + "/schemas",
                         log_dir=base + "/logs", state_dir=base + "/state",
                         chunk_size=chunk, batch_size=batch)
calls = [0]
real_journal = IDMapper.journal
real_load = runner.loader.load_batch

def journal(self, table, pairs):
    calls[0] += 1
    if mode == "before_journal" and calls[0] == nth:
        os._exit(9)  # the batch is committed, its journal line is not written
    real_journal(self, table, pairs)
    if mode == "after_journal" and calls[0] == nth:
        os._exit(9)  # the journal line is durable, nothing else is saved

def load(rows, schema, *a, **k):
    if mode == "before_commit" and calls[0] + 1 == nth:
        os._exit(9)
    return real_load(rows, schema, *a, **k)

IDMapper.journal = journal
runner.loader.load_batch = load
runner.run_migration()
os._exit(0)
"""


def kill_run(world, mode, nth):
    import subprocess
    import sys
    from pathlib import Path

    env = dict(os.environ, PYTHONPATH=os.pathsep.join(
        [str(Path(__file__).parent), str(Path(easy_etl_pg.__file__).parents[1]),
         os.environ.get("PYTHONPATH", "")]))
    done = subprocess.run(
        [sys.executable, "-c", CHILD, mode, str(nth), str(world.tmp_path), str(world.chunk),
         str(world.batch)], env=env, capture_output=True, text=True, timeout=120,
        check=False)
    assert done.returncode == 9, done.stdout[-500:] + done.stderr[-1500:]


@pytest.mark.parametrize("nth", [1, 2, 5])
@pytest.mark.parametrize("mode", ["before_commit", "before_journal", "after_journal"])
@pytest.mark.parametrize("strategy", ["ignore", "update"])
def test_kill_during_a_generated_key_load_never_loses_or_repeats_more_than_one_batch(
        tmp_path, strategy, mode, nth):
    world = World(tmp_path, "bigint", strategy, generated=True, chunk=4, batch=2)
    try:
        for rid in range(1, 11):
            world.put(rid, rid, f"ok{rid}")
        kill_run(world, mode, nth)
        stats = world.run(None)  # a new process: the journal and the database are all it has
        assert stats["total_rows_failed"] == 0
        counts = {r["id"]: r["n"] for r in world.dst.fetch(
            f"SELECT src_ref AS id, count(*) AS n FROM {world.ds}.items GROUP BY src_ref")}
        assert set(counts) == set(range(1, 11))  # nothing is lost
        repeated = sum(n - 1 for n in counts.values())
        if mode == "before_journal":
            assert repeated <= world.batch  # the documented gap: one committed batch twice
        else:
            assert repeated == 0
        world.run(None)  # and a further run changes nothing
        again = world.dst.fetch(f"SELECT count(*) AS n FROM {world.ds}.items")[0]["n"]
        assert again == 10 + repeated
    finally:
        world.close()


# ---- deterministic checks ---------------------------------------------------------

@pytest.mark.parametrize("ctype", sorted(DOMAINS))
def test_ties_larger_than_a_page_and_boundary_arrivals_on_every_type(tmp_path, ctype):
    world = World(tmp_path, ctype, "insert", chunk=2, batch=2)  # a plain INSERT: no repeats allowed
    try:
        for rid in range(1, 6):
            world.put(rid, 7, f"ok{rid}")  # five rows share one value: more than two pages
        assert world.run(None)["total_rows_failed"] == 0
        world.put(6, 7, "ok6")  # equal to the checkpoint, arrives after the run
        world.put(7, None, "ok7")  # NULL, arrives after the run
        assert world.run(None)["total_rows_failed"] == 0
        assert world.run(None)["total_rows_failed"] == 0
        world.verify()
        assert world.dst.fetch(f"SELECT count(*) AS n FROM {world.ds}.items")[0]["n"] == 7
    finally:
        world.close()


def test_probe_scenario_row_moved_between_pages_is_read(tmp_path):
    world = World(tmp_path, "timestamptz", "ignore", chunk=2, batch=2)
    try:
        for rid in range(1, 7):
            world.put(rid, rid, f"ok{rid}")
        original = world.src.fetch
        pages = []

        def fetch(query, params=None):
            rows = original(query, params)
            if world.is_page(query):
                pages.append(1)
                if len(pages) == 1:  # after the first page, row 1 moves to the end
                    world.src.execute(
                        f"UPDATE {world.ss}.items SET v = v + interval '400 days' WHERE id = 1")
            return rows

        world.src.fetch = fetch
        world.runner().run_migration()
        world.src.fetch = original
        ids = sorted(r["id"] for r in world.dst.fetch(f"SELECT id FROM {world.ds}.items"))
        assert ids == [1, 2, 3, 4, 5, 6]
    finally:
        world.close()


def test_table_without_a_primary_key_never_splits_a_group_or_repeats_rows(tmp_path):
    world = World(tmp_path, "bigint", "ignore", chunk=2, batch=2)
    try:
        world.src.execute(f"ALTER TABLE {world.ss}.items DROP CONSTRAINT items_pkey")
        world.write_schema(extra={"primary_key": None})
        schema = yaml.safe_load((tmp_path / "schemas" / "items.yaml").read_text())
        schema.pop("primary_key")
        (tmp_path / "schemas" / "items.yaml").write_text(yaml.safe_dump(schema))
        for rid in range(1, 6):
            world.src.execute(
                f"INSERT INTO {world.ss}.items (id, v, label) VALUES ({rid}, {world.lit(3)}, 'a')")
        world.src.execute(f"INSERT INTO {world.ss}.items (id, v, label) VALUES (9, NULL, 'n')")
        assert world.run(None)["total_rows_failed"] == 0
        world.src.execute(
            f"INSERT INTO {world.ss}.items (id, v, label) VALUES (6, {world.lit(3)}, 'late')")
        world.src.execute(f"INSERT INTO {world.ss}.items (id, v, label) VALUES (10, NULL, 'n2')")
        assert world.run(None)["total_rows_failed"] == 0
        ids = sorted(r["id"] for r in world.dst.fetch(f"SELECT id FROM {world.ds}.items"))
        assert ids == [1, 2, 3, 4, 5, 6, 9, 10]
    finally:
        world.close()
