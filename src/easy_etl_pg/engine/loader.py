"""Bulk loading into the destination database.

Security note: table and column names are interpolated into SQL text; they
must come from trusted schema files only. Row values are never logged.
"""

import contextlib
import logging
import time
import uuid
from collections.abc import Callable
from typing import Any

from ..database.base import (
    describe_error,
    is_fatal_db_error,
    validate_batch_size,
    validate_conflict_columns,
    validate_strategy,
)
from ..database.identifiers import AmbiguousNameError, check_distinct_columns, match_column

# Largest number of bound parameters used by one key lookup query.
_LOOKUP_PARAMS = 900
# Largest number of UNION ALL branches in one key lookup query.
_LOOKUP_BRANCHES = 200


class _Canon:
    """Compares configured column names by the real column they stand for.

    ``real`` is the destination's real column names (None when unknown: then a
    name stands for itself). A row key that is a different spelling of a
    configured name (Name and name) is the same column. Two spellings of one
    column in the batch, or an ambiguous name, raise AmbiguousNameError.
    """

    def __init__(self, real: dict | None, table: str, names):
        self.real = real
        self._of: dict[str, str] = {}
        if real:
            where = f" of table {table}"
            names = list(dict.fromkeys(names))
            for name in names:
                hit = match_column(name, real, where)
                self._of[name] = hit if hit is not None else name

    def of(self, name: str) -> str:
        return self._of.get(name, name)

    def check_rows(self, rows: list[dict], table: str) -> None:
        if self.real:
            keys = dict.fromkeys(k for row in rows for k in row)
            check_distinct_columns(keys, self.real, f" of table {table}")

    def get(self, row: dict, name: str) -> Any:
        """The row's value for the column ``name`` stands for (None if it has none)."""
        if name in row:
            return row[name]
        if not self._of:
            return None
        target = self.of(name)
        for key, value in row.items():
            if self.of(key) == target:
                return value
        return None

    def without(self, row: dict, name: str) -> dict:
        """A copy of ``row`` without the column ``name`` stands for."""
        target = self.of(name)
        return {k: v for k, v in row.items() if self.of(k) != target}


def _identity(row: dict, columns: list[str], canon: "_Canon", fallback: Any):
    """Exact (type, value) identity of a row's conflict key, or None if incomplete.

    Two keys with the same identity are the same key for any database. Keys
    that differ here may still be equal there ('2020-01-02' and a date, 5 and
    '5', 'ab' and 'ab   ' in a char(5) column): only the database can say.
    """
    values = [canon.get(row, c) for c in columns]
    if any(v is None for v in values):
        return None
    identity = tuple((type(v), v) for v in values)
    try:
        hash(identity)
    except TypeError:
        return ("unhashable", fallback)
    return identity


def _provably_distinct(values: list) -> bool:
    """True when different identities certainly mean different keys (integers, UUIDs)."""
    return all(
        (isinstance(v, int) and not isinstance(v, bool)) or isinstance(v, uuid.UUID)
        for v in values
    )


class _NeedRowByRow(Exception):
    """Internal: this batch must be written one row at a time (not an error)."""


class Loader:
    """
    Performs bulk insertion into the destination database.
    Supports: batch processing, streaming, transaction management,
    conflict handling, and progress tracking.
    """

    def __init__(
        self,
        destination_db,
        batch_size: int = 1000,
        stream_threshold: int = 10000,
        on_progress: Callable | None = None
    ):
        self.destination = destination_db
        self.batch_size = validate_batch_size(batch_size)
        self.stream_threshold = stream_threshold
        self.on_progress = on_progress
        self.logger = logging.getLogger(__name__)

        # Statistics
        self.total_inserted = 0
        self.total_failed = 0
        self.total_skipped = 0
        self.batch_times = []

    # ------------------------------------------------------------------
    # public API
    # ------------------------------------------------------------------

    def load_batch(
        self,
        rows: list[dict[str, Any]],
        schema: dict,
        table: str | None = None,
        known_ids: list | None = None,
    ) -> dict[str, Any]:
        """
        Load a batch of rows into the destination table.

        Returns ``inserted``, ``failed``, ``skipped`` (they add up to
        ``len(rows)``) and ``destination_ids``: a list aligned with ``rows``
        holding the destination primary key of each row's actual destination
        row, or None for a row that failed or whose key cannot be determined.

        ``skipped`` rows are those the ``ignore`` strategy (or an update with
        no columns to update) left alone because a row with the same conflict
        key already existed. A batch is written in one transaction; if it
        fails the rows are retried one by one so a bad row only fails itself.
        Errors that mean the database is gone (see ``is_fatal_db_error``) are
        re-raised at once instead. A configuration error in a column or table
        name (AmbiguousNameError) is raised before anything is written.

        Rows without a destination key (the database generates it) whose
        conflict columns are just that key get their key from INSERT ...
        RETURNING, one statement per row in the batch's transaction, so each
        returned key certainly belongs to its row. ``known_ids`` (None, or a
        list aligned with ``rows``) holds the key saved by an earlier run for
        the SOURCE row; for exactly those rows it makes ``ignore`` skip a row
        that still exists and ``update`` update it in place (counted as
        inserted); otherwise a new row is inserted. It is ignored for every
        other row and for ``insert``. A row the database suppressed (a trigger
        returned NULL) counts as skipped and has no id.
        """
        strategy = validate_strategy(schema.get("conflict_strategy", "ignore"))
        key = schema.get("destination_primary_key") or "id"
        conflict = validate_conflict_columns(schema.get("conflict_columns")) or [key]

        if not rows:
            self.logger.warning("No rows to load")
            return {"inserted": 0, "failed": 0, "skipped": 0, "destination_ids": []}

        table = table or schema.get("destination_table")
        if not table:
            raise ValueError("Destination table not specified")
        if known_ids is not None and len(known_ids) != len(rows):
            raise ValueError("known_ids must have exactly one entry per row")

        self.logger.info(f"Loading {len(rows)} rows into {table}")
        start_time = time.time()

        with self._catalog():
            real = self._real_columns(table)
            canon = _Canon(real, table, [*conflict, key, *(k for row in rows for k in row)])
            canon.check_rows(rows, table)
            generated = self._generated_rows(rows, strategy, conflict, key, canon, real)
            inserted, failed, skipped, ids = self._load(
                table, rows, strategy, conflict, key, canon, generated, known_ids
            )

        elapsed = time.time() - start_time
        self.batch_times.append(elapsed)
        self.logger.info(
            f"Loaded {inserted} rows into {table} in {elapsed:.2f}s "
            f"({skipped} skipped, {failed} failed)"
        )
        return {
            "inserted": inserted,
            "failed": failed,
            "skipped": skipped,
            "destination_ids": ids,
        }

    def load_stream(
        self,
        row_generator,
        schema: dict,
        table: str | None = None,
        known_ids=None,
    ) -> dict[str, Any]:
        """
        Load data from a generator/stream (for large datasets).
        Process in batches to manage memory. Returns the summed counts and the
        concatenated ``destination_ids``. ``known_ids`` (optional) is an
        iterable aligned with the rows, used as in ``load_batch``.
        """
        if not row_generator:
            return {"inserted": 0, "failed": 0, "skipped": 0, "destination_ids": []}

        table = table or schema.get("destination_table")
        if not table:
            raise ValueError("Destination table not specified")

        stats: dict[str, Any] = {"inserted": 0, "failed": 0, "skipped": 0, "destination_ids": []}
        known_iter = iter(known_ids) if known_ids is not None else None
        done = object()

        def flush(batch, known):
            result = self.load_batch(batch, schema, table, known)
            for name in ("inserted", "failed", "skipped"):
                stats[name] += result[name]
            stats["destination_ids"].extend(result["destination_ids"])

        batch: list[dict[str, Any]] = []
        known: list = []
        for row in row_generator:
            batch.append(row)
            if known_iter is not None:
                entry = next(known_iter, done)
                if entry is done:
                    raise ValueError("known_ids has fewer entries than there are rows")
                known.append(entry)
            if len(batch) >= self.batch_size:
                flush(batch, known if known_iter is not None else None)
                batch, known = [], []
        if batch:
            flush(batch, known if known_iter is not None else None)
        if known_iter is not None and next(known_iter, done) is not done:
            raise ValueError("known_ids has more entries than there are rows")
        return stats

    def get_statistics(self) -> dict:
        """Get loader statistics."""
        if not self.batch_times:
            return {
                "total_inserted": self.total_inserted or 0,
                "total_failed": self.total_failed or 0,
                "total_skipped": self.total_skipped or 0,
                "batches_processed": 0,
                "avg_batch_time": 0,
                "avg_speed_rows_per_sec": 0,
                "total_time": 0
            }

        avg_time = sum(self.batch_times) / len(self.batch_times)
        avg_speed = self.total_inserted / sum(self.batch_times) if sum(self.batch_times) > 0 else 0

        return {
            "total_inserted": self.total_inserted or 0,
            "total_failed": self.total_failed or 0,
            "total_skipped": self.total_skipped or 0,
            "batches_processed": len(self.batch_times),
            "avg_batch_time": avg_time,
            "avg_speed_rows_per_sec": avg_speed,
            "total_time": sum(self.batch_times)
        }

    def reset_statistics(self):
        """Reset loader statistics."""
        self.total_inserted = 0
        self.total_failed = 0
        self.total_skipped = 0
        self.batch_times = []

    # ------------------------------------------------------------------
    # catalogue helpers
    # ------------------------------------------------------------------

    def _catalog(self):
        """Reuse catalogue lookups for the length of one batch (and its fallback)."""
        scope = getattr(self.destination, "catalog_scope", None)
        return scope() if callable(scope) else contextlib.nullcontext()

    def _real_columns(self, table: str) -> dict | None:
        names = getattr(self.destination, "column_names", None)
        if not callable(names):
            return None
        try:
            return names(table) or None
        except AmbiguousNameError:
            raise
        except Exception as e:
            if is_fatal_db_error(e):
                raise
            self.logger.debug("Column lookup for %s failed: %s", table, describe_error(e))
            return None

    def _generated_rows(
        self, rows: list[dict], strategy: str, conflict: list[str], key: str, canon: _Canon,
        real: dict | None,
    ) -> list[bool]:
        """Which rows get their key from the database (written with RETURNING).

        A row qualifies when it has no key value and nothing else identifies
        it: the conflict columns are just the key (any conflict columns for the
        plain ``insert`` strategy, which has none). Needs a destination that
        can return keys, and a key column that exists.
        """
        none = [False] * len(rows)
        if strategy == "replace" or not callable(getattr(self.destination, "insert_returning", None)):
            return none
        if strategy != "insert" and [canon.of(c) for c in conflict] != [canon.of(key)]:
            return none
        if real is not None and canon.of(key) not in real:
            return none
        return [canon.get(row, key) is None for row in rows]

    # ------------------------------------------------------------------
    # writing
    # ------------------------------------------------------------------

    @staticmethod
    def _count(statuses: list) -> tuple[int, int, int]:
        """(inserted, failed, skipped) of the rows that have a status so far."""
        return (
            sum(1 for s in statuses if s == "inserted"),
            sum(1 for s in statuses if s == "failed"),
            sum(1 for s in statuses if s == "skipped"),
        )

    def _tally(self, inserted: int, failed: int, skipped: int) -> None:
        """Add finished rows to the running totals."""
        self.total_inserted += inserted
        self.total_failed += failed
        self.total_skipped += skipped

    def _load(
        self, table, rows, strategy, conflict, key, canon, generated, known
    ) -> tuple[int, int, int, list]:
        """Write the batch. Returns (inserted, failed, skipped, destination_ids)."""
        count = len(rows)
        gen_idx = [i for i in range(count) if generated[i]]
        keyed_idx = [i for i in range(count) if not generated[i]]
        keyed_rows = [rows[i] for i in keyed_idx]
        gen_rows = [rows[i] for i in gen_idx]
        gen_known = [known[i] for i in gen_idx] if known is not None else None
        gen_ids: list = [None] * count

        try:
            if gen_idx:
                with self.destination.transaction() as tx:
                    k_statuses, k_inserted, k_skipped = (
                        self._write_whole_batch(table, keyed_rows, strategy, conflict, canon, tx)
                        if keyed_rows else ([], 0, 0)
                    )
                    results = self._write_generated(
                        table, gen_rows, gen_known, strategy, key, canon, tx
                    )
            else:
                k_statuses, k_inserted, k_skipped = self._write_whole_batch(
                    table, rows, strategy, conflict, canon, None
                )
                results = []
            statuses = [None] * count
            for pos, i in enumerate(keyed_idx):
                statuses[i] = k_statuses[pos]
            for pos, i in enumerate(gen_idx):
                statuses[i], gen_ids[i] = results[pos]
            g_inserted = sum(1 for status, _ in results if status == "inserted")
            g_skipped = sum(1 for status, _ in results if status == "skipped")
            inserted, failed, skipped = k_inserted + g_inserted, 0, k_skipped + g_skipped
            self._tally(inserted, failed, skipped)
        except Exception as e:
            if isinstance(e, AmbiguousNameError):
                raise
            if not isinstance(e, _NeedRowByRow):
                self.logger.error("Batch insert failed for %s: %s", table, describe_error(e))
                if is_fatal_db_error(e):
                    raise
            statuses = [None] * count
            gen_ids = [None] * count
            try:
                self._write_rows_one_by_one(
                    table, rows, strategy, conflict, statuses, canon,
                    generated, known, key, gen_ids,
                )
            finally:
                self._tally(*self._count(statuses))
            inserted, failed, skipped = self._count(statuses)

        ids: list = [None] * count
        if keyed_idx:
            keyed_ids = self._destination_ids(
                table, keyed_rows, [statuses[i] for i in keyed_idx], strategy, conflict, key, canon
            )
            for pos, i in enumerate(keyed_idx):
                ids[i] = keyed_ids[pos]
        for i in gen_idx:
            ids[i] = gen_ids[i]
        return inserted, failed, skipped, ids

    @staticmethod
    def _update_columns(rows: list[dict], conflict: list[str], canon: _Canon | None = None) -> list[str]:
        """Non-conflict columns used by any of ``rows``, in first-seen order."""
        canon = canon or _Canon(None, "", ())
        skip = {canon.of(c) for c in conflict}
        columns: dict[str, str] = {}
        for row in rows:
            for col in row:
                columns.setdefault(canon.of(col), col)
        return [col for name, col in columns.items() if name not in skip]

    def _write_whole_batch(
        self, table: str, rows: list[dict], strategy: str, conflict: list[str],
        canon: _Canon, conn=None,
    ) -> tuple[list[str], int, int]:
        """Write all rows in one call. Returns (statuses, inserted, skipped).

        Statuses: ``inserted`` (written), ``skipped`` (left alone) and
        ``maybe`` (some rows were left alone but which ones is not known: only
        how many, from the database's own row count). With ``conn`` the
        statements join the caller's transaction.
        """
        kw = {} if conn is None else {"conn": conn}
        count = len(rows)
        if strategy == "replace":
            self._replace_batch(table, rows, conflict)
            return ["inserted"] * count, count, 0
        if strategy == "insert":
            self.destination.bulk_insert(table, rows, **kw)
            return ["inserted"] * count, count, 0
        if strategy == "ignore":
            written = self.destination.bulk_insert(
                table, rows, conflict_columns=conflict, ignore=True, **kw
            )
            return self._statuses_from_count(count, written)

        # update: a row that has nothing but conflict columns is a DO NOTHING
        skip = {canon.of(c) for c in conflict}
        update_columns = self._update_columns(rows, conflict, canon)
        has_update = [any(canon.of(c) not in skip for c in row) for row in rows]
        if all(has_update):
            self.destination.bulk_insert(
                table, rows, conflict_columns=conflict, update_columns=update_columns, **kw
            )
            return ["inserted"] * count, count, 0
        if not any(has_update):
            written = self.destination.bulk_insert(
                table, rows, conflict_columns=conflict, update_columns=[], **kw
            )
            return self._statuses_from_count(count, written)
        # Mixed: exact per-row counts are needed, so write row by row.
        raise _NeedRowByRow

    @staticmethod
    def _statuses_from_count(count: int, written: int) -> tuple[list[str], int, int]:
        written = max(0, min(int(written), count))
        if written == count:
            return ["inserted"] * count, count, 0
        if written == 0:
            return ["skipped"] * count, 0, count
        return ["maybe"] * count, written, count - written

    def _write_rows_one_by_one(
        self, table: str, rows: list[dict], strategy: str, conflict: list[str], statuses: list,
        canon: _Canon, generated: list[bool], known: list | None, key: str, gen_ids: list,
    ) -> None:
        """Retry each row alone. Fills ``statuses`` as it goes (rows not reached stay None)."""
        skip = {canon.of(c) for c in conflict}
        # Known id -> the key its row really has, once written here, so a later
        # row with the same known id uses that row instead of adding another.
        written_ids: dict[str, Any] = {}
        for idx, row in enumerate(rows):
            try:
                if generated[idx]:
                    known_id = known[idx] if known is not None else None
                    if known_id is not None:
                        known_id = written_ids.get(str(known_id), known_id)
                    with self.destination.transaction() as tx:
                        status, new_id = self._write_generated(
                            table, [row], [known_id] if known is not None else None,
                            strategy, key, canon, tx,
                        )[0]
                    statuses[idx], gen_ids[idx] = status, new_id
                    if known_id is not None and new_id is not None:
                        written_ids[str(known[idx])] = new_id
                elif strategy == "replace":
                    self._replace_batch(table, [row], conflict)
                    statuses[idx] = "inserted"
                elif strategy == "insert":
                    self.destination.bulk_insert(table, [row])
                    statuses[idx] = "inserted"
                elif strategy == "ignore":
                    written = self.destination.bulk_insert(
                        table, [row], conflict_columns=conflict, ignore=True
                    )
                    statuses[idx] = "inserted" if written >= 1 else "skipped"
                else:
                    update_columns = [c for c in row if canon.of(c) not in skip]
                    written = self.destination.bulk_insert(
                        table, [row], conflict_columns=conflict, update_columns=update_columns
                    )
                    # With nothing to update this is a DO NOTHING with a real count.
                    statuses[idx] = "inserted" if (update_columns or written >= 1) else "skipped"
            except Exception as row_error:
                if isinstance(row_error, AmbiguousNameError):
                    raise
                if is_fatal_db_error(row_error):
                    self.logger.error(
                        "Stopping: database error while inserting into %s: %s",
                        table, describe_error(row_error)
                    )
                    raise
                self.logger.warning(
                    "Failed to insert row %d into %s: %s", idx, table, describe_error(row_error)
                )
                statuses[idx] = "failed"

    def _write_generated(
        self, table: str, rows: list[dict], known: list | None, strategy: str, key: str,
        canon: _Canon, conn,
    ) -> list[tuple[str, Any]]:
        """Write rows without a key, inside the transaction ``conn``.

        Returns one ``(status, destination key)`` per row. The key of a new row
        comes from INSERT ... RETURNING, one statement per row. For ``ignore``
        and ``update`` a row with a known id whose destination row still exists
        is skipped or updated in place; the existing rows are locked until the
        transaction ends, so a concurrent DELETE cannot slip in between the
        check and the write, and an update that finds no row inserts instead.
        Rows sharing a known id never create a second row.
        """
        count = len(rows)
        clean = [canon.without(row, key) for row in rows]
        use_known = known is not None and strategy in ("ignore", "update")
        existing: dict[str, Any] = {}
        if use_known:
            distinct: dict[str, Any] = {}
            for value in known:
                if value is not None:
                    distinct.setdefault(str(value), value)
            if distinct:
                lock = "share" if strategy == "ignore" else "update"
                texts = list(distinct)
                found = self.destination.existing_ids(
                    table, key, [distinct[t] for t in texts], lock, conn
                )
                existing = {t: f for t, f in zip(texts, found) if f is not None}

        # Which rows insert, and which refer to an existing (or earlier inserted) row.
        out: list = [None] * count
        first_insert: dict[str, int] = {}
        to_insert: list[int] = []
        refers: list[tuple[int, str]] = []
        for i in range(count):
            label = str(known[i]) if use_known and known[i] is not None else None
            if label is not None and (label in existing or label in first_insert):
                refers.append((i, label))
            else:
                to_insert.append(i)
                if label is not None:
                    first_insert[label] = i

        if to_insert:
            new_ids = self.destination.insert_returning(
                table, [clean[i] for i in to_insert], key, conn
            )
            for i, new in zip(to_insert, new_ids):
                out[i] = ("inserted", new) if new is not None else ("skipped", None)
                label = str(known[i]) if use_known and known[i] is not None else None
                if new is not None and label is not None:
                    existing[label] = new

        for i, label in refers:
            target = existing.get(label)
            if target is None:  # its first row was suppressed by the database
                out[i] = ("skipped", None)
            elif strategy == "ignore" or not clean[i]:
                out[i] = ("skipped", target)
            else:
                got = self.destination.update_by_key(table, clean[i], key, target, conn)
                if got is None:  # the row is gone: never turn a lost update into a skip
                    new = self.destination.insert_returning(table, [clean[i]], key, conn)[0]
                    out[i] = ("inserted", new) if new is not None else ("skipped", None)
                    if new is not None:
                        existing[label] = new
                else:
                    out[i] = ("inserted", got)
        return out

    def _replace_batch(
        self,
        table: str,
        rows: list[dict[str, Any]],
        conflict_columns: list[str]
    ) -> int:
        """
        REPLACE - delete existing and insert new, in ONE transaction.
        Raises (after rolling back) if the keys are incomplete or any
        statement fails, so the old rows are never lost.
        """
        if not rows:
            return 0
        return self.destination.replace_rows(table, rows, conflict_columns)

    # ------------------------------------------------------------------
    # destination ids
    # ------------------------------------------------------------------

    def _destination_ids(
        self,
        table: str,
        rows: list[dict],
        statuses: list,
        strategy: str,
        conflict: list[str],
        key: str,
        canon: _Canon,
    ) -> list:
        """Primary key of each row's real destination row (None if unknown).

        A row's own key is used when it is certainly right. Otherwise the
        database finds the row by its conflict columns, after the write, in
        batched queries (see ``_lookup_ids``). Cost: none when the conflict
        columns are just the key, and none for inserts that are certain; one
        query per 200 distinct keys otherwise. For update and replace with
        conflict columns other than the key, one such lookup per batch is
        needed unless all keys are integers or UUIDs (then equal keys are
        found in Python by exact value).
        """
        ids: list = [None] * len(rows)
        ignore_like = strategy == "ignore" or (
            strategy == "update" and not self._has_update_columns(rows, conflict, canon)
        )
        same_as_key = [canon.of(c) for c in conflict] == [canon.of(key)]
        lookup: list[int] = []
        for i, row in enumerate(rows):
            status = statuses[i]
            if status == "failed":
                continue
            own = canon.get(row, key)
            if same_as_key:
                ids[i] = own
                continue
            complete = _identity(row, conflict, canon, i) is not None
            if ignore_like and status in ("skipped", "maybe") and complete:
                lookup.append(i)  # the row may belong to another, existing row
            elif own is not None:
                ids[i] = own
            elif strategy != "insert" and complete:
                lookup.append(i)  # generated key: ask the database
        if strategy in ("update", "replace") and not ignore_like and not same_as_key:
            self._settle_duplicates(rows, statuses, conflict, ids, lookup, canon)
        if lookup:
            found = self._lookup_ids(table, rows, lookup, conflict, key, canon)
            for i in lookup:
                ids[i] = found.get(i)
        return ids

    @staticmethod
    def _has_update_columns(rows: list[dict], conflict: list[str], canon: _Canon) -> bool:
        skip = {canon.of(c) for c in conflict}
        return any(canon.of(c) not in skip for row in rows for c in row)

    @staticmethod
    def _settle_duplicates(rows, statuses, conflict, ids, lookup, canon) -> None:
        """Rows that share a conflict key end up as one row.

        With two or more complete keys that are not provably different, every
        such row is looked up after the write (its earlier own key may no
        longer exist). With provably different keys, only rows with an
        identical (type, value) key can be duplicates: they share the last id.
        """
        identities = {}
        for i, row in enumerate(rows):
            if statuses[i] != "failed":
                identity = _identity(row, conflict, canon, i)
                if identity is not None:
                    identities[i] = identity
        if len(identities) < 2:
            return
        if _provably_distinct([v for ident in identities.values() for _, v in ident]):
            last = {ident: i for i, ident in identities.items()}
            for i, ident in identities.items():
                if ids[i] is not None and ids[last[ident]] is not None:
                    ids[i] = ids[last[ident]]
            return
        wanted = set(lookup)
        for i in identities:
            ids[i] = None
            if i not in wanted:
                lookup.append(i)

    def _lookup_ids(
        self, table: str, rows: list[dict], indexes: list[int], conflict: list[str], key: str,
        canon: _Canon,
    ) -> dict[int, Any]:
        """Row index -> destination primary key, matched by the database.

        Each distinct (type, value) key gets an ordinal made here, and one
        ``SELECT <ordinal>, <key> FROM t WHERE c1 = <value> AND c2 = <value>``
        branch; branches are joined with UNION ALL (at most ``_LOOKUP_BRANCHES``
        and ``_LOOKUP_PARAMS`` bound values per query). Results are matched to
        their input by ordinal only. Table and column names come from
        ``table_sql`` and ``column_sql`` and values are bound as p0, p1, ...
        On PostgreSQL every value is cast to the column's exact type (modifier
        included) so rounding, padding and text-to-date conversion work as in
        an INSERT. A key that cannot be converted is retried alone and gives
        None if it still fails.
        """
        ordinals: dict = {}
        distinct: list[list] = []
        mapping: dict[int, int] = {}
        for i in indexes:
            identity = _identity(rows[i], conflict, canon, i)
            if identity not in ordinals:
                ordinals[identity] = len(distinct)
                distinct.append([canon.get(rows[i], c) for c in conflict])
            mapping[i] = ordinals[identity]

        casts = getattr(self.destination, "column_cast_types", None)
        types = None
        if callable(casts):
            try:
                types = casts(table)
            except Exception as e:
                if is_fatal_db_error(e):
                    raise
        types = types or {}
        width = len(conflict)
        table_ref = self._sql_name("table_sql", table)
        key_ref = self._sql_name("column_sql", table, key)
        column_refs = {c: self._sql_name("column_sql", table, c) for c in conflict}

        def branch(n: int, values: list, params: dict) -> str:
            tests = []
            for column, value in zip(conflict, values):
                name = f"p{len(params)}"
                params[name] = value
                kind = types.get(canon.of(column))
                tests.append(
                    f"{column_refs[column]} = " + (f"CAST(:{name} AS {kind})" if kind else f":{name}")
                )
            return (
                f"SELECT {n} AS _etl_n, {key_ref} AS _etl_key FROM {table_ref} "
                f"WHERE {' AND '.join(tests)}"
            )

        def run(ordinal_list: list[int]) -> dict[int, Any]:
            params: dict[str, Any] = {}
            sql = " UNION ALL ".join(branch(n, distinct[n], params) for n in ordinal_list)
            return {r["_etl_n"]: r["_etl_key"] for r in reversed(self.destination.fetch(sql, params))}

        per_query = max(1, min(_LOOKUP_BRANCHES, _LOOKUP_PARAMS // width))
        found: dict[int, Any] = {}
        for start in range(0, len(distinct), per_query):
            chunk = list(range(start, min(start + per_query, len(distinct))))
            try:
                found.update(run(chunk))
                continue
            except Exception as e:
                if is_fatal_db_error(e):
                    raise
                self.logger.warning(
                    "Key lookup in %s failed (%s); retrying key by key", table, describe_error(e)
                )
            for n in chunk:
                try:
                    found.update(run([n]))
                except Exception as e:
                    if is_fatal_db_error(e):
                        raise
        return {i: found.get(n) for i, n in mapping.items() if found.get(n) is not None}

    def _sql_name(self, method: str, *args) -> str:
        """``table_sql`` / ``column_sql`` of the destination (the name as given if it has none)."""
        func = getattr(self.destination, method, None)
        return func(*args) if callable(func) else args[-1]
