"""Seeding of destination tables from YAML files.

Security note: table and column names are interpolated into SQL text; they
must come from trusted seed files only.
"""

import contextlib
import logging
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import yaml

from ..database.base import (
    describe_error,
    is_fatal_db_error,
    validate_batch_size,
    validate_conflict_columns,
    validate_strategy,
)
from ..database.identifiers import AmbiguousNameError
from .loader import _Canon

logger = logging.getLogger(__name__)


class Seeder:
    """
    Seeds data directly into destination tables without a source database.
    Data is loaded from YAML seed files.
    """

    def __init__(
        self,
        destination_db,
        seed_dir: str = "seeds",
        batch_size: int = 1000,
        on_progress: Callable | None = None
    ):
        self.destination = destination_db
        self.seed_dir = Path(seed_dir)
        self.batch_size = validate_batch_size(batch_size)
        self.on_progress = on_progress
        self.total_inserted = 0
        self.total_failed = 0
        self.total_skipped = 0

    def seed_table(
        self,
        table: str,
        data: list[dict[str, Any]],
        conflict_strategy: str = "ignore",
        conflict_columns: list[str] | None = None
    ) -> dict[str, int]:
        """
        Seed data into a table.

        Args:
            table: Destination table name
            data: List of row dictionaries
            conflict_strategy: "ignore", "update", "replace" or "insert"
            conflict_columns: Columns to check for conflicts (default: id)

        Returns:
            Statistics dict with inserted and failed counts. Rows that the
            ``ignore`` strategy left alone (they already exist) count as
            neither; see ``get_statistics`` for ``total_skipped``.

        A batch is written in one transaction; if it fails, its rows are
        retried one by one so only a bad row fails. Errors that mean the
        database is gone (``is_fatal_db_error``) are re-raised at once. The
        totals are updated batch by batch, so they always match the rows
        that were really handled.
        """
        validate_strategy(conflict_strategy)
        conflict_columns = validate_conflict_columns(conflict_columns) or ["id"]
        if not data:
            return {"inserted": 0, "failed": 0}

        logger.info("Seeding %d rows into %s", len(data), table)
        scope = getattr(self.destination, "catalog_scope", None)
        with scope() if callable(scope) else contextlib.nullcontext():
            return self._seed(table, data, conflict_strategy, conflict_columns)

    def _seed(self, table, data, conflict_strategy, conflict_columns):
        names = getattr(self.destination, "column_names", None)
        real = names(table) if callable(names) else None  # may raise AmbiguousNameError
        canon = _Canon(real, table, [*conflict_columns, *(k for row in data for k in row)])
        canon.check_rows(data, table)

        start_time = time.time()
        inserted = failed = skipped = 0

        for i in range(0, len(data), self.batch_size):
            batch = data[i:i + self.batch_size]
            try:
                done, left = self._write(table, batch, conflict_strategy, conflict_columns, canon)
                bad = 0
            except Exception as e:
                if isinstance(e, AmbiguousNameError):
                    raise
                if is_fatal_db_error(e):
                    logger.error("Seeding stopped for %s: %s", table, describe_error(e))
                    raise
                logger.warning(
                    "Seeding a batch of %s failed (%s); retrying row by row",
                    table, describe_error(e)
                )
                done, left, bad = self._write_rows_one_by_one(
                    table, batch, conflict_strategy, conflict_columns, canon
                )
            inserted += done
            skipped += left
            failed += bad
            self.total_inserted += done
            self.total_skipped += left
            self.total_failed += bad

            if self.on_progress:
                self.on_progress({
                    "table": table,
                    "inserted": inserted,
                    "total": len(data),
                    "percentage": ((inserted + skipped + failed) / len(data)) * 100
                })

        logger.info(
            "Seeded %d rows into %s in %.2fs (%d already present, %d failed)",
            inserted, table, time.time() - start_time, skipped, failed
        )
        return {"inserted": inserted, "failed": failed}

    def _write(
        self, table: str, batch: list[dict], strategy: str, conflict: list[str], canon=None
    ) -> tuple[int, int]:
        """Write a batch in one call. Returns (inserted, left alone)."""
        if strategy == "replace":
            return self.destination.replace_rows(table, batch, conflict), 0
        if strategy == "insert":
            return self.destination.bulk_insert(table, batch), 0
        if strategy == "ignore":
            written = self.destination.bulk_insert(
                table, batch, conflict_columns=conflict, ignore=True
            )
            return written, len(batch) - written
        # update: columns that a row does not have are not touched for that row
        canon = canon or _Canon(None, table, ())
        skip = {canon.of(c) for c in conflict}
        update_columns = list(dict.fromkeys(
            c for row in batch for c in row if canon.of(c) not in skip
        ))
        has_update = [any(canon.of(c) not in skip for c in row) for row in batch]
        if all(has_update):
            self.destination.bulk_insert(
                table, batch, conflict_columns=conflict, update_columns=update_columns
            )
            return len(batch), 0
        if not any(has_update):
            # nothing to update: DO NOTHING, so only rows really written count
            written = self.destination.bulk_insert(
                table, batch, conflict_columns=conflict, update_columns=[]
            )
            return written, len(batch) - written
        inserted = 0
        for row in batch:  # mixed batch: exact per-row counts
            done, _ = self._write(table, [row], strategy, conflict, canon)
            inserted += done
        return inserted, len(batch) - inserted

    def _write_rows_one_by_one(
        self, table: str, rows: list[dict], strategy: str, conflict: list[str], canon=None
    ) -> tuple[int, int, int]:
        """Retry rows alone. Returns (inserted, left alone, failed)."""
        inserted = skipped = failed = 0
        for row in rows:
            try:
                done, left = self._write(table, [row], strategy, conflict, canon)
                inserted += done
                skipped += left
            except Exception as e:
                if isinstance(e, AmbiguousNameError):
                    raise
                if is_fatal_db_error(e):
                    self.total_inserted += inserted
                    self.total_skipped += skipped
                    self.total_failed += failed
                    logger.error("Seeding stopped for %s: %s", table, describe_error(e))
                    raise
                failed += 1
                logger.warning("Seeding a row of %s failed: %s", table, describe_error(e))
        return inserted, skipped, failed

    def read_seed_file(self, path: str | Path) -> dict[str, Any]:
        """Read and fully validate one seed file, without using the database.

        Returns ``destination_table``, ``data`` (a list of mappings, empty if
        the file has none), ``conflict_strategy`` and ``conflict_columns``
        (each None when the file does not set it). Raises FileNotFoundError, or
        ValueError for unreadable YAML, a missing table, data that is not a
        list of mappings, or an invalid strategy or conflict columns. Messages
        name the file and the problem, never row values.
        """
        file_path = Path(path)
        if not file_path.is_file():
            raise FileNotFoundError(f"Seed file not found: {file_path}")
        name = file_path.name
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                content = yaml.safe_load(f)
        except yaml.YAMLError as e:
            mark = getattr(e, "problem_mark", None)
            where = f" (line {mark.line + 1}, column {mark.column + 1})" if mark else ""
            problem = getattr(e, "problem", None) or "invalid YAML"
            raise ValueError(f"Seed file {name} is not valid YAML{where}: {problem}") from None
        except (OSError, UnicodeDecodeError) as e:
            raise ValueError(f"Seed file {name} cannot be read: {type(e).__name__}") from None

        if content is None:
            content = {}
        if not isinstance(content, Mapping):
            raise ValueError(f"Seed file {name} must be a mapping with 'destination_table' and 'data'")  # noqa: TRY004

        table = content.get("destination_table")
        if not isinstance(table, str) or not table.strip():
            raise ValueError(f"Seed file {name}: destination_table is missing or not a text value")

        data = content.get("data")
        if data is None:
            data = []
        if not isinstance(data, list):
            raise ValueError(f"Seed file {name}: data must be a list of mappings")  # noqa: TRY004
        for index, row in enumerate(data):
            if not isinstance(row, Mapping):
                raise ValueError(f"Seed file {name}: data item {index} is not a mapping")  # noqa: TRY004
            if not all(isinstance(col, str) and col for col in row):
                raise ValueError(f"Seed file {name}: data item {index} has a non-text column name")

        strategy = content.get("conflict_strategy")
        columns = content.get("conflict_columns")
        try:
            if strategy is not None:
                validate_strategy(strategy)
            columns = validate_conflict_columns(columns)
        except ValueError as e:
            raise ValueError(f"Seed file {name}: {e}") from None

        return {
            "destination_table": table.strip(),
            "data": [dict(row) for row in data],
            "conflict_strategy": strategy,
            "conflict_columns": columns,
        }

    def load_from_yaml(
        self,
        seed_file: str,
        conflict_strategy: str = "ignore",
        conflict_columns: list[str] | None = None
    ) -> dict[str, int]:
        """
        Load seed data from a YAML file.

        Args:
            seed_file: Path to YAML seed file
            conflict_strategy: "ignore", "update", "replace" or "insert"
            conflict_columns: Columns to check for conflicts

        A strategy or conflict columns set in the file win over the arguments.

        Returns:
            Statistics dict with inserted, failed counts
        """
        seed = self.read_seed_file(self.seed_dir / seed_file)
        if not seed["data"]:
            logger.warning("No data in seed file: %s", seed_file)
            return {"inserted": 0, "failed": 0}

        strategy = seed["conflict_strategy"] or conflict_strategy
        columns = seed["conflict_columns"] or conflict_columns
        return self.seed_table(seed["destination_table"], seed["data"], strategy, columns)

    def get_statistics(self) -> dict:
        """Get seeding statistics."""
        return {
            "total_inserted": self.total_inserted,
            "total_failed": self.total_failed,
            "total_skipped": self.total_skipped,
        }
