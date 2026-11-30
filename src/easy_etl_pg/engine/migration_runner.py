import logging
import os
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from ..database.base import is_fatal_db_error
from ..state.id_mapper import IDMapper
from ..state.migration_state import MigrationState
from .extractor import Extractor
from .loader import Loader
from .logger import MigrationLogger
from .mapper import DEFAULT_TRANSFORMER_MODULES, Mapper
from .relation import RelationResolver
from .schema_loader import SchemaLoader
from .seeder import Seeder
from .validator import Validator, _canonical

_log = logging.getLogger(__name__)

_ON_MISSING = ("reject", "error", "null")
_CONFLICT_STRATEGIES = ("ignore", "update", "replace", "insert")


def _check_size(name: str, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be an integer of at least 1, got {value!r}")
    return value


class _Held:
    """A row of a self-referencing table that waits for its parent to be loaded."""

    __slots__ = ("pending", "row", "src_pk", "wait_key")

    def __init__(self, row: dict, src_pk: Any, pending: list[tuple[dict, Any]]):
        self.row = row
        self.src_pk = src_pk
        # Unresolved self-referencing relations, each with its original source
        # value: another relation may overwrite that field in the row.
        self.pending = pending
        self.wait_key: str | None = None


class _IncrementalRun:
    """What one incremental table run knows about the saved boundary and what it has done.

    ``at_keys`` / ``null_keys`` are the source keys saved with the checkpoint: rows at
    the saved value, and rows with a NULL value, that are really in the destination.
    ``loaded`` holds the keys whose latest version read in this run is in the
    destination; ``hi`` and ``null_read`` the keys whose latest version was at the new
    upper bound / had a NULL value.
    """

    def __init__(self, column: str, pk: str | None, saved: dict, strategy: str):
        self.column = column
        self.pk = pk
        self.last_value = saved["last_value"]
        self.known = saved["known"]
        self.at_keys: set[str] = saved["at_keys"]
        self.null_keys: set[str] = saved["null_keys"]
        self.nulls_done = saved["nulls_done"]
        self.fresh = self.last_value is None and not self.known
        self.strategy = strategy
        self.rereads = strategy in ("update", "replace")
        self.loaded: set[str] = set()
        self.hi: set[str] = set()
        self.null_read: set[str] = set()
        self.carry_at: set[str] = set()
        self.carry_null: set[str] = set()
        self.unique_by_key: dict[str, list[tuple[str, Any]]] = {}
        self.unsure = 0  # boundary rows that could not safely be read again
        self.key_of: dict[str, str] = {}  # str(primary key value) -> exact key text


class _TableRun:
    """Per-table working state for one run of ``_migrate_table``."""

    def __init__(self, table: str, schema: dict, dry_run: bool, stats: dict):
        self.table = table
        self.schema = schema
        self.dry_run = dry_run
        self.stats = stats  # the table's stats dict
        self.failures = 0  # rows that failed to load or were rejected for a missing parent
        self.waiting: dict[str, list[_Held]] = {}  # parent source key -> held rows
        self.live: dict[int, _Held] = {}  # all held rows, in arrival order
        self.held_by_pk: dict[str, _Held] = {}  # held rows by their own source key
        self.inc: _IncrementalRun | None = None


class MigrationRunner:
    """
    Orchestrates the complete ETL migration workflow.
    Coordinates: extract, transform, validate, resolve relationships, load, log.
    Supports: resume capability, error handling, performance monitoring.
    """

    def __init__(
        self,
        connection_manager,
        config_dir: str = "config",
        schema_dir: str = "schemas",
        log_dir: str = "logs",
        state_dir: str = "state",
        batch_size: int = 1000,
        chunk_size: int = 10000,
        transformer_modules: list[str] | None = None,
        custom_validators: dict[str, Callable] | None = None,
        on_table_start: Callable | None = None,
        on_table_complete: Callable | None = None,
        on_progress: Callable | None = None,
        seed_dir: str = "seeds"
    ):
        _check_size("batch_size", batch_size)
        _check_size("chunk_size", chunk_size)

        # Core components
        self.connections = connection_manager
        self.config_dir = config_dir
        self.schema_dir = schema_dir
        self.log_dir = log_dir
        self.state_dir = state_dir
        self.seed_dir = seed_dir
        self.batch_size = batch_size
        self.chunk_size = chunk_size

        # Initialize state. A state file that exists but cannot be used raises a
        # ValueError here, before anything is written, and is never overwritten.
        self.id_mapper = IDMapper(os.path.join(state_dir, "id_mappings.json"))
        self.migration_state = MigrationState(os.path.join(state_dir, "migration_state.json"))

        # Initialize logger
        self._logger_closed = False
        self.logger = self._new_logger()

        # Initialize engine components
        self.schema_loader = SchemaLoader(schema_dir)
        self.extractor = Extractor(
            source_db=connection_manager.source,
            chunk_size=chunk_size,
            on_progress=self._on_extract_progress
        )
        self.mapper = Mapper(transformer_modules or list(DEFAULT_TRANSFORMER_MODULES))
        self.validator = Validator(custom_validators or {})
        self.relation_resolver = RelationResolver(self.id_mapper)
        self.loader = Loader(
            destination_db=connection_manager.destination,
            batch_size=batch_size,
            on_progress=self._on_load_progress
        )

        # Callbacks
        self.on_table_start = on_table_start
        self.on_table_complete = on_table_complete
        self.on_progress = on_progress

        # Statistics
        self.stats = self._new_stats()

        # Registration of custom components
        self._registered_transformers = {}
        self._registered_validators = {}

        # Resume support
        self.resume_from = None
        self._persist_state = True
        self._save_on_cleanup = False
        self._unique_trackers: dict[str, dict] = {}

    def _new_logger(self) -> MigrationLogger:
        return MigrationLogger(
            log_dir=self.log_dir,
            migration_name=f"migration_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        )

    def _ensure_logger(self):
        """Reopen the log files if an earlier run closed them."""
        if self._logger_closed:
            self.logger = self._new_logger()
            self._logger_closed = False

    @staticmethod
    def _new_stats() -> dict:
        return {
            "start_time": None,
            "end_time": None,
            "tables": {},
            "total_rows_read": 0,
            "total_rows_transformed": 0,
            "total_rows_validated": 0,
            "total_rows_inserted": 0,
            "total_rows_skipped": 0,
            "total_errors": 0,
            "failed_tables": [],
            "total_rows_failed": 0,
            "current_table": None,
            "current_batch": 0
        }

    def _reset_run_state(self, dry_run: bool):
        """Forget everything an earlier run on this runner left behind."""
        self.stats = self._new_stats()
        self._unique_trackers = {}
        self.relation_resolver.clear_cache()
        self.extractor.reset_statistics()
        self.resume_from = None
        # A dry run must not alter resume state or ID mappings.
        self._persist_state = not dry_run
        # State files are only rewritten at cleanup once the run got past its
        # up-front checks (an invalid request leaves them untouched).
        self._save_on_cleanup = False

    def register_transformer(self, name: str, func: Callable):
        """Register a custom transformer function."""
        self.mapper.register_transformer(name, func)
        self._registered_transformers[name] = func

    def register_validator(self, name: str, func: Callable):
        """Register a custom validator function."""
        self.validator.register_validator(name, func)
        self._registered_validators[name] = func

    def run_migration(
        self,
        tables: list[str] | None = None,
        resume: bool = False,
        dry_run: bool = False,
        strict_mode: bool = False,
        stop_on_error: bool = False
    ) -> dict:
        """
        Execute the complete migration workflow.

        Args:
            tables: List of specific tables to migrate (None = all)
            resume: Resume from last successful table
            dry_run: Validate and transform but don't load
            strict_mode: Fail on validation errors
            stop_on_error: Stop on first error

        Returns:
            Statistics dictionary

        Raises:
            ValueError: unknown table names, no schemas, invalid schema settings.
            Any error from cleanup (saving state) is raised too, unless the run
            already failed: then the original error is the one raised.
        """
        self._ensure_logger()
        self._reset_run_state(dry_run)
        try:
            result = self._run_migration(tables, resume, dry_run, strict_mode, stop_on_error)
        except BaseException:
            self._cleanup()  # cleanup errors are logged, never raised over the real one
            raise
        cleanup_error = self._cleanup()
        if cleanup_error is not None:
            raise cleanup_error
        return result

    def _run_migration(self, tables, resume, dry_run, strict_mode, stop_on_error) -> dict:
        self.logger.log_info("=" * 80)
        self.logger.log_info("MIGRATION STARTED")
        self.logger.log_info("=" * 80)

        if dry_run:
            self.logger.log_warning("DRY RUN MODE - No data will be loaded")

        self.stats["start_time"] = datetime.now()

        try:
            # Load schemas
            schemas = self.schema_loader.load_all()
            self.logger.log_info(f"Loaded {len(schemas)} schemas")

            # Filter tables if specified
            if isinstance(tables, str):
                tables = [tables]
            self._check_selection(schemas, tables)
            if tables:
                schemas = {k: v for k, v in schemas.items() if k in tables}
                self.logger.log_info(f"Filtered to {len(schemas)} tables: {', '.join(tables)}")

            # Get migration order
            dependencies = self.schema_loader.get_dependencies()
            migration_order = self.relation_resolver.get_migration_order(dependencies)

            # Filter order if tables specified
            if tables:
                migration_order = [t for t in migration_order if t in tables]

            self.logger.log_info(f"Migration order: {' -> '.join(migration_order)}")

            # Every selected schema is checked before anything is extracted,
            # loaded or marked, so transformers and validators registered late count.
            for table in migration_order:
                self.validator.check_schema(schemas[table])
                self.mapper.check_schema(schemas[table])
            for table in migration_order:
                self._check_incremental_settings(schemas[table])

            self._save_on_cleanup = self._persist_state
            
            if resume:
                # Run every selected table that is not marked completed, in
                # dependency order (earlier failed tables included).
                self.resume_from = self.migration_state.get_last_completed()
                migration_order = self._filter_resume_tables(migration_order)
                self.logger.log_info(f"Resuming: {len(migration_order)} table(s) left to run")
            elif self._persist_state:
                # A fresh real run: marks from an earlier run must not make a
                # later --resume skip these tables.
                self.migration_state.clear_completed(migration_order)

            # Execute migration for each table
            for table in migration_order:
                try:
                    self._migrate_table(
                        schemas[table],
                        table,
                        dry_run=dry_run,
                        strict_mode=strict_mode,
                        stop_on_error=stop_on_error
                    )
                except Exception as e:
                    self.logger.log_error(
                        f"Table {table} migration failed: {e}",
                        table=table,
                        exc_info=True
                    )
                    self.stats["failed_tables"].append(table)
                    # A lost connection would make every other table fail too.
                    if stop_on_error or is_fatal_db_error(e):
                        raise
                    # Continue with next table

            # Log completion
            self.stats["end_time"] = datetime.now()
            self.logger.stats["total_errors"] = self.stats["total_errors"]
            self.logger.log_summary()

            return self.stats

        except Exception as e:
            self.logger.log_error(f"Migration failed: {e}", exc_info=True)
            raise

    def _check_selection(self, schemas: dict, tables: list[str] | None):
        """Raise ValueError if there are no schemas or a table name is unknown."""
        if not schemas:
            raise ValueError(f"No schemas found in {self.schema_dir}")
        unknown = [t for t in dict.fromkeys(tables or []) if t not in schemas]
        if unknown:
            raise ValueError(
                f"Unknown table name(s): {', '.join(unknown)}. "
                f"Tables in the schemas: {', '.join(sorted(schemas))}"
            )

    def _log_table_totals(self, table: str):
        """Give the logger the table's final numbers, for the summary file."""
        stats = self.stats["tables"][table]
        self.logger.log_table_progress(
            table,
            rows_read=stats["rows_read"],
            rows_transformed=stats["rows_transformed"],
            rows_inserted=stats["rows_inserted"],
            rows_skipped=stats["rows_skipped"],
            errors=stats["errors"],
        )

    # ---- one table ---------------------------------------------------------------

    def _migrate_table(self, schema, table, dry_run=False, strict_mode=False, stop_on_error=False):
        """Migrate a single table through the ETL pipeline."""
        self.logger.log_table_start(table)
        self.stats["current_table"] = table

        # Initialize table stats with proper values
        self.stats["tables"][table] = {
            "start_time": datetime.now().isoformat(),
            "rows_read": 0,
            "rows_transformed": 0,
            "rows_validated": 0,
            "rows_inserted": 0,
            "rows_skipped": 0,
            "relation_warnings": 0,
            "errors": 0,
            "batches": 0,
            "extract_time": 0,
            "transform_time": 0,
            "validate_time": 0,
            "load_time": 0,
            "total_time": 0,
            "end_time": None
        }

        table_start_time = time.time()
        table_stats = self.stats["tables"][table]
        run = _TableRun(table, schema, dry_run, table_stats)

        try:
            # Callback
            if self.on_table_start:
                self.on_table_start(table, schema)

            # 1. EXTRACT
            self.extractor.forget_types(schema.get("source_table"))
            extract_start = time.time()
            self.logger.log_info(f"Extracting data from {table}")

            total_rows = self.extractor.get_count(
                schema,
                filters=schema.get("extract_filters"),
                where_clause=schema.get("where_clause"),
                where_params=schema.get("where_params")
            )
            self.logger.log_info(f"Total rows to migrate: {total_rows}")

            # Determine incremental strategy
            incremental_config = schema.get("incremental") or {}
            incremental = incremental_config.get("enabled", False)
            incremental_column = incremental_config.get("column")
            last_value = None
            inc = None

            if incremental:
                if not incremental_column:
                    raise ValueError(f"Incremental extraction of {table} needs 'incremental.column'")
                saved = self.migration_state.get_incremental(
                    table, incremental_column, schema.get("primary_key")
                )
                last_value = saved["last_value"]
                inc = run.inc = _IncrementalRun(
                    incremental_column, schema.get("primary_key"), saved,
                    schema.get("conflict_strategy") or "ignore"
                )
                self.logger.log_info(
                    f"Incremental extraction: {incremental_column} >= {last_value}"
                )

            rows_extracted = 0
            source_pk_name = schema.get("primary_key", "id")

            # Extract in chunks
            for chunk in self.extractor.extract_chunked(
                schema,
                filters=schema.get("extract_filters"),
                order_by=schema.get("extract_order_by", [source_pk_name]),
                columns=schema.get("extract_columns"),
                where_clause=schema.get("where_clause"),
                where_params=schema.get("where_params"),
                incremental=incremental,
                last_value=last_value,
                incremental_column=incremental_column
            ):
                if not chunk:
                    continue

                before = self._counters(table_stats)
                chunk_keys: list[str | None] = []
                check_rows: list[bool] = []
                chunk_kinds: list[str] = []
                if inc is not None:
                    # Rows at the saved boundary that were already handled are left out.
                    chunk, chunk_keys, check_rows, chunk_kinds = self._select_incremental(run, chunk)
                    if not chunk:
                        continue

                # 2. TRANSFORM
                transform_start = time.time()
                transformed_chunk = self.mapper.map_batch(chunk, schema)
                transform_time = time.time() - transform_start
                source_pks = [src.get(source_pk_name) for src in chunk]
                if inc is not None:
                    keep = self._reread_filter(
                        run, transformed_chunk, source_pks, chunk_keys, check_rows, chunk_kinds
                    )
                    if len(keep) != len(chunk):
                        transformed_chunk = [transformed_chunk[i] for i in keep]
                        source_pks = [source_pks[i] for i in keep]
                        chunk_keys = [chunk_keys[i] for i in keep]
                        chunk = [chunk[i] for i in keep]
                    self._track_read(run, chunk_keys)
                    if not chunk:
                        continue

                rows_extracted += len(chunk)
                table_stats["rows_read"] += len(chunk)
                self.stats["total_rows_read"] += len(chunk)
                table_stats["rows_transformed"] += len(transformed_chunk)
                self.stats["total_rows_transformed"] += len(transformed_chunk)

                # 3. VALIDATE
                if inc is not None:
                    self._forget_unique(run, chunk_keys)
                validate_start = time.time()
                validation_result = self.validator.validate_batch(
                    transformed_chunk,
                    schema,
                    context={"unique_tracker": self._get_unique_tracker(table)},
                    strict_mode=strict_mode
                )
                validate_time = time.time() - validate_start

                table_stats["rows_validated"] += len(transformed_chunk)
                self.stats["total_rows_validated"] += len(transformed_chunk)

                # Log validation errors
                invalid_indexes = set()
                for invalid in validation_result["invalid_rows"]:
                    invalid_indexes.add(invalid.get("index"))
                    self.logger.log_validation_error(
                        table,
                        invalid["row"].get("id", invalid.get("index", "unknown")),
                        invalid["errors"]
                    )
                    table_stats["errors"] += 1
                    self.stats["total_errors"] += 1

                if strict_mode and validation_result["invalid_rows"]:
                    raise ValueError(
                        f"Strict mode: {len(validation_result['invalid_rows'])} "
                        f"validation error(s) in table {table}"
                    )

                valid_rows = validation_result["valid_rows"]
                valid_source_pks = [
                    pk for i, pk in enumerate(source_pks) if i not in invalid_indexes
                ]
                if len(valid_source_pks) != len(valid_rows):
                    raise ValueError(
                        f"Validation of table {table} returned {len(valid_rows)} valid rows "
                        f"for {len(valid_source_pks)} expected"
                    )
                if inc is not None:
                    self._remember_unique(
                        run, [k for i, k in enumerate(chunk_keys) if i not in invalid_indexes],
                        valid_rows
                    )

                # 4. RESOLVE RELATIONSHIPS
                ready_rows, ready_pks = self._resolve_relations(run, valid_rows, valid_source_pks)

                # 5. LOAD (or skip if dry run). Rows whose parent has just been
                # loaded are released (and loaded) straight away.
                if not dry_run and ready_rows:
                    load_start = time.time()
                    mapped = self._load_rows(run, ready_rows, ready_pks)
                    self._release_held(run, mapped)
                    table_stats["load_time"] += time.time() - load_start

                # Update table progress
                table_stats["extract_time"] += transform_start - extract_start
                table_stats["transform_time"] += transform_time
                table_stats["validate_time"] += validate_time

                # Log batch progress
                after = self._counters(table_stats)
                self.logger.log_batch_result(
                    table,
                    table_stats["batches"],
                    after["rows_inserted"] - before["rows_inserted"],
                    after["errors"] - before["errors"],
                    after["rows_skipped"] - before["rows_skipped"],
                    time.time() - table_start_time
                )

                # Progress callback
                if self.on_progress:
                    self.on_progress({
                        "table": table,
                        "rows_processed": rows_extracted,
                        "total_rows": total_rows,
                        "percentage": (rows_extracted / total_rows * 100) if total_rows > 0 else 0,
                        "inserted": table_stats["rows_inserted"],
                        "errors": table_stats["errors"]
                    })

                # Save migration state for resume
                self._save_migration_state(table)

                # Check stop on error
                if stop_on_error and table_stats["errors"] > 0:
                    raise ValueError(
                        f"Stopping due to errors in table {table}: "
                        f"{table_stats['errors']} errors"
                    )

            # Rows still waiting for a parent that never loaded: apply on_missing.
            self._finish_held(run)
            if stop_on_error and table_stats["errors"] > 0:
                raise ValueError(
                    f"Stopping due to errors in table {table}: "
                    f"{table_stats['errors']} errors"
                )

            # Table complete
            table_end_time = time.time()
            table_stats["total_time"] = table_end_time - table_start_time
            table_stats["end_time"] = datetime.now().isoformat()
            table_stats["start_time"] = datetime.now().isoformat()  # Set start time

            # Ensure all numeric values are not None
            for key in ["rows_read", "rows_transformed", "rows_validated", "rows_inserted",
                        "rows_skipped", "relation_warnings", "errors", "batches", "extract_time",
                        "transform_time", "validate_time", "load_time", "total_time"]:
                if table_stats.get(key) is None:
                    table_stats[key] = 0

            self._log_table_totals(table)
            self.logger.log_table_complete(table)

            if self.on_table_complete:
                self.on_table_complete(table, table_stats)

            # Checkpoint and completion are only recorded for a table whose rows
            # all loaded (rows rejected by validation do not count, rows that
            # failed to load or were rejected for a missing parent do).
            if self._persist_state:
                # The ID mappings come first: a checkpoint must never be saved
                # without the mappings of the rows it covers.
                self.id_mapper.save()
                if run.failures == 0:
                    if inc is not None:
                        self._save_incremental(run, table_stats)
                    self.migration_state.mark_completed(table)
                else:
                    self.logger.log_warning(
                        f"Table {table}: {run.failures} row(s) failed to load or were rejected; "
                        "not marked completed and checkpoint not advanced"
                    )

            # Log final stats for this table
            self.logger.log_info(
                f"Table {table} final stats - "
                f"Inserted: {table_stats['rows_inserted']}, "
                f"Errors: {table_stats['errors']}"
            )

        except Exception as e:
            self.logger.log_error(
                f"Table {table} migration failed: {e}",
                table=table,
                exc_info=True
            )
            table_stats["errors"] += 1
            self.stats["total_errors"] += 1
            self._log_table_totals(table)
            raise

    # ---- incremental boundary ---------------------------------------------------------

    @staticmethod
    def _check_incremental_settings(schema: dict):
        """Raise ValueError for an incremental setting that is not supported (before any load)."""
        if (schema.get("incremental") or {}).get("lookback") is not None:
            raise ValueError(
                f"Table {schema.get('source_table')}: incremental.lookback is not supported "
                "in this version; remove it"
            )

    def _select_incremental(self, run: _TableRun, chunk) -> tuple[list[dict], list, list[bool], list[str]]:
        """Drop the rows at the saved boundary that were already handled.

        Returns the rows to go on with, their exact source key text (None without a
        primary key) and, for each, whether it is only to be loaded after the mapped
        row shows that loading it a second time is safe (``_reread_filter``).
        """
        inc = run.inc
        info = getattr(chunk, "info", None)
        if info is None:
            return list(chunk), [None] * len(chunk), [False] * len(chunk), ["value"] * len(chunk)
        kinds: list[str] = []
        rows: list[dict] = []
        keys: list[str | None] = []
        checks: list[bool] = []
        pk_name = run.schema.get("primary_key")
        for row, item in zip(chunk, info):
            key = item["key"]
            action = self._boundary_action(inc, item, key)
            if action == "drop":
                continue
            if action == "process" and inc.strategy == "insert" and key in inc.loaded:
                continue  # read twice in this run: a plain INSERT must not repeat it
            if key is not None and pk_name and str(row.get(pk_name)) != key:
                inc.key_of[str(row.get(pk_name))] = key
            rows.append(row)
            keys.append(key)
            checks.append(action == "check")
            kinds.append(item["kind"])
            if key is not None:
                (inc.hi.add if item["hi"] else inc.hi.discard)(key)
                (inc.null_read.add if item["kind"] == "null" else inc.null_read.discard)(key)
        return rows, keys, checks, kinds

    @staticmethod
    def _boundary_action(inc: _IncrementalRun, item: dict, key: str | None) -> str:
        """``process``, ``drop`` or ``check`` for one row read by an incremental run."""
        if item["kind"] == "value":
            if not item["lo"]:
                return "process"
            if inc.known and key is not None:
                if key not in inc.at_keys:
                    return "process"
                return "check" if inc.rereads else "drop"
            return "check"  # boundary keys unknown (older state) or no key at all
        # a row whose value is NULL
        if inc.fresh:
            return "process"
        if inc.known and key is not None:
            if key not in inc.null_keys:
                return "process"
            return "check" if inc.rereads else "drop"
        if inc.known and not inc.nulls_done:
            return "process"
        return "check"

    def _reread_filter(self, run, mapped, source_pks, keys, checks, kinds) -> list[int]:
        """Indexes of the rows to go on with; a row that is only to be read again must be safe.

        Loading a row a second time is safe when it has a destination key (or its
        conflict columns are set), or when a saved mapping says which row it became,
        and the strategy is not a plain insert. A row that fails this test is not
        loaded; it is counted as handled, because it was loaded by the run that saved
        the boundary (a row of older state that arrived since cannot be told apart).
        """
        schema = run.schema
        strategy = schema.get("conflict_strategy") or "ignore"
        dest_key = schema.get("destination_primary_key") or "id"
        conflict = schema.get("conflict_columns")
        inc = run.inc
        keep = []
        for i, row in enumerate(mapped):
            if not checks[i]:
                keep.append(i)
                continue
            if strategy == "insert":
                ok = False
            elif conflict:
                ok = all(row.get(c) is not None for c in conflict)
            else:
                ok = (
                    row.get(dest_key) is not None
                    or self.id_mapper.get_destination_id(run.table, source_pks[i]) is not None
                )
            if ok:
                keep.append(i)
                continue
            inc.unsure += 1
            if keys[i] is not None:
                (inc.carry_null if kinds[i] == "null" else inc.carry_at).add(keys[i])
        return keep

    def _track_read(self, run: _TableRun, keys: list):
        """A row read again has an older version that is no longer counted as loaded."""
        for key in keys:
            if key is not None:
                run.inc.loaded.discard(key)

    @staticmethod
    def _unique_fields(schema: dict) -> list[str]:
        rules = schema.get("validation") or {}
        return [f for f, r in rules.items() if isinstance(r, dict) and r.get("unique")]

    def _forget_unique(self, run: _TableRun, keys: list):
        """A source row read again replaces its earlier version in the ``unique`` check.

        Without this the newer version of a row would be rejected as a duplicate of
        its own older version.
        """
        if not self._unique_fields(run.schema):
            return
        tracker = self._get_unique_tracker(run.table)
        for key in keys:
            for field, canonical in run.inc.unique_by_key.pop(key, ()):
                tracker.get(field, set()).discard(canonical)

    def _remember_unique(self, run: _TableRun, keys: list, valid_rows: list):
        fields = self._unique_fields(run.schema)
        if not fields:
            return
        for key, row in zip(keys, valid_rows):
            if key is None:
                continue
            run.inc.unique_by_key[key] = [
                (f, _canonical(row.get(f))) for f in fields if row.get(f) is not None
            ]

    def _save_incremental(self, run: _TableRun, table_stats: dict):
        """Save the new checkpoint with its boundary keys, in one write."""
        inc, extractor = run.inc, self.extractor
        upper, same = extractor.upper_bound_used, extractor.upper_same_as_last
        loaded = inc.loaded
        # Also needed when the key is the incremental column: without its saved
        # key, the last row would look new and be loaded again by every run.
        has_pk = bool(inc.pk)
        null_keys = inc.null_keys | inc.carry_null | (loaded & inc.null_read)
        at_keys = loaded & inc.hi
        if same:
            at_keys |= inc.at_keys | inc.carry_at
        if inc.unsure:
            self.logger.log_warning(
                f"Table {run.table}: {inc.unsure} row(s) at the saved boundary could not be "
                "read again safely and were treated as already loaded"
            )
        self.migration_state.save_incremental(
            table=run.table,
            rows_processed=table_stats["rows_read"],
            column=inc.column,
            primary_key=run.schema.get("primary_key"),
            last_value=upper if upper is not None else inc.last_value,
            at_keys=at_keys if has_pk else (),
            null_keys=null_keys if has_pk else (),
            nulls_done=True,
        )

    @staticmethod
    def _counters(table_stats: dict) -> dict:
        return {k: table_stats[k] for k in ("rows_inserted", "rows_skipped", "errors")}

    # ---- relations ------------------------------------------------------------------

    @staticmethod
    def _relation_label(relation: dict) -> str:
        return f"{relation['source_field']}->{relation['source_table']}"

    @staticmethod
    def _on_missing(relation: dict) -> str:
        mode = relation.get("on_missing", "reject")
        if mode not in _ON_MISSING:
            raise ValueError(
                f"Relation {relation.get('source_field')} -> {relation.get('source_table')}: "
                f"on_missing must be one of {', '.join(_ON_MISSING)}, got {mode!r}"
            )
        return mode

    @staticmethod
    def _target_field(relation: dict) -> str:
        return relation.get("target_field", relation["source_field"])

    @staticmethod
    def _is_self_relation(run: _TableRun, relation: dict) -> bool:
        return relation["source_table"] == run.table

    def _resolve_relations(
        self, run: _TableRun, rows: list[dict], source_pks: list[Any]
    ) -> tuple[list[dict], list[Any]]:
        """Resolve foreign keys; returns the rows that can be loaded right now.

        A row with a missing parent is rejected, fails the table, gets NULL, or
        (for a relation to the same table) is held until its parent has loaded,
        according to the relation's ``on_missing``.
        """
        relations = run.schema.get("relations") or []
        if not relations or not rows:
            return rows, source_pks

        if run.held_by_pk:
            self._supersede_held(run, source_pks)
        ready_rows: list[dict] = []
        ready_pks: list[Any] = []
        for row, src_pk in zip(rows, source_pks):
            resolved, missing = self.relation_resolver.resolve_row_detailed(row, relations)
            if not missing:
                ready_rows.append(resolved)
                ready_pks.append(src_pk)
                continue

            pending: list[tuple[dict, Any]] = []
            rejected = False
            for relation, value in missing:
                mode = self._on_missing(relation)
                if run.dry_run:
                    # Nothing is loaded, so no mapping can exist: only count it.
                    resolved[self._target_field(relation)] = None
                    self._count_warning(run, src_pk, relation, value, "dry run")
                elif self._is_self_relation(run, relation):
                    pending.append((relation, value))
                elif mode == "reject":
                    self._reject(run, src_pk, relation, value)
                    rejected = True
                    break
                elif mode == "error":
                    raise ValueError(
                        f"Table {run.table}: relation {self._relation_label(relation)} has a "
                        "value with no loaded parent row (on_missing: error)"
                    )
                else:
                    resolved[self._target_field(relation)] = None
                    self._count_warning(run, src_pk, relation, value, "set to NULL")
            if rejected:
                continue
            if pending:
                self._hold(run, resolved, src_pk, pending)
            else:
                ready_rows.append(resolved)
                ready_pks.append(src_pk)
        return ready_rows, ready_pks

    def _count_warning(self, run: _TableRun, src_pk: Any, relation: dict, value: Any, action: str):
        run.stats["relation_warnings"] += 1
        self.logger.log_relation_error(
            run.table, src_pk, f"{self._relation_label(relation)} ({action})", value
        )

    def _reject(self, run: _TableRun, src_pk: Any, relation: dict, value: Any):
        """Count a row that is not loaded because its parent is missing."""
        self.logger.log_relation_error(run.table, src_pk, self._relation_label(relation), value)
        run.stats["errors"] += 1
        self.stats["total_errors"] += 1
        self.stats["total_rows_failed"] += 1
        run.failures += 1

    def _hold(self, run: _TableRun, row: dict, src_pk: Any, pending: list[tuple[dict, Any]]):
        entry = _Held(row, src_pk, pending)
        run.live[id(entry)] = entry
        if src_pk is not None:
            run.held_by_pk[str(src_pk)] = entry
        self._wait(run, entry)

    def _wait(self, run: _TableRun, entry: _Held):
        entry.wait_key = str(entry.pending[0][1])
        run.waiting.setdefault(entry.wait_key, []).append(entry)

    def _unwait(self, run: _TableRun, entry: _Held):
        waiting = run.waiting.get(entry.wait_key, [])
        if entry in waiting:
            waiting.remove(entry)
        if not waiting:
            run.waiting.pop(entry.wait_key, None)
        entry.wait_key = None

    def _drop_held(self, run: _TableRun, entry: _Held):
        run.live.pop(id(entry), None)
        if entry.src_pk is not None and run.held_by_pk.get(str(entry.src_pk)) is entry:
            del run.held_by_pk[str(entry.src_pk)]

    def _supersede_held(self, run: _TableRun, source_pks: list[Any]):
        """A source row read again replaces its older held version (never loaded after it)."""
        for pk in source_pks:
            entry = run.held_by_pk.get(str(pk)) if pk is not None else None
            if entry is not None:
                if entry.wait_key is not None:
                    self._unwait(run, entry)
                self._drop_held(run, entry)

    def _readvance(self, run: _TableRun, entry: _Held, ready: list[_Held]):
        """Resolve what can be resolved; the entry is ready, or waits for its next parent."""
        still_pending = []
        for relation, value in entry.pending:
            dest = self.relation_resolver.resolve_foreign_key(
                source_value=value,
                source_table=relation["source_table"],
                destination_table=relation.get("destination_table"),
                source_fk_column=relation.get("source_fk_column", relation["source_field"]),
                destination_pk_column=relation.get("destination_pk_column", "id")
            )
            if dest is not None:
                entry.row[self._target_field(relation)] = dest
            else:
                still_pending.append((relation, value))
        entry.pending = still_pending
        if entry.pending:
            self._wait(run, entry)
        else:
            self._drop_held(run, entry)
            ready.append(entry)

    def _release_held(self, run: _TableRun, mapped: list[Any]):
        """Load held rows whose parent has just been mapped, until nothing changes."""
        queue = mapped
        while queue and run.waiting:
            ready: list[_Held] = []
            for source_pk in queue:
                for entry in run.waiting.pop(str(source_pk), []):
                    entry.wait_key = None
                    self._readvance(run, entry, ready)
            queue = self._load_ready(run, ready)

    def _load_ready(self, run: _TableRun, ready: list[_Held]) -> list[Any]:
        if not ready:
            return []
        return self._load_rows(run, [e.row for e in ready], [e.src_pk for e in ready])

    @staticmethod
    def _find_cycles(by_pk: dict[str, _Held], entries: list[_Held]) -> list[list[_Held]]:
        """Every group of held rows that wait for each other in a loop."""
        cycles: list[list[_Held]] = []
        visited: dict[int, int] = {}  # id(entry) -> number of the walk that reached it
        for walk, start in enumerate(entries):
            path: list[_Held] = []
            entry: _Held | None = start
            while entry is not None and id(entry) not in visited:
                visited[id(entry)] = walk
                path.append(entry)
                entry = by_pk.get(entry.wait_key)
            if entry is not None and visited[id(entry)] == walk:
                cycles.append(path[next(i for i, e in enumerate(path) if e is entry):])
        return cycles

    def _finish_held(self, run: _TableRun):
        """End of table: apply ``on_missing`` to rows whose parent never loaded.

        Rows whose parent is not itself waiting are settled first, because their
        children may then be able to load. Only when every row waits for another
        is a cycle broken, and only a row inside that cycle loses its link.
        """
        while run.live:
            entries = list(run.live.values())
            by_pk = {str(e.src_pk): e for e in entries if e.src_pk is not None}
            chosen = [e for e in entries if e.wait_key not in by_pk]
            if not chosen:
                for cycle in self._find_cycles(by_pk, entries):
                    nullable = [e for e in cycle if self._on_missing(e.pending[0][0]) == "null"]
                    chosen.extend(nullable[:1] or cycle)

            for entry in chosen:
                relation = entry.pending[0][0]
                if self._on_missing(relation) == "error":
                    raise ValueError(
                        f"Table {run.table}: relation {self._relation_label(relation)} "
                        "has a row whose parent row was never loaded (on_missing: error)"
                    )

            ready: list[_Held] = []
            for entry in chosen:
                relation, value = entry.pending[0]
                self._unwait(run, entry)
                if self._on_missing(relation) == "null":
                    entry.pending.pop(0)
                    entry.row[self._target_field(relation)] = None
                    self._count_warning(run, entry.src_pk, relation, value, "set to NULL")
                    self._readvance(run, entry, ready)
                else:
                    self._reject(run, entry.src_pk, relation, value)
                    self._drop_held(run, entry)
            self._release_held(run, self._load_ready(run, ready))

    # ---- loading ---------------------------------------------------------------------

    def _load_rows(self, run: _TableRun, rows: list[dict], source_pks: list[Any]) -> list[Any]:
        """Load rows in batches and store ID mappings; returns the source keys just mapped."""
        table = run.table
        table_stats = run.stats
        newly_mapped: list[Any] = []

        for i in range(0, len(rows), self.batch_size):
            batch = rows[i:i + self.batch_size]
            batch_source_pks = source_pks[i:i + self.batch_size]
            dest_key = run.schema.get("destination_primary_key") or "id"
            generated = [row.get(dest_key) is None for row in batch]
            kwargs = {}
            if any(generated):
                known = [
                    self.id_mapper.get_destination_id(table, pk) if g and pk is not None else None
                    for g, pk in zip(generated, batch_source_pks)
                ]
                if any(k is not None for k in known):
                    kwargs["known_ids"] = known
            load_result = self.loader.load_batch(batch, run.schema, **kwargs)

            destination_ids = load_result.get("destination_ids")
            if not isinstance(destination_ids, (list, tuple)) or len(destination_ids) != len(batch):
                raise ValueError(
                    f"The loader did not return 'destination_ids' with one entry per row "
                    f"for table {table}; ID mappings cannot be stored"
                )

            inserted_count = load_result.get("inserted", 0)
            failed_count = load_result.get("failed", 0)
            skipped_count = load_result.get("skipped", 0)

            table_stats["rows_inserted"] += inserted_count
            table_stats["rows_skipped"] += skipped_count
            table_stats["batches"] += 1
            run.failures += failed_count
            if failed_count > 0:
                table_stats["errors"] += failed_count
                self.stats["total_errors"] += failed_count
                self.stats["total_rows_failed"] += failed_count
            self.stats["total_rows_inserted"] += inserted_count
            self.stats["total_rows_skipped"] += skipped_count

            # Store ID mappings: only what the loader reports as the row's
            # real destination key (None: the row is not in the destination).
            created: dict[Any, Any] = {}
            for source_pk, dest_id, is_generated in zip(batch_source_pks, destination_ids, generated):
                if source_pk is not None and dest_id is not None:
                    self.id_mapper.store_mapping(table, source_pk, dest_id)
                    newly_mapped.append(source_pk)
                    if is_generated:
                        created[source_pk] = dest_id
                    if run.inc is not None:
                        run.inc.loaded.add(run.inc.key_of.get(str(source_pk), str(source_pk)))
            # Keys the database created exist nowhere else: write them down now.
            if created and self._persist_state:
                self.id_mapper.journal(table, created)

        return newly_mapped

    def _get_unique_tracker(self, table: str) -> dict:
        """Get or create unique tracker for a table."""
        if table not in self._unique_trackers:
            self._unique_trackers[table] = {}

        return self._unique_trackers[table]

    def _save_migration_state(self, table: str):
        """Save per-chunk progress. Incremental checkpoints are not saved here."""
        if not self._persist_state:
            return
        self.migration_state.update_progress(
            table=table,
            rows_processed=self.stats["tables"][table]["rows_read"]
        )

    def _filter_resume_tables(self, migration_order: list[str]) -> list[str]:
        """Keep every selected table that is not marked completed, in order."""
        completed = set(self.migration_state.get_completed_tables())
        return [t for t in migration_order if t not in completed]

    def _on_extract_progress(self, stats: dict):
        """Handle extract progress callback."""
        self.logger.log_info(
            f"Extracted {stats['rows_extracted']} rows from {stats['table']} "
            f"@ {stats['speed']:.0f} rows/sec"
        )

    def _on_load_progress(self, stats: dict):
        """Handle load progress callback."""
        self.logger.log_info(
            f"Loaded {stats['inserted']} rows in {stats['batch_time']:.2f}s "
            f"@ {stats['avg_speed']:.0f} rows/sec"
        )

    def _cleanup(self) -> Exception | None:
        """Save state and close the log files; never raises.

        Every step runs even if an earlier one failed. Failures are logged and
        the first one is returned, so the caller can raise it only when there
        is no earlier error to report.
        """
        first_error: Exception | None = None

        def attempt(step: str, action: Callable):
            nonlocal first_error
            try:
                action()
            except Exception as exc:  # noqa: BLE001
                try:
                    self.logger.log_error(f"Cleanup step '{step}' failed: {exc}")
                except Exception:  # noqa: BLE001
                    _log.error("Cleanup step '%s' failed: %s", step, exc)
                if first_error is None:
                    first_error = exc

        attempt("log", lambda: self.logger.log_info("Cleaning up resources..."))
        if self._save_on_cleanup:
            attempt("save ID mappings", self.id_mapper.save)
            attempt("save migration state", self.migration_state.save)
        attempt("close loggers", self.logger._close_loggers)
        self._logger_closed = True
        return first_error

    def get_status(self) -> dict:
        """Get current migration status."""
        return {
            "stats": self.stats,
            "progress": {
                "tables_completed": self.migration_state.get_completed_tables(),
                "total_tables": len(self.schema_loader.schemas),
                "current_table": self.stats["current_table"],
                "total_rows_read": self.stats["total_rows_read"],
                "total_rows_inserted": self.stats["total_rows_inserted"],
                "total_errors": self.stats["total_errors"]
            }
        }

    def get_table_stats(self, table: str) -> dict | None:
        """Get statistics for a specific table."""
        return self.stats["tables"].get(table)

    def validate_configuration(self, tables: list[str] | None = None) -> bool:
        """Validate all configurations (and any given table names) before migration."""
        self._ensure_logger()
        try:
            # Load schemas
            schemas = self.schema_loader.load_all()
            self._check_selection(schemas, [tables] if isinstance(tables, str) else tables)
            self.logger.log_info(f"Validated {len(schemas)} schemas")

            # Validate dependencies
            dependencies = self.schema_loader.get_dependencies()
            order = self.relation_resolver.get_migration_order(dependencies)
            self.logger.log_info(f"Valid migration order: {' -> '.join(order)}")

            # Validate the settings of every schema
            for schema in schemas.values():
                self.validator.check_schema(schema)
                self.mapper.check_schema(schema)

            # Validate connections
            for db in (self.connections.source, self.connections.destination):
                if getattr(db, "engine", None) is None:
                    db.connect()
                db.fetch("SELECT 1")
            self.logger.log_info("Database connections validated")

            return True

        except Exception as e:  # noqa: BLE001
            self.logger.log_error(f"Configuration validation failed: {e}", exc_info=True)
            return False

    def run_seed(
        self,
        seed_files: list[str] | None = None,
        conflict_strategy: str = "ignore",
        conflict_columns: list[str] | None = None,
        dry_run: bool = False
    ) -> dict:
        """
        Run seeding from YAML files.

        Every file is read and validated before anything is written (also in a
        dry run); an invalid or missing file raises before the first insert.

        Args:
            seed_files: List of seed files to load (None = load all)
            conflict_strategy: "ignore", "update", "replace" or "insert"
            conflict_columns: Columns to check for conflicts
            dry_run: Validate without inserting

        Raises:
            FileNotFoundError: the seed directory or a seed file is missing, or
                there are no seed files.
            ValueError: a seed file or the conflict strategy is invalid.
        """
        self._ensure_logger()
        try:
            return self._run_seed(seed_files, conflict_strategy, conflict_columns, dry_run)
        finally:
            try:
                self.logger._close_loggers()
            except Exception as exc:  # noqa: BLE001
                _log.error("Closing the log files failed: %s", exc)
            self._logger_closed = True

    def _run_seed(self, seed_files, conflict_strategy, conflict_columns, dry_run) -> dict:
        if conflict_strategy not in _CONFLICT_STRATEGIES:
            raise ValueError(
                f"conflict_strategy must be one of {', '.join(_CONFLICT_STRATEGIES)}, "
                f"got {conflict_strategy!r}"
            )

        self.logger.log_info("=" * 80)
        self.logger.log_info("SEEDING STARTED")
        self.logger.log_info("=" * 80)

        if dry_run:
            self.logger.log_warning("DRY RUN MODE - No data will be inserted")

        seed_dir = Path(self.seed_dir)
        if not seed_dir.is_dir():
            raise FileNotFoundError(f"Seed directory not found: {seed_dir}")
        if seed_files is None:
            seed_files = sorted(f.name for f in seed_dir.glob("*.yaml"))
        if not seed_files:
            raise FileNotFoundError(f"No seed files found in {seed_dir}")

        seeder = Seeder(
            destination_db=self.connections.destination,
            seed_dir=self.seed_dir,
            batch_size=self.batch_size
        )

        # Validate every file first, so a bad file cannot leave a half-seeded database.
        for seed_file in seed_files:
            seeder.read_seed_file(seed_dir / seed_file)

        results = {"inserted": 0, "failed": 0}

        for seed_file in seed_files:
            try:
                if dry_run:
                    self.logger.log_info(f"DRY RUN: Would seed {seed_file}")
                    continue

                result = seeder.load_from_yaml(
                    seed_file,
                    conflict_strategy=conflict_strategy,
                    conflict_columns=conflict_columns
                )
                results["inserted"] += result["inserted"]
                results["failed"] += result["failed"]

                self.logger.log_info(f"Seeded {seed_file}: {result['inserted']} inserted")

            except Exception as e:
                self.logger.log_error(f"Seed failed for {seed_file}: {e}", exc_info=True)
                if is_fatal_db_error(e):
                    raise
                results["failed"] += 1

        self.logger.log_info("=" * 80)
        self.logger.log_info("SEEDING COMPLETE")
        self.logger.log_info(f"Total inserted: {results['inserted']}")
        self.logger.log_info(f"Total failed: {results['failed']}")
        self.logger.log_info("=" * 80)

        return results
