import os
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from ..state.id_mapper import IDMapper
from ..state.migration_state import MigrationState, serialize_checkpoint
from .extractor import Extractor
from .loader import Loader
from .logger import MigrationLogger
from .mapper import DEFAULT_TRANSFORMER_MODULES, Mapper
from .relation import RelationResolver
from .schema_loader import SchemaLoader
from .seeder import Seeder
from .validator import Validator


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
        # Core components
        self.connections = connection_manager
        self.config_dir = config_dir
        self.schema_dir = schema_dir
        self.log_dir = log_dir
        self.state_dir = state_dir
        self.seed_dir = seed_dir
        self.batch_size = batch_size
        self.chunk_size = chunk_size
        
        # Initialize state
        self.id_mapper = IDMapper(os.path.join(state_dir, "id_mappings.json"))
        self.migration_state = MigrationState(os.path.join(state_dir, "migration_state.json"))
        
        # Initialize logger
        self.logger = MigrationLogger(
            log_dir=log_dir,
            migration_name=f"migration_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        )
        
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
        self.stats = {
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
        
        # Registration of custom components
        self._registered_transformers = {}
        self._registered_validators = {}
        
        # Resume support
        self.resume_from = None
        self._persist_state = True
        self._unique_trackers: dict[str, dict] = {}
    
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
        """
        self.logger.log_info("=" * 80)
        self.logger.log_info("MIGRATION STARTED")
        self.logger.log_info("=" * 80)
        
        if dry_run:
            self.logger.log_warning("DRY RUN MODE - No data will be loaded")
        
        self.stats["start_time"] = datetime.now()
        # A dry run must not alter resume state or ID mappings.
        self._persist_state = not dry_run
        
        try:
            # Load schemas
            schemas = self.schema_loader.load_all()
            self.logger.log_info(f"Loaded {len(schemas)} schemas")
            
            # Filter tables if specified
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
                    if stop_on_error:
                        raise
                    # Continue with next table
            
            # Log completion
            self.stats["end_time"] = datetime.now()
            self.logger.log_summary()
            
            return self.stats
            
        except Exception as e:
            self.logger.log_error(f"Migration failed: {e}", exc_info=True)
            raise
        finally:
            self._cleanup()
    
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
        total_rows_inserted_for_table = 0  # Track locally
        
        try:
            # Callback
            if self.on_table_start:
                self.on_table_start(table, schema)
            
            # 1. EXTRACT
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
            incremental_config = schema.get("incremental", {})
            incremental = incremental_config.get("enabled", False)
            incremental_column = incremental_config.get("column")
            last_value = None
            new_checkpoint = None
            table_load_failures = 0
            
            if incremental:
                if not incremental_column:
                    raise ValueError(f"Incremental extraction of {table} needs 'incremental.column'")
                last_value = self.migration_state.get_last_value(table, incremental_column)
                self.logger.log_info(
                    f"Incremental extraction: {incremental_column} > {last_value}"
                )
            
            rows_extracted = 0
            
            # Extract in chunks
            for chunk in self.extractor.extract_chunked(
                schema,
                filters=schema.get("extract_filters"),
                order_by=schema.get("extract_order_by", [schema.get("primary_key", "id")]),
                columns=schema.get("extract_columns"),
                where_clause=schema.get("where_clause"),
                where_params=schema.get("where_params"),
                incremental=incremental,
                last_value=last_value,
                incremental_column=incremental_column
            ):
                if not chunk:
                    continue
                
                rows_extracted += len(chunk)
                self.stats["tables"][table]["rows_read"] += len(chunk)
                self.stats["total_rows_read"] += len(chunk)
                
                # Candidate checkpoint: the last non-NULL value in extraction
                # order (ascending by the incremental column, NULLs last). It
                # is only saved once the whole table loaded without failures.
                if incremental:
                    for extracted_row in reversed(chunk):
                        candidate = extracted_row.get(incremental_column)
                        if candidate is not None:
                            new_checkpoint = serialize_checkpoint(candidate)
                            break
                
                # 2. TRANSFORM
                transform_start = time.time()
                transformed_chunk = self.mapper.map_batch(chunk, schema)
                transform_time = time.time() - transform_start
                source_pk_name = schema.get("primary_key", "id")
                source_pk_by_row = {
                    id(dest): src.get(source_pk_name)
                    for dest, src in zip(transformed_chunk, chunk)
                }
                
                self.stats["tables"][table]["rows_transformed"] += len(transformed_chunk)
                self.stats["total_rows_transformed"] += len(transformed_chunk)
                
                # 3. VALIDATE
                validate_start = time.time()
                validation_result = self.validator.validate_batch(
                    transformed_chunk,
                    schema,
                    context={"unique_tracker": self._get_unique_tracker(table)},
                    strict_mode=strict_mode
                )
                validate_time = time.time() - validate_start
                
                self.stats["tables"][table]["rows_validated"] += len(transformed_chunk)
                self.stats["total_rows_validated"] += len(transformed_chunk)
                
                # Log validation errors
                for invalid in validation_result["invalid_rows"]:
                    self.logger.log_validation_error(
                        table,
                        invalid["row"].get("id", invalid.get("index", "unknown")),
                        invalid["errors"]
                    )
                    self.stats["tables"][table]["errors"] += 1
                    self.stats["total_errors"] += 1
                
                if strict_mode and validation_result["invalid_rows"]:
                    raise ValueError(
                        f"Strict mode: {len(validation_result['invalid_rows'])} "
                        f"validation error(s) in table {table}"
                    )
                
                valid_rows = validation_result["valid_rows"]
                valid_source_pks = [source_pk_by_row.get(id(r)) for r in valid_rows]
                
                # 4. RESOLVE RELATIONSHIPS
                if valid_rows:
                    relations = schema.get("relations", [])
                    if relations:
                        valid_rows = self.relation_resolver.resolve_relationships_batch(
                            valid_rows,
                            schema,
                            self.schema_loader.get_dependencies()
                        )
                
                # 5. LOAD (or skip if dry run)
                chunk_inserted = 0
                chunk_failed = 0
                if not dry_run and valid_rows:
                    load_start = time.time()
                    
                    # Load in smaller batches
                    for i in range(0, len(valid_rows), self.batch_size):
                        batch = valid_rows[i:i + self.batch_size]
                        batch_source_pks = valid_source_pks[i:i + self.batch_size]
                        load_result = self.loader.load_batch(batch, schema)
                        
                        # Update statistics properly
                        inserted_count = load_result.get("inserted", 0)
                        failed_count = load_result.get("failed", 0)
                        
                        # Update table stats
                        self.stats["tables"][table]["rows_inserted"] += inserted_count
                        self.stats["tables"][table]["batches"] += 1
                        
                        chunk_inserted += inserted_count
                        chunk_failed += failed_count
                        table_load_failures += failed_count
                        if failed_count > 0:
                            self.stats["tables"][table]["errors"] += failed_count
                            self.stats["total_errors"] += failed_count
                            self.stats["total_rows_failed"] += failed_count
                        
                        # Update global stats
                        self.stats["total_rows_inserted"] += inserted_count
                        total_rows_inserted_for_table += inserted_count
                        
                        # Store ID mappings
                        if inserted_count > 0:
                            self._store_id_mappings(
                                table,
                                batch[:inserted_count],
                                schema,
                                batch_source_pks[:inserted_count]
                            )
                    
                    load_time = time.time() - load_start
                    self.stats["tables"][table]["load_time"] += load_time
                else:
                    load_time = 0
                
                # Update table progress
                self.stats["tables"][table]["extract_time"] += transform_start - extract_start
                self.stats["tables"][table]["transform_time"] += transform_time
                self.stats["tables"][table]["validate_time"] += validate_time
                
                # Log batch progress
                self.logger.log_batch_result(
                    table,
                    self.stats["tables"][table]["batches"],
                    chunk_inserted,
                    len(validation_result["invalid_rows"]) + chunk_failed,
                    0,
                    time.time() - table_start_time
                )
                
                # Progress callback
                if self.on_progress:
                    self.on_progress({
                        "table": table,
                        "rows_processed": rows_extracted,
                        "total_rows": total_rows,
                        "percentage": (rows_extracted / total_rows * 100) if total_rows > 0 else 0,
                        "inserted": self.stats["tables"][table]["rows_inserted"],
                        "errors": self.stats["tables"][table]["errors"]
                    })
                
                # Save migration state for resume
                self._save_migration_state(table)
                
                # Check stop on error
                if stop_on_error and self.stats["tables"][table]["errors"] > 0:
                    raise ValueError(
                        f"Stopping due to errors in table {table}: "
                        f"{self.stats['tables'][table]['errors']} errors"
                    )
            
            # Table complete
            table_end_time = time.time()
            self.stats["tables"][table]["total_time"] = table_end_time - table_start_time
            self.stats["tables"][table]["end_time"] = datetime.now().isoformat()
            self.stats["tables"][table]["start_time"] = datetime.now().isoformat()  # Set start time
            
            # Ensure all numeric values are not None
            for key in ["rows_read", "rows_transformed", "rows_validated", "rows_inserted", 
                        "rows_skipped", "errors", "batches", "extract_time", "transform_time", 
                        "validate_time", "load_time", "total_time"]:
                if self.stats["tables"][table].get(key) is None:
                    self.stats["tables"][table][key] = 0
            
            self.logger.log_table_complete(table)
            
            if self.on_table_complete:
                self.on_table_complete(table, self.stats["tables"][table])
            
            # Checkpoint and completion are only recorded for a table that
            # loaded without failures (rows rejected by validation do not count).
            if self._persist_state:
                if table_load_failures == 0:
                    if incremental and new_checkpoint is not None:
                        self.migration_state.update_progress(
                            table=table,
                            rows_processed=self.stats["tables"][table]["rows_read"],
                            last_value=new_checkpoint,
                            incremental_column=incremental_column
                        )
                    self.migration_state.mark_completed(table)
                else:
                    self.logger.log_warning(
                        f"Table {table}: {table_load_failures} row(s) failed to load; "
                        "not marked completed and checkpoint not advanced"
                    )
                self.id_mapper.save()
            
            # Log final stats for this table
            self.logger.log_info(
                f"Table {table} final stats - "
                f"Inserted: {self.stats['tables'][table]['rows_inserted']}, "
                f"Errors: {self.stats['tables'][table]['errors']}"
            )
            
        except Exception as e:
            self.logger.log_error(
                f"Table {table} migration failed: {e}",
                table=table,
                exc_info=True
            )
            self.stats["tables"][table]["errors"] += 1
            self.stats["total_errors"] += 1
            raise
    
    def _store_id_mappings(
        self,
        table: str,
        rows: list[dict],
        schema: dict,
        source_pks: list[Any] | None = None
    ):
        """Store source-to-destination ID mappings.

        ``source_pks`` holds the source primary key of each row (taken from the
        extracted row). Without it the source key is looked up in the
        destination row, which only works when both use the same column name.
        """
        source_pk = schema.get("primary_key", "id")
        dest_pk = schema.get("destination_primary_key", "id")
        
        for idx, row in enumerate(rows):
            if source_pks is not None:
                source_id = source_pks[idx]
            else:
                source_id = row.get(source_pk)
            dest_id = row.get(dest_pk)
            if source_id is not None and dest_id is not None:
                self.id_mapper.store_mapping(table, source_id, dest_id)
    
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
    
    def _cleanup(self):
        """Cleanup resources."""
        self.logger.log_info("Cleaning up resources...")
        if self._persist_state:
            self.id_mapper.save()
            self.migration_state.save()
        self.logger._close_loggers()
    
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
    
    def validate_configuration(self) -> bool:
        """Validate all configurations before migration."""
        try:
            # Load schemas
            schemas = self.schema_loader.load_all()
            self.logger.log_info(f"Validated {len(schemas)} schemas")
            
            # Validate dependencies
            dependencies = self.schema_loader.get_dependencies()
            order = self.relation_resolver.get_migration_order(dependencies)
            self.logger.log_info(f"Valid migration order: {' -> '.join(order)}")
            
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
        
        Args:
            seed_files: List of seed files to load (None = load all)
            conflict_strategy: "ignore", "update", or "replace"
            conflict_columns: Columns to check for conflicts
            dry_run: Validate without inserting
        """
        self.logger.log_info("=" * 80)
        self.logger.log_info("SEEDING STARTED")
        self.logger.log_info("=" * 80)
        
        if dry_run:
            self.logger.log_warning("DRY RUN MODE - No data will be inserted")
        
        seeder = Seeder(
            destination_db=self.connections.destination,
            seed_dir=self.seed_dir,
            batch_size=self.batch_size
        )
        
        results = {"inserted": 0, "failed": 0}
        
        # Get seed files
        if seed_files is None:
            seed_files = sorted(f.name for f in Path(self.seed_dir).glob("*.yaml"))
        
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
                
            except Exception as e:  # noqa: BLE001
                self.logger.log_error(f"Seed failed for {seed_file}: {e}", exc_info=True)
                results["failed"] += 1
        
        self.logger.log_info("=" * 80)
        self.logger.log_info("SEEDING COMPLETE")
        self.logger.log_info(f"Total inserted: {results['inserted']}")
        self.logger.log_info(f"Total failed: {results['failed']}")
        self.logger.log_info("=" * 80)
        self.logger._close_loggers()
        
        return results