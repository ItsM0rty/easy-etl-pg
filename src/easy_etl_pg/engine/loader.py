"""Bulk loading into the destination database.

Security note: table and column names are interpolated into SQL text; they
must come from trusted schema files only. Row values are never logged.
"""

import logging
import time
from collections.abc import Callable
from typing import Any

from ..database.base import describe_error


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
        self.batch_size = batch_size
        self.stream_threshold = stream_threshold
        self.on_progress = on_progress
        self.logger = logging.getLogger(__name__)
        
        # Statistics
        self.total_inserted = 0
        self.total_failed = 0
        self.total_skipped = 0
        self.batch_times = []
    
    def load_batch(
    self,
    rows: list[dict[str, Any]],
    schema: dict,
    table: str | None = None
    ) -> dict[str, int]:
        """
        Load a batch of rows into the destination table.
        Returns statistics: inserted, failed, skipped.
        """
        if not rows:
            self.logger.warning("No rows to load")
            return {"inserted": 0, "failed": 0, "skipped": 0}
        
        table = table or schema.get("destination_table")
        if not table:
            raise ValueError("Destination table not specified")
        
        self.logger.info(f"Loading {len(rows)} rows into {table}")
        
        
        # Get conflict strategy
        conflict_strategy = schema.get("conflict_strategy", "ignore")
        conflict_columns = schema.get("conflict_columns") or ["id"]
        
        
        start_time = time.time()
        
        try:
            columns = list(rows[0].keys())
            
            # Handle different conflict strategies
            if conflict_strategy == "update":
                # Use UPSERT with ON CONFLICT DO UPDATE
                # Get columns to update (all except conflict columns)
                update_columns = [c for c in columns if c not in conflict_columns]
                inserted = self.destination.bulk_insert(
                    table, 
                    rows,
                    conflict_columns=conflict_columns,
                    update_columns=update_columns
                )
            elif conflict_strategy == "ignore":
                # Use INSERT with ON CONFLICT DO NOTHING
                inserted = self.destination.bulk_insert(
                    table, 
                    rows,
                    conflict_columns=conflict_columns,
                    ignore=True
                )
            elif conflict_strategy == "replace":
                # DELETE then INSERT (slower but works)
                inserted = self._replace_batch(table, rows, conflict_columns)
            else:
                # Standard insert
                inserted = self.destination.bulk_insert(table, rows)
            
            elapsed = time.time() - start_time
            self.batch_times.append(elapsed)
            self.total_inserted += inserted
            
            self.logger.info(f"Successfully loaded {inserted} rows into {table} in {elapsed:.2f}s")
            
            return {"inserted": inserted, "failed": len(rows) - inserted, "skipped": 0}
            
        except Exception as e:  # noqa: BLE001
            self.logger.error("Batch insert failed for %s: %s", table, describe_error(e))
            
            # Try row by row as fallback
            inserted = 0
            for idx, row in enumerate(rows):
                try:
                    if conflict_strategy == "update":
                        # Try UPSERT row by row
                        self.destination.bulk_insert(
                            table, 
                            [row],
                            conflict_columns=conflict_columns,
                            update_columns=[c for c in columns if c not in conflict_columns]
                        )
                    elif conflict_strategy == "ignore":
                        self.destination.bulk_insert(
                            table, 
                            [row],
                            conflict_columns=conflict_columns,
                            ignore=True
                        )
                    elif conflict_strategy == "replace":
                        self._replace_batch(table, [row], conflict_columns)
                    else:
                        self.destination.bulk_insert(table, [row])
                    inserted += 1
                except Exception as row_error:  # noqa: BLE001
                    self.logger.warning(
                        "Failed to insert row %d into %s: %s", idx, table, describe_error(row_error)
                    )
                    self.total_failed += 1
            
            self.total_inserted += inserted
            
            return {"inserted": inserted, "failed": len(rows) - inserted, "skipped": 0}
        
    def _insert_batch(
        self,
        table: str,
        rows: list[dict[str, Any]],
        columns: list[str]
    ) -> int:
        """Standard bulk insert."""
        if not rows:
            return 0
        
        try:
            # Use database's bulk_insert method
            self.destination.bulk_insert(table, rows)
            return len(rows)
        except Exception as e:  # noqa: BLE001
            self.logger.error("Insert failed: %s", describe_error(e))
            # Fallback to row-by-row for error isolation
            return self._insert_with_fallback(table, rows)
    
    def _insert_with_fallback(
        self,
        table: str,
        rows: list[dict[str, Any]]
    ) -> int:
        """
        Insert rows one by one when batch fails.
        Isolates failures to individual records.
        """
        inserted = 0
        for row in rows:
            try:
                self.destination.bulk_insert(table, [row])
                inserted += 1
            except Exception as e:  # noqa: BLE001
                self.logger.warning("Failed to insert row: %s", describe_error(e))
                self.total_failed += 1
        return inserted
    
    def _upsert_batch(
        self,
        table: str,
        rows: list[dict[str, Any]],
        columns: list[str],
        conflict_columns: list[str]
    ) -> int:
        """
        UPSERT - Insert or update on conflict.
        PostgreSQL specific - uses ON CONFLICT.
        """
        if not rows:
            return 0
        
        # Build conflict clause
        if not conflict_columns:
            # Use first column as conflict column (assuming it's the PK)
            conflict_columns = [columns[0]]
        
        # Build update columns (exclude conflict columns)
        update_columns = [c for c in columns if c not in conflict_columns]
        
        # Build query
        placeholders = []
        for row in rows:
            row_placeholders = []
            for col in columns:
                row_placeholders.append(f":{col}")
            placeholders.append(f"({', '.join(row_placeholders)})")
        
        # For PostgreSQL with sqlalchemy, use text and executemany
        try:
            # Use database's bulk_insert with conflict handling
            # Most modern DBs support ON CONFLICT
            self.destination.bulk_insert(
                table, 
                rows,
                conflict_columns=conflict_columns,
                update_columns=update_columns
            )
            return len(rows)
        except Exception as e:  # noqa: BLE001
            self.logger.error("UPSERT failed: %s", describe_error(e))
            # Fallback to individual upserts
            return self._upsert_with_fallback(table, rows, conflict_columns, update_columns)
    
    def _insert_ignore_batch(
        self,
        table: str,
        rows: list[dict[str, Any]],
        columns: list[str],
        conflict_columns: list[str]
    ) -> int:
        """
        INSERT IGNORE - Skip duplicate rows.
        """
        if not rows:
            return 0
        
        try:
            # Use ON CONFLICT DO NOTHING
            self.destination.bulk_insert(
                table,
                rows,
                conflict_columns=conflict_columns,
                ignore=True
            )
            return len(rows)
        except Exception as e:  # noqa: BLE001
            self.logger.error("INSERT IGNORE failed: %s", describe_error(e))
            return self._insert_with_fallback(table, rows)
    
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
    
    def _upsert_with_fallback(
        self,
        table: str,
        rows: list[dict[str, Any]],
        conflict_columns: list[str],
        update_columns: list[str]
    ) -> int:
        """Fallback to individual UPSERTs."""
        inserted = 0
        for row in rows:
            try:
                # Check if row exists
                select_conditions = []
                for col in conflict_columns:
                    if col in row:
                        select_conditions.append(f"{col} = :{col}")
                
                if select_conditions:
                    check_query = (
                        f"SELECT 1 FROM {table} WHERE "
                        f"{' AND '.join(select_conditions)}"
                    )
                    result = self.destination.fetch(
                        check_query,
                        {col: row[col] for col in conflict_columns if col in row}
                    )
                    
                    if result:
                        # Update existing row
                        update_pairs = []
                        for col in update_columns:
                            if col in row:
                                update_pairs.append(f"{col} = :{col}")
                        
                        if update_pairs:
                            update_query = (
                                f"UPDATE {table} SET "
                                f"{', '.join(update_pairs)} WHERE "
                                f"{' AND '.join(select_conditions)}"
                            )
                            self.destination.execute(update_query, row)
                            inserted += 1
                        else:
                            # No columns to update - skip
                            inserted += 1
                    else:
                        # Insert new row
                        self.destination.bulk_insert(table, [row])
                        inserted += 1
                else:
                    # No conflict columns - just insert
                    self.destination.bulk_insert(table, [row])
                    inserted += 1
                    
            except Exception as e:  # noqa: BLE001
                self.logger.warning("UPSERT fallback failed for row: %s", describe_error(e))
                self.total_failed += 1
        
        return inserted
    
    def load_stream(
        self,
        row_generator,
        schema: dict,
        table: str | None = None
    ) -> dict[str, int]:
        """
        Load data from a generator/stream (for large datasets).
        Process in batches to manage memory.
        """
        if not row_generator:
            return {"inserted": 0, "failed": 0, "skipped": 0}
        
        table = table or schema.get("destination_table")
        if not table:
            raise ValueError("Destination table not specified")
        
        batch = []
        stats = {"inserted": 0, "failed": 0, "skipped": 0}
        
        for row in row_generator:
            batch.append(row)
            
            if len(batch) >= self.batch_size:
                # Process batch
                result = self.load_batch(batch, schema, table)
                stats["inserted"] += result["inserted"]
                stats["failed"] += result["failed"]
                stats["skipped"] += result["skipped"]
                batch = []
        
        # Process remaining batch
        if batch:
            result = self.load_batch(batch, schema, table)
            stats["inserted"] += result["inserted"]
            stats["failed"] += result["failed"]
            stats["skipped"] += result["skipped"]
        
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