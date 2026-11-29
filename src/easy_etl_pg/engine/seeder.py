"""Seeding of destination tables from YAML files.

Security note: table and column names are interpolated into SQL text; they
must come from trusted seed files only.
"""

import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml

from ..database.base import describe_error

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
        self.batch_size = batch_size
        self.on_progress = on_progress
        self.total_inserted = 0
        self.total_failed = 0
    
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
            conflict_strategy: "ignore", "update", or "replace"
            conflict_columns: Columns to check for conflicts
            
        Returns:
            Statistics dict with inserted, failed counts
        """
        if not data:
            return {"inserted": 0, "failed": 0}
        
        logger.info("Seeding %d rows into %s", len(data), table)
        
        start_time = time.time()
        inserted = 0
        failed = 0
        
        try:
            # Process in batches
            for i in range(0, len(data), self.batch_size):
                batch = data[i:i + self.batch_size]
                
                if conflict_strategy == "update":
                    # Use bulk_insert with conflict handling
                    columns = list(batch[0].keys())
                    update_columns = [c for c in columns if c not in (conflict_columns or ["id"])]
                    result = self.destination.bulk_insert(
                        table,
                        batch,
                        conflict_columns=conflict_columns or ["id"],
                        update_columns=update_columns
                    )
                elif conflict_strategy == "replace":
                    # Delete and insert
                    result, batch_failed = self._replace_batch(
                        table, batch, conflict_columns or ["id"]
                    )
                    failed += batch_failed
                elif conflict_strategy == "ignore":
                    result = self.destination.bulk_insert(
                        table,
                        batch,
                        conflict_columns=conflict_columns or ["id"],
                        ignore=True
                    )
                else:
                    result = self.destination.bulk_insert(table, batch)
                
                inserted += result
                
                if self.on_progress:
                    self.on_progress({
                        "table": table,
                        "inserted": inserted,
                        "total": len(data),
                        "percentage": (inserted / len(data)) * 100
                    })
            
            elapsed = time.time() - start_time
            self.total_inserted += inserted
            logger.info("Seeded %d rows into %s in %.2fs", inserted, table, elapsed)
            
            self.total_failed += failed
            return {"inserted": inserted, "failed": failed}
            
        except Exception as e:  # noqa: BLE001
            logger.error("Seeding failed for %s: %s", table, describe_error(e))
            self.total_failed += len(data)
            return {"inserted": inserted, "failed": len(data) - inserted}
    
    def _replace_batch(
        self, table: str, rows: list[dict], conflict_columns: list[str]
    ) -> tuple[int, int]:
        """Replace rows by key. Returns (inserted, failed).

        The batch is delete+insert in one transaction. If it fails (nothing
        was changed), each row is retried on its own, again atomically, so a
        bad row never costs an existing row and the failure is counted.
        """
        try:
            return self.destination.replace_rows(table, rows, conflict_columns), 0
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "Replace of a batch in %s was rolled back (%s); retrying row by row",
                table, describe_error(e)
            )
        inserted = failed = 0
        for row in rows:
            try:
                inserted += self.destination.replace_rows(table, [row], conflict_columns)
            except Exception as e:  # noqa: BLE001
                failed += 1
                logger.warning("Replace failed for a row in %s: %s", table, describe_error(e))
        return inserted, failed
    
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
            conflict_strategy: "ignore", "update", or "replace"
            conflict_columns: Columns to check for conflicts
            
        Returns:
            Statistics dict with inserted, failed counts
        """
        file_path = self.seed_dir / seed_file
        if not file_path.exists():
            raise FileNotFoundError(f"Seed file not found: {file_path}")
        
        with open(file_path, "r", encoding="utf-8") as f:
            seed_config = yaml.safe_load(f) or {}
        
        table = seed_config.get("destination_table")
        if not table:
            raise ValueError("destination_table not specified in seed file")
        
        data = seed_config.get("data", [])
        if not data:
            logger.warning("No data in seed file: %s", seed_file)
            return {"inserted": 0, "failed": 0}
        
        # Use config values or override with function parameters
        conflict_strategy = seed_config.get("conflict_strategy", conflict_strategy)
        conflict_columns = seed_config.get("conflict_columns", conflict_columns)
        
        return self.seed_table(table, data, conflict_strategy, conflict_columns)
    
    def get_statistics(self) -> dict:
        """Get seeding statistics."""
        return {
            "total_inserted": self.total_inserted,
            "total_failed": self.total_failed
        }