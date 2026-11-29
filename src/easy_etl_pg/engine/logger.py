"""Migration logging: progress, errors and summary files.

Nothing is created at import time; log files are created when a
``MigrationLogger`` is instantiated, under the ``log_dir`` it is given.

Privacy note: ``log_validation_error`` writes the row id and the validation
messages (which can quote offending field values) to the validation log, and
``log_row_sample`` writes whole source/destination rows to the data log.
"""

import json
import logging
import traceback
from datetime import datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any


class MigrationLogger:
    """
    Logs migration progress, errors, and statistics.
    Supports: multiple log levels, structured logging, separate log files,
    rotating logs, and migration summary reports.
    """
    
    def __init__(
        self,
        log_dir: str = "logs",
        migration_name: str | None = None,
        log_level: str = "INFO",
        max_bytes: int = 10485760,  # 10MB
        backup_count: int = 5,
        console: bool = True
    ):
        self.console = console
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        
        self.migration_name = migration_name or f"migration_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        self.start_time = datetime.now()
        
        # Setup loggers
        self.main_logger = self._setup_logger(
            "migration",
            f"{self.log_dir}/migration.log",
            log_level,
            max_bytes,
            backup_count
        )
        
        self.error_logger = self._setup_logger(
            "errors",
            f"{self.log_dir}/errors.log",
            "ERROR",
            max_bytes,
            backup_count
        )
        
        self.data_logger = self._setup_logger(
            "data",
            f"{self.log_dir}/data_{self.migration_name}.log",
            "INFO",
            max_bytes,
            backup_count
        )
        
        # Statistics tracking
        self.stats = {
            "start_time": self.start_time.isoformat(),
            "migration_name": self.migration_name,
            "tables": {},
            "total_rows_read": 0,
            "total_rows_transformed": 0,
            "total_rows_inserted": 0,
            "total_rows_skipped": 0,
            "total_errors": 0,
            "errors_by_table": {},
            "warnings": []
        }
        
        # Log migration start
        self.log_info(f"Migration '{self.migration_name}' started")
        self.log_info(f"Log directory: {self.log_dir.absolute()}")
    
    def _setup_logger(
        self,
        name: str,
        filename: str,
        level: str,
        max_bytes: int,
        backup_count: int
    ) -> logging.Logger:
        """Setup a logger with file and console handlers."""
        logger = logging.getLogger(f"migration_{name}")
        logger.setLevel(getattr(logging, level.upper()))
        for old in list(logger.handlers):  # Remove (and close) existing handlers
            old.close()
            logger.removeHandler(old)
        
        # Create formatter
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        
        # File handler with rotation
        file_handler = RotatingFileHandler(
            filename,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8"
        )
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
        
        # Console handler (only for main logger)
        if name == "migration" and self.console:
            console_handler = logging.StreamHandler()
            console_handler.setFormatter(formatter)
            logger.addHandler(console_handler)
        
        return logger
    
    def log_info(self, message: str, table: str | None = None, data: dict | None = None):
        """Log info level message."""
        self.main_logger.info(self._format_message(message, table, data))
        self._track_stat("info", table, data)
    
    def log_warning(self, message: str, table: str | None = None, data: dict | None = None):
        """Log warning level message."""
        self.main_logger.warning(self._format_message(message, table, data))
        self.stats["warnings"].append({
            "timestamp": datetime.now().isoformat(),
            "table": table,
            "message": message,
            "data": data
        })
    
    def log_error(self, message: str, table: str | None = None, data: dict | None = None, exc_info: bool = False):
        """Log error level message."""
        self.error_logger.error(
            self._format_message(message, table, data),
            exc_info=exc_info
        )
        self.main_logger.error(self._format_message(message, table, data))
        
        # Track error statistics
        self.stats["total_errors"] += 1
        if table:
            if table not in self.stats["errors_by_table"]:
                self.stats["errors_by_table"][table] = 0
            self.stats["errors_by_table"][table] += 1
        
        # Log error detail
        error_detail = {
            "timestamp": datetime.now().isoformat(),
            "table": table,
            "message": message,
            "data": data
        }
        
        if exc_info:
            error_detail["traceback"] = traceback.format_exc()
        
        # Write to error log file
        with open(self.log_dir / f"error_details_{self.migration_name}.log", "a", encoding="utf-8") as f:
            f.write(json.dumps(error_detail) + "\n")
    
    def log_table_start(self, table: str, total_rows: int | None = None):
        """Log the start of table migration."""
        message = f"Starting migration of table: {table}"
        if total_rows:
            message += f" (estimated {total_rows} rows)"
        self.log_info(message, table=table)
        
        # Initialize table stats
        if table not in self.stats["tables"]:
            self.stats["tables"][table] = {
                "start_time": datetime.now().isoformat(),
                "rows_read": 0,
                "rows_transformed": 0,
                "rows_inserted": 0,
                "rows_skipped": 0,
                "errors": 0,
                "end_time": None,
                "duration": None
            }
    
    def log_table_progress(
        self,
        table: str,
        rows_read: int | None = None,
        rows_transformed: int | None = None,
        rows_inserted: int | None = None,
        rows_skipped: int | None = None,
        errors: int | None = None
    ):
        """Log progress for a table."""
        if table in self.stats["tables"]:
            stats = self.stats["tables"][table]
            if rows_read is not None:
                stats["rows_read"] = rows_read
                self.stats["total_rows_read"] += rows_read
            if rows_transformed is not None:
                stats["rows_transformed"] = rows_transformed
                self.stats["total_rows_transformed"] += rows_transformed
            if rows_inserted is not None:
                stats["rows_inserted"] = rows_inserted
                self.stats["total_rows_inserted"] += rows_inserted
            if rows_skipped is not None:
                stats["rows_skipped"] = rows_skipped
                self.stats["total_rows_skipped"] += rows_skipped
            if errors is not None:
                stats["errors"] = errors
        
        # Log progress
        self.data_logger.info(
            f"TABLE:{table} - "
            f"Read:{rows_read or 0} "
            f"Transformed:{rows_transformed or 0} "
            f"Inserted:{rows_inserted or 0} "
            f"Skipped:{rows_skipped or 0} "
            f"Errors:{errors or 0}"
        )
    
    def log_table_complete(self, table: str):
        """Log completion of table migration."""
        if table in self.stats["tables"]:
            stats = self.stats["tables"][table]
            stats["end_time"] = datetime.now().isoformat()
            if stats.get("start_time"):
                try:
                    if isinstance(stats["start_time"], str):
                        start = datetime.fromisoformat(stats["start_time"])
                    else:
                        start = stats["start_time"]
                    stats["duration"] = (datetime.now() - start).total_seconds()
                except (ValueError, TypeError):
                    stats["duration"] = None
        
        # Get stats safely
        table_stats = self.stats["tables"].get(table, {})
        inserted = table_stats.get("rows_inserted", 0) or 0
        skipped = table_stats.get("rows_skipped", 0) or 0
        errors = table_stats.get("errors", 0) or 0
        
        message = (
            f"Table {table} migration complete - "
            f"Inserted: {inserted}, "
            f"Skipped: {skipped}, "
            f"Errors: {errors}"
        )
        self.log_info(message, table=table)
    
    def log_batch_result(
        self,
        table: str,
        batch_number: int,
        inserted: int,
        failed: int,
        skipped: int,
        duration: float
    ):
        """Log batch processing results."""
        self.data_logger.info(
            f"BATCH:{table}:{batch_number} - "
            f"Inserted:{inserted} Failed:{failed} Skipped:{skipped} "
            f"Duration:{duration:.2f}s"
        )
        
        # Update table stats
        if table in self.stats["tables"]:
            stats = self.stats["tables"][table]
            stats["rows_inserted"] += inserted
            stats["rows_skipped"] += skipped
            self.stats["total_rows_inserted"] += inserted
            self.stats["total_rows_skipped"] += skipped
    
    def log_validation_error(self, table: str, row_id: Any, errors: list[str]):
        """Log validation errors for specific rows."""
        self.error_logger.warning(
            f"VALIDATION_ERROR - Table:{table} Row:{row_id} - {', '.join(errors)}"
        )
        
        # Write detailed validation error
        error_detail = {
            "timestamp": datetime.now().isoformat(),
            "type": "validation",
            "table": table,
            "row_id": str(row_id),
            "errors": errors
        }
        
        with open(self.log_dir / f"validation_errors_{self.migration_name}.log", "a", encoding="utf-8") as f:
            f.write(json.dumps(error_detail) + "\n")
    
    def log_relation_error(self, table: str, row_id: Any, relation: str, missing_value: Any):
        """Log relationship resolution errors."""
        error_msg = f"RELATION_ERROR - Table:{table} Row:{row_id} - {relation} missing: {missing_value}"
        self.error_logger.warning(error_msg)
        self.main_logger.warning(error_msg)
    
    def log_summary(self):
        """Log final migration summary."""
        end_time = datetime.now()
        total_duration = (end_time - self.start_time).total_seconds()
        
        summary = {
            "migration_name": self.migration_name,
            "start_time": self.start_time.isoformat(),
            "end_time": end_time.isoformat(),
            "total_duration_seconds": total_duration,
            "total_rows_read": self.stats.get("total_rows_read", 0),
            "total_rows_transformed": self.stats.get("total_rows_transformed", 0),
            "total_rows_inserted": self.stats.get("total_rows_inserted", 0),
            "total_rows_skipped": self.stats.get("total_rows_skipped", 0),
            "total_errors": self.stats.get("total_errors", 0),
            "tables": self.stats.get("tables", {}),
            "errors_by_table": self.stats.get("errors_by_table", {}),
            "warnings_count": len(self.stats.get("warnings", []))
        }
        
        # Log summary to console and file
        self.main_logger.info("=" * 80)
        self.main_logger.info("MIGRATION COMPLETE - SUMMARY")
        self.main_logger.info("=" * 80)
        self.main_logger.info(f"Total duration: {total_duration:.2f} seconds")
        self.main_logger.info(f"Total rows read: {summary['total_rows_read']}")
        self.main_logger.info(f"Total rows transformed: {summary['total_rows_transformed']}")
        self.main_logger.info(f"Total rows inserted: {summary['total_rows_inserted']}")
        self.main_logger.info(f"Total rows skipped: {summary['total_rows_skipped']}")
        self.main_logger.info(f"Total errors: {summary['total_errors']}")
        self.main_logger.info(f"Tables processed: {len(summary['tables'])}")
        
        # Write summary to JSON file
        summary_path = self.log_dir / f"summary_{self.migration_name}.json"
        with open(summary_path, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2, default=str)
        
        # Log individual table summaries with null handling
        for table, stats in summary["tables"].items():
            duration = stats.get("duration", 0)
            if duration is None:
                duration = 0
            rows_inserted = stats.get("rows_inserted", 0) or 0
            rows_skipped = stats.get("rows_skipped", 0) or 0
            errors = stats.get("errors", 0) or 0
            self.main_logger.info(
                f"  {table}: {rows_inserted} inserted, "
                f"{rows_skipped} skipped, "
                f"{errors} errors - {duration:.2f}s"
            )
        
        self.main_logger.info("=" * 80)
        
        # Close log files
        self._close_loggers()
    
    def _format_message(self, message: str, table: str | None = None, data: dict | None = None) -> str:
        """Format log message with optional table and data."""
        parts = []
        if table:
            parts.append(f"[{table}]")
        parts.append(message)
        if data:
            parts.append(f"DATA:{json.dumps(data, default=str)}")
        return " - ".join(parts)
    
    def _track_stat(self, level: str, table: str | None = None, data: dict | None = None):
        """Track basic statistics."""
        if table and table not in self.stats["tables"]:
            self.stats["tables"][table] = {
                "start_time": None,
                "rows_read": 0,
                "rows_transformed": 0,
                "rows_inserted": 0,
                "rows_skipped": 0,
                "errors": 0,
                "end_time": None,
                "duration": None
            }
    
    def _close_loggers(self):
        """Close all log handlers."""
        for logger_name in ["migration", "errors", "data"]:
            logger = logging.getLogger(f"migration_{logger_name}")
            for handler in logger.handlers:
                handler.close()
                logger.removeHandler(handler)
    
    def log_row_sample(
        self,
        table: str,
        source_row: dict,
        dest_row: dict,
        sample_count: int = 5
    ):
        """
        Log sample of source and destination rows for verification.
        Useful for debugging transformation logic.
        """
        self.data_logger.info(f"SAMPLE - Table:{table}")
        self.data_logger.info(f"  Source: {json.dumps(source_row, default=str)}")
        self.data_logger.info(f"  Dest:   {json.dumps(dest_row, default=str)}")
    
    def log_performance_metrics(
        self,
        table: str,
        extract_time: float,
        transform_time: float,
        load_time: float,
        total_time: float,
        rows_processed: int
    ):
        """Log detailed performance metrics."""
        self.data_logger.info(
            f"PERFORMANCE:{table} - "
            f"Extract:{extract_time:.2f}s "
            f"Transform:{transform_time:.2f}s "
            f"Load:{load_time:.2f}s "
            f"Total:{total_time:.2f}s "
            f"Rows:{rows_processed} "
            f"Speed:{rows_processed / total_time if total_time > 0 else 0:.0f} rows/sec"
        )


# Convenience function to get logger instance
def get_migration_logger(
    log_dir: str = "logs",
    migration_name: str | None = None,
    **kwargs
) -> MigrationLogger:
    """Factory function to create a MigrationLogger instance."""
    return MigrationLogger(log_dir, migration_name, **kwargs)