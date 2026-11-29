import json
import math
import os
import tempfile
import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any


def serialize_checkpoint(value: Any) -> Any:
    """Return a JSON-safe form of an incremental checkpoint value.

    The result is what gets written to the state file and later bound as the
    ``last_value`` query parameter, so it must be something PostgreSQL can
    compare against the column: ISO-8601 text for dates and timestamps, the
    exact decimal text for Decimal, the canonical text for UUID.
    """
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("A NaN or infinite value cannot be used as an incremental checkpoint")
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (Decimal, uuid.UUID)):
        return str(value)
    raise ValueError(
        f"A value of type {type(value).__name__} cannot be used as an incremental checkpoint"
    )


class MigrationState:
    """
    Tracks migration progress and enables resume functionality.
    """
    
    def __init__(self, state_file: str = "state/migration_state.json"):
        self.state_file = state_file
        self.state = self._load_state()
    
    def _load_state(self) -> dict:
        """Load state from file."""
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, "r", encoding="utf-8") as f:
                    return json.load(f)
            except json.JSONDecodeError:
                return self._default_state()
        return self._default_state()
    
    def _default_state(self) -> dict:
        """Return default state."""
        return {
            "migration_id": datetime.now().strftime("%Y%m%d_%H%M%S"),
            "start_time": datetime.now().isoformat(),
            "completed_tables": [],
            "current_table": None,
            "table_progress": {},
            "last_updated": datetime.now().isoformat()
        }
    
    def save(self):
        """Save state to file."""
        self.state["last_updated"] = datetime.now().isoformat()
        directory = os.path.dirname(self.state_file) or "."
        os.makedirs(directory, exist_ok=True)
        # Write a temp file in the same directory, then replace: a crash or a
        # serialisation error can never leave a truncated state file behind.
        fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".state_", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(self.state, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.state_file)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
    
    def mark_completed(self, table: str):
        """Mark a table as completed."""
        if table not in self.state["completed_tables"]:
            self.state["completed_tables"].append(table)
        self.state["current_table"] = None
        self.save()
    
    def clear_completed(self, tables: list[str]):
        """Remove the completed mark of the given tables only and persist that.

        Progress, checkpoints and the other tables are left alone.
        """
        completed = self.state.get("completed_tables", [])
        remaining = [t for t in completed if t not in set(tables)]
        if len(remaining) != len(completed):
            self.state["completed_tables"] = remaining
            self.save()

    def update_progress(
        self,
        table: str,
        rows_processed: int,
        last_value: Any = None,
        incremental_column: str | None = None
    ):
        """Update progress for a table."""
        if table not in self.state["table_progress"]:
            self.state["table_progress"][table] = {}
        
        self.state["table_progress"][table].update({
            "rows_processed": rows_processed,
            "last_updated": datetime.now().isoformat()
        })
        
        # A checkpoint value is always stored together with the column it
        # belongs to; progress without a value never touches either.
        if last_value is not None:
            self.state["table_progress"][table]["last_value"] = serialize_checkpoint(last_value)
            self.state["table_progress"][table]["incremental_column"] = incremental_column
        
        self.state["current_table"] = table
        self.save()
    
    def get_last_value(self, table: str, column: str) -> Any | None:
        """Get the checkpoint for ``column``; a value saved for another column is ignored."""
        progress = self.state["table_progress"].get(table)
        if progress and progress.get("incremental_column") == column:
            return progress.get("last_value")
        return None
    
    def get_completed_tables(self) -> list[str]:
        """Get list of completed tables."""
        return self.state.get("completed_tables", [])
    
    def get_last_completed(self) -> str | None:
        """Get the last completed table."""
        completed = self.get_completed_tables()
        return completed[-1] if completed else None
    
    def reset(self):
        """Reset migration state."""
        self.state = self._default_state()
        self.save()
    
    def is_completed(self, table: str) -> bool:
        """Check if a table is completed."""
        return table in self.get_completed_tables()