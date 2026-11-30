import math
import os
import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from ._files import atomic_write_json, corrupt_file_error, load_json_file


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
        """Load state from file.

        A file that exists but cannot be read, or has the wrong structure, is an
        error and is left untouched. Optional keys missing from older files get
        their defaults.
        """
        if not os.path.exists(self.state_file):
            return self._default_state()
        data = load_json_file(self.state_file, "migration state")
        reason = self._structure_problem(data)
        if reason:
            raise corrupt_file_error(self.state_file, "migration state", reason)
        state = self._default_state()
        state.update(data)
        return state

    @staticmethod
    def _structure_problem(data: Any) -> str | None:
        if not isinstance(data, dict):
            return "expected a JSON object"
        completed = data.get("completed_tables", [])
        if not isinstance(completed, list) or not all(isinstance(t, str) for t in completed):
            return "'completed_tables' must be a list of table names"
        progress = data.get("table_progress", {})
        if not isinstance(progress, dict) or not all(isinstance(v, dict) for v in progress.values()):
            return "'table_progress' must be an object of per-table objects"
        current = data.get("current_table")
        if current is not None and not isinstance(current, str):
            return "'current_table' must be a table name or null"
        for name, entry in progress.items():
            boundary = entry.get("boundary")
            if boundary is None:
                continue
            if (
                not isinstance(boundary, dict)
                or not isinstance(boundary.get("at_keys", []), list)
                or not isinstance(boundary.get("null_keys", []), list)
            ):
                return f"'table_progress.{name}.boundary' must be an object of key lists"
        return None
    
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
        """Save state to file (atomically: a crash never leaves a truncated file)."""
        self.state["last_updated"] = datetime.now().isoformat()
        atomic_write_json(self.state_file, self.state, indent=2)
    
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
        # belongs to; progress without a value never touches either. A value
        # saved this way has no boundary keys, so any older ones are dropped.
        if last_value is not None:
            self.state["table_progress"][table]["last_value"] = serialize_checkpoint(last_value)
            self.state["table_progress"][table]["incremental_column"] = incremental_column
            self.state["table_progress"][table].pop("boundary", None)
        
        self.state["current_table"] = table
        self.save()

    def save_incremental(
        self,
        table: str,
        rows_processed: int,
        column: str,
        primary_key: str | None,
        last_value: Any,
        at_keys,
        null_keys,
        nulls_done: bool,
    ):
        """Save an incremental checkpoint together with its boundary, in one write.

        ``at_keys`` are the source keys of the rows at ``last_value`` that are really
        in the destination, ``null_keys`` those of rows with a NULL value, and
        ``nulls_done`` says the NULL rows of a table without a key were read.
        ``last_value`` may be None (no row has a value yet).
        """
        progress = self.state["table_progress"].setdefault(table, {})
        progress.update({
            "rows_processed": rows_processed,
            "last_updated": datetime.now().isoformat(),
            "incremental_column": column,
            "boundary": {
                "version": 2,
                "primary_key": primary_key,
                "at_keys": sorted(at_keys),
                "null_keys": sorted(null_keys),
                "nulls_done": bool(nulls_done),
            },
        })
        if last_value is None:
            progress.pop("last_value", None)
        else:
            progress["last_value"] = serialize_checkpoint(last_value)
        self.state["current_table"] = table
        self.save()

    def get_incremental(self, table: str, column: str, primary_key: str | None) -> dict:
        """What is saved for an incremental load of ``table`` on ``column``.

        Returns ``last_value``, ``known`` (the boundary keys were saved for this
        column and key, so they can be trusted), ``at_keys``, ``null_keys`` and
        ``nulls_done``. State written before boundary keys existed has a
        ``last_value`` but ``known`` False; a column or key that changed counts as
        not saved at all, and keys of another key column are never used.
        """
        empty = {"last_value": None, "known": False, "at_keys": set(),
                 "null_keys": set(), "nulls_done": False}
        progress = self.state["table_progress"].get(table)
        if not progress or progress.get("incremental_column") != column:
            return empty
        result = dict(empty, last_value=progress.get("last_value"))
        boundary = progress.get("boundary")
        if (
            isinstance(boundary, dict)
            and boundary.get("version") == 2
            and boundary.get("primary_key") == primary_key
        ):
            result.update(
                known=True,
                at_keys={str(k) for k in boundary.get("at_keys", [])},
                null_keys={str(k) for k in boundary.get("null_keys", [])},
                nulls_done=bool(boundary.get("nulls_done")),
            )
        return result
    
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