import json
import os
from typing import Any


class IDMapper:
    """
    Stores and retrieves source-to-destination primary key mappings.
    Supports in-memory and persistent storage for resume capability.
    """
    
    def __init__(self, storage_file: str = "state/id_mappings.json"):
        self.storage_file = storage_file
        self.mappings = {}  # {source_table: {source_pk: dest_pk}}
        self._load_from_storage()
    
    def store_mapping(self, source_table: str, source_pk: Any, dest_pk: Any):
        """Store a single ID mapping."""
        if source_table not in self.mappings:
            self.mappings[source_table] = {}
        self.mappings[source_table][str(source_pk)] = dest_pk
    
    def get_destination_id(self, source_table: str, source_pk: Any) -> Any | None:
        """Retrieve destination ID for a given source table and PK."""
        if source_table in self.mappings:
            return self.mappings[source_table].get(str(source_pk))
        return None
    
    def get_all_mappings(self, source_table: str) -> dict:
        """Get all mappings for a source table."""
        return self.mappings.get(source_table, {})
    
    def _load_from_storage(self):
        """Load mappings from persistent storage."""
        if os.path.exists(self.storage_file):
            try:
                with open(self.storage_file, "r", encoding="utf-8") as f:
                    self.mappings = json.load(f)
            except (json.JSONDecodeError, FileNotFoundError, OSError):
                self.mappings = {}
        else:
            self.mappings = {}
    
    def save(self):
        """Save mappings to persistent storage."""
        os.makedirs(os.path.dirname(self.storage_file) or ".", exist_ok=True)
        with open(self.storage_file, "w", encoding="utf-8") as f:
            json.dump(self.mappings, f, indent=2, default=str)
    
    def clear(self):
        """Clear all mappings."""
        self.mappings = {}
        self.save()
    
    def clear_table(self, source_table: str):
        """Clear mappings for a specific table."""
        if source_table in self.mappings:
            del self.mappings[source_table]
            self.save()