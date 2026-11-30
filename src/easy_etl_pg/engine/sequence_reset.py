"""Reset PostgreSQL serial sequences after bulk loads.

Security note: table and sequence names are interpolated into SQL text; they
must come from trusted input (e.g. a table list file you control).
"""

import logging

from ..database.identifiers import escape_colons


class SequenceResetter:
    """
    Resets PostgreSQL sequences for specified tables.
    Uses the PostgreSQL catalog to find sequences; never guesses by name.
    """
    
    def __init__(self, destination_db):
        self.destination = destination_db
        self.logger = logging.getLogger(__name__)
    
    def reset_sequences(self, tables: list[str]) -> dict[str, list]:
        """
        Reset sequences for a list of tables.
        
        Returns:
            {
                "success": [(table, new_value), ...],
                "failed": [(table, error), ...],
                "skipped": [table, ...]
            }
        """
        results = {
            "success": [],
            "failed": [],
            "skipped": []
        }
        
        for table in tables:
            try:
                result = self._reset_sequence_for_table(table)
                results["success"].append((table, result))
                self.logger.info("Reset sequence for: %s -> %s", table, result)
            except Exception as e:  # noqa: BLE001
                error_msg = str(e)
                # Check if it's a "skipped" case
                if "already set" in error_msg.lower():
                    results["skipped"].append(table)
                    self.logger.info(f"Skipped (already up-to-date): {table}")
                else:
                    results["failed"].append((table, error_msg))
                    self.logger.warning("Failed: %s - %s", table, error_msg)
        
        return results
    
    def _reset_sequence_for_table(self, table: str) -> int:
        """
        Advance the sequence behind a table's ID column and return its next value.

        The sequence is never moved backwards, and any lookup failure is raised
        instead of being treated as zero.
        """
        # One resolved name for the whole reset: quoted, schema and search_path as in SQL.
        table = self._resolve(table)
        column = self._get_id_column(table)
        if not column:
            raise ValueError(f"No 'id' column or single-column primary key found for table: {table}")

        sequence_name = self._get_sequence_name(table, column)
        if not sequence_name:
            raise ValueError(f"Sequence not found for table: {table} (column: {column})")

        max_id = self._get_max_id(table, column)
        new_value = max_id + 1
        next_value = self._get_next_value(sequence_name)

        if next_value >= new_value:
            raise ValueError(f"Sequence already set to {next_value} (max_id: {max_id})")

        self._set_sequence_value(sequence_name, new_value)

        return new_value

    def _resolve(self, table: str) -> str:
        """The table as quoted identifier text (a bound value, never SQL text)."""
        func = getattr(self.destination, "table_name", None)
        return func(table) if callable(func) else table

    def _table_sql(self, table: str) -> str:
        """``table`` (already resolved) as SQL text."""
        return escape_colons(table)

    def _get_id_column(self, table: str) -> str | None:
        """Return 'id' if the table has it, otherwise its single-column primary key."""
        id_query = """
            SELECT a.attname AS column_name
            FROM pg_attribute a
            WHERE a.attrelid = CAST(:table AS regclass)
            AND a.attname = 'id' AND a.attnum > 0 AND NOT a.attisdropped
        """
        if self.destination.fetch(id_query, {"table": table}):
            return "id"

        pk_query = """
            SELECT a.attname AS column_name
            FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = CAST(:table AS regclass)
            AND i.indisprimary
        """
        result = self.destination.fetch(pk_query, {"table": table})
        return result[0]["column_name"] if len(result) == 1 else None

    def _get_sequence_name(self, table: str, column: str) -> str | None:
        """
        Find the sequence PostgreSQL itself links to the column.

        Sequences are never matched by name: a similar name can belong to
        another table.
        """
        # Serial, identity and OWNED BY sequences.
        result = self.destination.fetch(
            "SELECT pg_get_serial_sequence(:table, :column) AS sequence_name",
            {"table": table, "column": column},
        )
        if result and result[0]["sequence_name"]:
            return result[0]["sequence_name"]

        # Sequences that are not owned by the column but are used by its default.
        default_query = """
            SELECT DISTINCT CAST(CAST(s.oid AS regclass) AS text) AS sequence_name
            FROM pg_attrdef d
            JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
            JOIN pg_depend dep ON dep.classid = CAST('pg_attrdef' AS regclass)
                AND dep.objid = d.oid
                AND dep.refclassid = CAST('pg_class' AS regclass)
            JOIN pg_class s ON s.oid = dep.refobjid AND s.relkind = 'S'
            WHERE d.adrelid = CAST(:table AS regclass)
            AND a.attname = :column
        """
        result = self.destination.fetch(default_query, {"table": table, "column": column})
        return result[0]["sequence_name"] if len(result) == 1 else None

    def _get_max_id(self, table: str, column: str) -> int:
        """Get the maximum ID in the table (0 only when the table is empty)."""
        quoted = escape_colons('"' + column.replace('"', '""') + '"')
        result = self.destination.fetch(
            f"SELECT COALESCE(MAX({quoted}), 0) AS max_id FROM {self._table_sql(table)}"
        )
        return int(result[0]["max_id"])

    def _get_next_value(self, sequence_name: str) -> int:
        """Get the lowest value the next nextval() call could return."""
        result = self.destination.fetch(
            f"SELECT last_value, is_called FROM {escape_colons(sequence_name)}"
        )
        last_value = int(result[0]["last_value"])
        return last_value + 1 if result[0]["is_called"] else last_value

    def _set_sequence_value(self, sequence_name: str, new_value: int) -> None:
        """
        Set the sequence to a new value using setval with false flag.
        The false flag means the very next nextval() call will return exactly new_value.
        """
        # Use setval with third parameter = false
        # This means the next call to nextval() will return new_value
        query = "SELECT setval(:seq_name, :new_value, false)"
        self.destination.execute(
            query, 
            {"seq_name": sequence_name, "new_value": new_value}
        )
        self.logger.info(f"  Set sequence {sequence_name} to next value: {new_value}")
    
    def reset_all_sequences(self, tables: list[str]) -> dict:
        """
        Reset sequences for all tables with progress tracking.
        """
        total = len(tables)
        results = {
            "success": [],
            "failed": [],
            "skipped": []
        }
        
        self.logger.info("Resetting sequences for %d tables...", total)
        
        for idx, table in enumerate(tables, 1):
            self.logger.info("[%d/%d] Processing: %s", idx, total, table)
            try:
                result = self._reset_sequence_for_table(table)
                results["success"].append((table, result))
                self.logger.info(f"  Reset to: {result}")
            except ValueError as e:
                if "already set" in str(e).lower():
                    results["skipped"].append(table)
                    self.logger.info(f"  Skipped: {e}")
                else:
                    results["failed"].append((table, str(e)))
                    self.logger.warning("Failed: %s", e)
            except Exception as e:  # noqa: BLE001
                results["failed"].append((table, str(e)))
                self.logger.warning("Failed: %s", e)
        
        return results
    
    def list_sequences(self, pattern: str | None = None) -> list[str]:
        """
        List all sequences or sequences matching a pattern.
        Useful for debugging.
        """
        query = """
            SELECT sequence_schema, sequence_name
            FROM information_schema.sequences
        """
        params = {}
        if pattern:
            query += " WHERE sequence_name ILIKE :pattern"
            params["pattern"] = f"%{pattern}%"
        
        query += " ORDER BY sequence_name"
        
        result = self.destination.fetch(query, params)
        return [f"{r['sequence_schema']}.{r['sequence_name']}" if r['sequence_schema'] != 'public' else r['sequence_name'] for r in result]