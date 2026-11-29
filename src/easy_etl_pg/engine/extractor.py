"""Reads data from the source database.

Security note: table, column, filter-key and ``where_clause`` text is
interpolated into SQL. These come from trusted schema files and must never
be built from end-user input. Filter values are bound parameters.
"""

import logging
import time
from collections.abc import Callable, Generator
from typing import Any


class Extractor:
    """
    Reads data from the source database.
    Supports: full table extraction, incremental extraction, chunking,
    streaming, filtering, sorting, and progress tracking.
    """
    
    def __init__(
        self,
        source_db,
        chunk_size: int = 10000,
        on_progress: Callable | None = None
    ):
        self.source = source_db
        self.chunk_size = chunk_size
        self.on_progress = on_progress
        self.logger = logging.getLogger(__name__)
        
        # Statistics
        self.total_extracted = 0
        self.total_time = 0
        self.chunk_times = []
        self._column_type_cache = {}
    
    def extract(
        self,
        schema: dict,
        filters: dict[str, Any] | None = None,
        order_by: list[str] | None = None,
        columns: list[str] | None = None,
        where_clause: str | None = None,
        where_params: dict[str, Any] | None = None,
        incremental: bool = False,
        last_value: Any = None,
        incremental_column: str | None = None
    ) -> list[dict[str, Any]]:
        """
        Extract data from source table based on schema.
        Returns all rows (cautious for large datasets).
        """
        start_time = time.time()
        
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")
        
        # Build query
        query, params = self._build_query(
            table, 
            schema, 
            filters, 
            order_by, 
            columns,
            where_clause,
            where_params,
            incremental,
            last_value,
            incremental_column
        )
        
        self.logger.info(f"Extracting from {table} - Query: {query[:200]}...")
        
        try:
            rows = self.source.fetch(query, params)
            
            elapsed = time.time() - start_time
            self.total_extracted += len(rows)
            self.total_time += elapsed
            self.chunk_times.append(elapsed)
            
            # Progress callback
            if self.on_progress:
                self.on_progress({
                    "table": table,
                    "rows_extracted": len(rows),
                    "total_extracted": self.total_extracted,
                    "time": elapsed,
                    "speed": len(rows) / elapsed if elapsed > 0 else 0
                })
            
            self.logger.info(f"Extracted {len(rows)} rows from {table} in {elapsed:.2f}s")
            return rows
            
        except Exception as e:
            self.logger.error(f"Extraction failed for {table}: {e}")
            raise
    
    def extract_chunked(
        self,
        schema: dict,
        filters: dict[str, Any] | None = None,
        order_by: list[str] | None = None,
        columns: list[str] | None = None,
        where_clause: str | None = None,
        where_params: dict[str, Any] | None = None,
        incremental: bool = False,
        last_value: Any = None,
        incremental_column: str | None = None,
        chunk_size: int | None = None
    ) -> Generator[list[dict[str, Any]], None, None]:
        """
        Extract data in chunks using OFFSET/LIMIT or keyset pagination.
        Yields chunks of rows for memory-efficient processing.
        """
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")
        
        chunk_size = chunk_size or self.chunk_size
        
        # Determine pagination strategy
        pk_column = schema.get("primary_key")
        
        if incremental and incremental_column:
            # Use keyset pagination for incremental extraction
            yield from self._extract_incremental_chunked(
                table, schema, incremental_column, last_value,
                filters, order_by, columns, where_clause, where_params, chunk_size
            )
        elif pk_column:
            # Use keyset pagination with primary key
            yield from self._extract_keyset_chunked(
                table, schema, pk_column, filters, order_by, 
                columns, where_clause, where_params, chunk_size
            )
        else:
            # Fallback to OFFSET/LIMIT pagination
            yield from self._extract_offset_chunked(
                table, schema, filters, order_by, 
                columns, where_clause, where_params, chunk_size
            )
    
    def _extract_offset_chunked(
        self,
        table: str,
        schema: dict,
        filters: dict[str, Any],
        order_by: list[str],
        columns: list[str],
        where_clause: str,
        where_params: dict[str, Any],
        chunk_size: int
    ) -> Generator[list[dict[str, Any]], None, None]:
        """Extract using OFFSET/LIMIT pagination (simple but can be slow for large datasets)."""
        offset = 0
        
        while True:
            # Build query with OFFSET and LIMIT
            order_clause = self._build_order_clause(order_by)
            filter_clause = self._build_filter_clause(filters)
            where_parts = []
            if filter_clause:
                where_parts.append(filter_clause.replace("WHERE ", "", 1))
            if where_clause:
                where_parts.append(f"({where_clause})")
            where_str = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
            
            query = f"""
                SELECT {self._build_select_columns(table, columns or ["*"])}
                FROM {table}
                {where_str}
                {order_clause}
                LIMIT {chunk_size} OFFSET {offset}
            """
            
            params = self._build_filter_params(filters, where_params)
            
            rows = self.source.fetch(query, params)
            
            if not rows:
                break
            
            yield rows
            
            offset += chunk_size
    
    def _extract_keyset_chunked(
        self,
        table: str,
        schema: dict,
        pk_column: str,
        filters: dict[str, Any],
        order_by: list[str],
        columns: list[str],
        where_clause: str,
        where_params: dict[str, Any],
        chunk_size: int
    ) -> Generator[list[dict[str, Any]], None, None]:
        """
        Extract using keyset pagination (efficient for large datasets).
        Uses WHERE id > last_id pattern.
        """
        last_value = None
        
        while True:
            # Build query
            filter_clause = self._build_filter_clause(filters)
            order_clause = self._build_order_clause(order_by or [pk_column])
            
            # Add keyset condition
            where_parts = []
            if filter_clause:
                where_parts.append(filter_clause.replace("WHERE ", ""))
            
            if last_value is not None:
                where_parts.append(f"{pk_column} > :last_value")
            
            if where_clause:
                where_parts.append(f"({where_clause})")
            
            where_str = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
            
            query = f"""
                SELECT {self._build_select_columns(table, columns or ["*"])}
                FROM {table}
                {where_str}
                {order_clause}
                LIMIT {chunk_size}
            """
            
            params = self._build_filter_params(filters, where_params)
            if last_value is not None:
                params["last_value"] = last_value
            
            rows = self.source.fetch(query, params)
            
            if not rows:
                break
            
            yield rows
            
            # Get last value for next iteration
            if rows:
                last_value = rows[-1].get(pk_column)
                if last_value is None and len(rows) >= chunk_size:
                    raise ValueError(
                        f"Primary key column '{pk_column}' missing from extracted rows of "
                        f"{table}; include it in extract_columns for keyset pagination"
                    )
            
            # Check if we got less than chunk_size (last chunk)
            if len(rows) < chunk_size:
                break
    
    def _extract_incremental_chunked(
        self,
        table: str,
        schema: dict,
        incremental_column: str,
        last_value: Any,
        filters: dict[str, Any],
        order_by: list[str],
        columns: list[str],
        where_clause: str,
        where_params: dict[str, Any],
        chunk_size: int
    ) -> Generator[list[dict[str, Any]], None, None]:
        """
        Extract incrementally based on a column (e.g., created_at, id).
        Only extracts rows where incremental_column > last_value.

        Rows are always ordered by the raw incremental column first, then by
        the primary key so OFFSET paging is stable across ties, and only then
        by any user-supplied order. Columns are table-qualified so PostgreSQL
        orders by the stored column, not by a ``col::text AS col`` output alias.
        """
        qualified = f"{table}.{incremental_column}"
        sort_keys = [f"{qualified} ASC NULLS LAST"]
        pk_column = schema.get("primary_key")
        if pk_column and pk_column != incremental_column:
            sort_keys.append(f"{table}.{pk_column}")
        for key in order_by or []:
            if key not in (incremental_column, pk_column):
                sort_keys.append(key)
        order_clause = self._build_order_clause(sort_keys)
        filter_clause = self._build_filter_clause(filters)
        
        where_parts = []
        if filter_clause:
            where_parts.append(filter_clause.replace("WHERE ", ""))
        
        if last_value is not None:
            where_parts.append(f"{qualified} > :last_value")
        
        # Add custom where clause
        if where_clause:
            where_parts.append(f"({where_clause})")
        
        where_str = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        
        query = f"""
            SELECT {self._build_select_columns(table, columns or ["*"])}
            FROM {table}
            {where_str}
            {order_clause}
        """
        
        params = self._build_filter_params(filters, where_params)
        if last_value is not None:
            params["last_value"] = last_value
        
        # Now chunk the incremental results
        offset = 0
        while True:
            chunk_query = query + f" LIMIT {chunk_size} OFFSET {offset}"
            rows = self.source.fetch(chunk_query, params)
            
            if not rows:
                break
            
            if incremental_column not in rows[0]:
                raise ValueError(
                    f"Incremental column '{incremental_column}' is missing from the extracted "
                    f"rows of {table}; include it in extract_columns"
                )
            
            yield rows
            offset += chunk_size
    
    def extract_single(
        self,
        schema: dict,
        row_id: Any,
        pk_column: str | None = None
    ) -> dict[str, Any] | None:
        """Extract a single row by ID."""
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")
        
        pk_column = pk_column or schema.get("primary_key", "id")
        
        query = f"SELECT * FROM {table} WHERE {pk_column} = :id"
        rows = self.source.fetch(query, {"id": row_id})
        
        return rows[0] if rows else None
    
    def get_count(self, schema: dict, filters: dict[str, Any] | None = None, 
              where_clause: str | None = None, where_params: dict[str, Any] | None = None) -> int:
        """Get total row count for a table."""
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")
        
        filter_clause = self._build_filter_clause(filters)
        where_parts = []
        if filter_clause:
            where_parts.append(filter_clause.replace("WHERE ", "", 1))
        if where_clause:
            where_parts.append(f"({where_clause})")
        where_clause = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        
        query = f"SELECT COUNT(*) as count FROM {table} {where_clause}"
        params = self._build_filter_params(filters, where_params)
        
        try:
            result = self.source.fetch(query, params)
            return result[0]["count"] if result else 0
        except Exception as e:  # noqa: BLE001
            self.logger.warning(f"Failed to get count for {table}: {e}")
            return 0
    
    def _build_query(
        self,
        table: str,
        schema: dict,
        filters: dict[str, Any],
        order_by: list[str],
        columns: list[str],
        where_clause: str,
        where_params: dict[str, Any],
        incremental: bool,
        last_value: Any,
        incremental_column: str
    ) -> tuple:
        """Build SQL query for extraction."""
        # Build SELECT clause
        select_clause = self._build_select_columns(table, columns or ["*"])
        
        # Build WHERE clause
        filter_clause = self._build_filter_clause(filters)
        
        # Build ORDER BY clause
        order_clause = self._build_order_clause(order_by)
        
        # Combine WHERE clauses
        where_parts = []
        if filter_clause:
            where_parts.append(filter_clause.replace("WHERE ", ""))
        
        if incremental and incremental_column and last_value is not None:
            where_parts.append(f"{incremental_column} > :last_value")
        
        if where_clause:
            where_parts.append(f"({where_clause})")
        
        where_str = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
        
        # Build final query
        query = f"""
            SELECT {select_clause}
            FROM {table}
            {where_str}
            {order_clause}
        """
        
        # Build parameters
        params = self._build_filter_params(filters, where_params)
        if incremental and incremental_column and last_value is not None:
            params["last_value"] = last_value
        
        return query, params
    
    def _build_select_columns(self, table: str | None, columns: list[str]) -> str:
        """Build SELECT column list and cast date/time columns to text."""
        if columns == ["*"]:
            if not table:
                return "*"
            column_types = self._get_column_types(table)
            select_parts = []
            for column_name, data_type in column_types.items():
                if self._should_cast_to_text(data_type):
                    select_parts.append(f"{column_name}::text AS {column_name}")
                else:
                    select_parts.append(column_name)
            return ", ".join(select_parts) if select_parts else "*"

        if not table:
            return ", ".join(columns)

        column_types = self._get_column_types(table)
        select_parts = []
        for column in columns:
            data_type = column_types.get(column)
            if self._should_cast_to_text(data_type):
                select_parts.append(f"{column}::text AS {column}")
            else:
                select_parts.append(column)
        return ", ".join(select_parts)

    def _get_column_types(self, table: str) -> dict[str, str]:
        """Return source column data types for a table."""
        if table in self._column_type_cache:
            return self._column_type_cache[table]

        query = """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_name = :table
              AND table_schema NOT IN ('information_schema', 'pg_catalog')
            ORDER BY ordinal_position
        """
        rows = self.source.fetch(query, {"table": table})
        column_types = {row["column_name"]: row["data_type"] for row in rows}
        self._column_type_cache[table] = column_types
        return column_types

    def _should_cast_to_text(self, data_type: str | None) -> bool:
        """Return True for source types that can break psycopg on invalid values."""
        if not data_type:
            return False

        normalized = data_type.lower()
        return normalized in {
            "date",
            "timestamp without time zone",
            "timestamp with time zone",
            "time without time zone",
            "time with time zone",
            "interval",
        }
    
    def _build_filter_clause(self, filters: dict[str, Any]) -> str:
        """Build WHERE clause from filters."""
        if not filters:
            return ""
        
        conditions = []
        for key, value in filters.items():
            if isinstance(value, (list, tuple)):
                # IN clause
                placeholders = [f":{key}_{i}" for i in range(len(value))]
                conditions.append(f"{key} IN ({', '.join(placeholders)})")
            elif value is None:
                # IS NULL
                conditions.append(f"{key} IS NULL")
            else:
                # Equality
                conditions.append(f"{key} = :{key}")
        
        if conditions:
            return f"WHERE {' AND '.join(conditions)}"
        return ""
    
    def _build_filter_params(self, filters: dict[str, Any], where_params: dict[str, Any]) -> dict:
        """Build parameter dictionary from filters."""
        params = {}
        
        if filters:
            for key, value in filters.items():
                if isinstance(value, (list, tuple)):
                    for i, item in enumerate(value):
                        params[f"{key}_{i}"] = item
                elif value is not None:
                    params[key] = value
        
        if where_params:
            params.update(where_params)
        
        return params
    
    def _build_order_clause(self, order_by: list[str]) -> str:
        """Build ORDER BY clause."""
        if not order_by:
            return ""
        return f"ORDER BY {', '.join(order_by)}"
    
    def get_extraction_progress(self, schema: dict) -> dict:
        """Get extraction progress statistics."""
        total_rows = self.get_count(schema)
        
        return {
            "table": schema.get("source_table"),
            "total_rows": total_rows,
            "rows_extracted": self.total_extracted,
            "percentage": (self.total_extracted / total_rows * 100) if total_rows > 0 else 0,
            "time": self.total_time,
            "avg_speed": self.total_extracted / self.total_time if self.total_time > 0 else 0
        }
    
    def reset_statistics(self):
        """Reset extractor statistics."""
        self.total_extracted = 0
        self.total_time = 0
        self.chunk_times = []
    
    def extract_with_validation(
        self,
        schema: dict,
        filters: dict[str, Any] | None = None,
        order_by: list[str] | None = None,
        columns: list[str] | None = None,
        validate_func: Callable | None = None
    ) -> tuple:
        """
        Extract data and optionally validate each row.
        Returns (valid_rows, invalid_rows).
        """
        rows = self.extract(schema, filters, order_by, columns)
        
        if not validate_func:
            return rows, []
        
        valid_rows = []
        invalid_rows = []
        
        for row in rows:
            if validate_func(row):
                valid_rows.append(row)
            else:
                invalid_rows.append(row)
        
        return valid_rows, invalid_rows
    
    def get_sample(
        self,
        schema: dict,
        sample_size: int = 10,
        filters: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        """Extract a sample of rows for inspection."""
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")
        
        filter_clause = self._build_filter_clause(filters)
        
        query = f"SELECT * FROM {table} {filter_clause} LIMIT {sample_size}"
        params = self._build_filter_params(filters, None)
        
        return self.source.fetch(query, params)
    
    def extract_distinct_values(
        self,
        schema: dict,
        column: str,
        filters: dict[str, Any] | None = None
    ) -> list[Any]:
        """Extract distinct values from a column."""
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")
        
        filter_clause = self._build_filter_clause(filters)
        
        query = f"""
            SELECT DISTINCT {column}
            FROM {table}
            {filter_clause}
            ORDER BY {column}
        """
        params = self._build_filter_params(filters, None)
        
        results = self.source.fetch(query, params)
        return [row[column] for row in results]
    
    def extract_chunked_with_callback(
        self,
        schema: dict,
        callback: Callable[[list[dict]], None],
        filters: dict[str, Any] | None = None,
        order_by: list[str] | None = None,
        columns: list[str] | None = None,
        chunk_size: int | None = None
    ):
        """
        Extract data in chunks and call callback for each chunk.
        Useful for pipeline processing where you want to process as you extract.
        """
        total_rows = 0
        start_time = time.time()
        
        for chunk in self.extract_chunked(
            schema, filters, order_by, columns, chunk_size=chunk_size
        ):
            # Process chunk
            callback(chunk)
            total_rows += len(chunk)
            
            if self.on_progress:
                self.on_progress({
                    "table": schema.get("source_table"),
                    "chunk_rows": len(chunk),
                    "total_rows_extracted": total_rows,
                    "time": time.time() - start_time
                })
        
        elapsed = time.time() - start_time
        self.logger.info(
            f"Extraction complete: {total_rows} rows from {schema.get('source_table')} "
            f"in {elapsed:.2f}s"
        )