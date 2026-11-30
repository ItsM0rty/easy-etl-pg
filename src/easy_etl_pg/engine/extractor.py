"""Reads data from the source database.

Security note: table, column, filter-key and ``where_clause`` text is
interpolated into SQL. These come from trusted schema files and must never
be built from end-user input. Filter values are bound parameters.
"""

import logging
import re
import time
from collections.abc import Callable, Generator
from typing import Any

from ..database.identifiers import escape_colons, match_column, quote_ident
from ..state.migration_state import serialize_checkpoint

# Hidden column that carries an exact keyset cursor for date/time keys (see
# ``_extract_keyset_chunked``); it is removed from the rows before they are yielded.
_CURSOR_ALIAS = "__etl_cursor"
_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*$")
_UNSET: Any = object()


class _Chunk(list):
    """A chunk of rows from an incremental read, with one ``info`` dict per row."""

    info: list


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
        self.chunk_size = self._check_chunk_size(chunk_size)
        self.on_progress = on_progress
        self.logger = logging.getLogger(__name__)

        # Statistics
        self.total_extracted = 0
        self.total_time = 0
        self.chunk_times = []
        self._column_type_cache = {}
        # The upper bound the last incremental read used (see ``incremental_upper_bound``)
        self.upper_bound_used: Any = None
        self.upper_same_as_last = False

    @staticmethod
    def _check_chunk_size(chunk_size: Any) -> int:
        if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size < 1:
            raise ValueError(f"chunk_size must be an integer of at least 1, got {chunk_size!r}")
        return chunk_size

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
        chunk_size: int | None = None,
        upper_bound: Any = _UNSET,
        include_nulls: bool = True
    ) -> Generator[list[dict[str, Any]], None, None]:
        """
        Extract data in chunks using keyset pagination or LIMIT/OFFSET.
        Yields chunks of rows for memory-efficient processing.

        Keyset pagination is used only when the order is effectively the
        primary key ascending (no order, ``[pk]``, a table-qualified pk, or an
        explicit ASC). Any other order uses LIMIT/OFFSET with the primary key
        appended as a tie-breaker.
        """
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")

        chunk_size = self.chunk_size if chunk_size is None else self._check_chunk_size(chunk_size)
        order_by = self._order_list(order_by)
        pk_column = schema.get("primary_key")

        if incremental and incremental_column:
            # Keyset on (incremental column, primary key) up to a bound fixed before the
            # first page, then the rows where the column is NULL.
            yield from self._extract_incremental_chunked(
                table, schema, incremental_column, last_value,
                filters, order_by, columns, where_clause, where_params, chunk_size,
                upper_bound, include_nulls
            )
        elif pk_column and self._is_pk_ascending(order_by, table, pk_column):
            yield from self._extract_keyset_chunked(
                table, pk_column, filters,
                columns, where_clause, where_params, chunk_size
            )
        else:
            yield from self._extract_offset_chunked(
                table, schema, filters, order_by,
                columns, where_clause, where_params, chunk_size
            )

    # ---- ORDER BY helpers --------------------------------------------------

    @staticmethod
    def _order_list(order_by: Any) -> list[str]:
        if not order_by:
            return []
        if isinstance(order_by, str):
            return [order_by]
        return list(order_by)

    @staticmethod
    def _order_item_split(item: str) -> tuple[str, str]:
        """Split an ORDER BY item into (column expression, the rest)."""
        item = item.strip()
        if item.startswith('"'):
            # a quoted name may hold spaces; "" inside it is a quote
            i = 1
            while i < len(item):
                if item[i] == '"':
                    if item[i + 1:i + 2] == '"':
                        i += 2
                        continue
                    return item[:i + 1], item[i + 1:].strip()
                i += 1
            return item, ""
        parts = item.split(None, 1)
        if not parts:
            return "", ""
        return parts[0], (parts[1] if len(parts) > 1 else "")

    @staticmethod
    def _same_column(expr: str, table: str, column: str) -> bool:
        expr, table, column = expr.lower(), table.lower(), column.lower()
        return expr in (column, f"{table}.{column}", f"{table.split('.')[-1]}.{column}")

    def _is_pk_ascending(self, order_by: list[str], table: str, pk_column: str) -> bool:
        """True when the requested order is exactly the primary key ascending."""
        if not order_by:
            return True
        if len(order_by) != 1:
            return False
        expr, rest = self._order_item_split(order_by[0])
        return self._same_column(expr, table, pk_column) and rest.lower() in ("", "asc")

    def _qualify_order_item(self, table: str, item: str) -> str:
        """Table-qualify a plain column name in an ORDER BY item.

        PostgreSQL resolves a bare name in ORDER BY to the output column first,
        and date/time columns are selected as ``col::text AS col``: a bare name
        would sort them as text. A qualified name always means the stored column.
        """
        expr, rest = self._order_item_split(item)
        if not expr or not (_IDENT.match(expr) or (expr.startswith('"') and expr.endswith('"'))):
            return item
        types = self._get_column_types(table)
        if types and self._real(table, expr) not in types:
            return item
        if not types and not _IDENT.match(expr):
            return item
        return f"{self._c(table, expr)} {rest}".strip()

    # ---- paging strategies ---------------------------------------------------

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
        """
        Extract using LIMIT/OFFSET: the user's order, then the primary key as a
        tie-breaker so equal sort values cannot move between pages.
        """
        pk_column = schema.get("primary_key")
        sort_keys = [self._qualify_order_item(table, item) for item in order_by]
        if pk_column and not any(
            self._same_column(self._order_item_split(item)[0], table, pk_column)
            for item in order_by
        ):
            sort_keys.append(self._c(table, pk_column))
        stable = bool(sort_keys)
        order_clause = self._build_order_clause(sort_keys)
        where_str, params = self._build_where(filters, where_clause, where_params, table=table)
        select = self._build_select_columns(table, columns or ["*"])

        offset = 0
        page = 0
        while True:
            query = f"""
                SELECT {select}
                FROM {self._t(table)}
                {where_str}
                {order_clause}
                LIMIT {chunk_size} OFFSET {offset}
            """
            rows = self.source.fetch(query, params)

            if not rows:
                break

            page += 1
            if page == 2 and not stable:
                self.logger.warning(
                    "Extracting %s with LIMIT/OFFSET needed more than one page, but the table "
                    "has no primary_key and no extract_order_by, so the row order is not "
                    "stable and rows can be skipped or repeated. Set primary_key or "
                    "extract_order_by.",
                    table
                )

            yield rows

            offset += chunk_size

    def _extract_keyset_chunked(
        self,
        table: str,
        pk_column: str,
        filters: dict[str, Any],
        columns: list[str],
        where_clause: str,
        where_params: dict[str, Any],
        chunk_size: int
    ) -> Generator[list[dict[str, Any]], None, None]:
        """
        Extract using keyset pagination (efficient for large datasets):
        ``WHERE table.pk > last ORDER BY table.pk LIMIT n``.

        Only used when the order is the primary key ascending. The key is always
        table-qualified: an unqualified name in ORDER BY would sort by the
        ``pk::text AS pk`` output column. For date/time keys (selected as text)
        the cursor is read from a hidden ``to_jsonb(pk)`` column instead of the
        text output, because that form is ISO 8601 whatever the session's
        DateStyle and carries the UTC offset, so neither the session time zone
        nor the repeated hour of a DST change can lose or repeat rows.
        """
        qpk = self._c(table, pk_column)
        pk_real = self._real(table, pk_column)
        data_type = self._get_column_types(table).get(pk_real)
        text_key = self._should_cast_to_text(data_type)
        select = self._build_select_columns(table, columns or ["*"])
        if text_key:
            select += f", to_jsonb({qpk}) #>> '{{}}' AS {_CURSOR_ALIAS}"
        cursor_expr = f"CAST(:last_value AS {data_type})" if text_key else ":last_value"
        last_value = None

        while True:
            extra = [f"{qpk} > {cursor_expr}"] if last_value is not None else []
            where_str, params = self._build_where(
                filters, where_clause, where_params, extra, reserved=("last_value",), table=table
            )
            if last_value is not None:
                params["last_value"] = last_value

            query = f"""
                SELECT {select}
                FROM {self._t(table)}
                {where_str}
                ORDER BY {qpk}
                LIMIT {chunk_size}
            """
            rows = self.source.fetch(query, params)

            if not rows:
                break

            if text_key:
                last_value = rows[-1].get(_CURSOR_ALIAS)
                # rows may be read-only mappings: build plain dicts without the cursor
                rows = [{k: v for k, v in row.items() if k != _CURSOR_ALIAS} for row in rows]
            else:
                last_value = rows[-1].get(pk_real)

            yield rows

            # A short page is the last one
            if len(rows) < chunk_size:
                break
            if last_value is None:
                raise ValueError(
                    f"Primary key column '{pk_column}' missing from extracted rows of "
                    f"{table}; include it in extract_columns for keyset pagination"
                )

    # ---- incremental reads ---------------------------------------------------------

    def forget_types(self, table: str | None = None):
        """Drop cached column types (one table, or all), e.g. before a new table run."""
        if table is None:
            self._column_type_cache.clear()
        else:
            self._column_type_cache.pop(table, None)

    def _t(self, table: str) -> str:
        """SQL reference of a table (the source's own quoting rules when it has them)."""
        fn = getattr(self.source, "table_sql", None)
        return fn(table) if fn else table

    def _cs(self, table: str, column: str) -> str:
        """SQL reference of a column (not qualified)."""
        fn = getattr(self.source, "column_sql", None)
        return fn(table, column) if fn else column

    def _c(self, table: str, column: str) -> str:
        """SQL reference of a table-qualified column.

        Always qualified: an unqualified name in ORDER BY would mean the output
        column, and date/time columns are selected as ``col::text AS col``.
        """
        return f"{self._t(table)}.{self._cs(table, column)}"

    def _real(self, table: str, column: str) -> str:
        """The real name of a configured column, as it appears in fetched rows."""
        types = self._get_column_types(table)
        if column in types or not types:
            return column
        return match_column(column, types) or column

    @staticmethod
    def _base_type(data_type: str | None) -> str | None:
        """Type name without a precision, so ``timestamp(3) with time zone`` is recognised."""
        if not data_type:
            return data_type
        return re.sub(r"\([^)]*\)", "", data_type).lower()

    def _is_datetime(self, data_type: str | None) -> bool:
        return self._should_cast_to_text(self._base_type(data_type))

    def _param(self, name: str, data_type: str | None) -> str:
        """``:name``, cast to the column type for date/time columns (exact, text-free compare)."""
        if self._is_datetime(data_type):
            return f"CAST(:{name} AS {self._base_type(data_type)})"
        return f":{name}"

    def _cursor_select(self, qcol: str, data_type: str | None) -> str:
        """SELECT expression that carries a column's value exactly.

        Date and time values are read as ISO 8601 text through ``to_jsonb``: that form
        does not depend on DateStyle, keeps microseconds, infinity and BC years, and
        carries the UTC offset of a timestamptz, so reading it back identifies the same
        instant in any session time zone.
        """
        if self._is_datetime(data_type):
            return f"to_jsonb({qcol}) #>> '{{}}'"
        return qcol

    def _key_select(self, qcol: str, data_type: str | None) -> str:
        """Like ``_cursor_select``, but the same text for the same instant in every session."""
        if self._base_type(data_type) == "timestamp with time zone":
            return f"to_jsonb({qcol} AT TIME ZONE 'UTC') #>> '{{}}'"
        return self._cursor_select(qcol, data_type)

    @staticmethod
    def _hidden_alias(base: str, taken: set[str]) -> str:
        """An output name that no real column (case-insensitively) has."""
        alias = base
        lowered = {t.lower() for t in taken}
        while alias.lower() in lowered:
            alias += "_"
        taken.add(alias)
        return alias

    @staticmethod
    def _param_names(where_params: dict[str, Any] | None, *bases: str) -> dict[str, str]:
        """Bound-parameter names that cannot collide with the caller's ``where_params``."""
        used = set(where_params or {})
        names = {}
        for base in bases:
            name = f"etl_{base}"
            while name in used:
                name += "_"
            used.add(name)
            names[base] = name
        return names

    def incremental_upper_bound(
        self,
        schema: dict,
        column: str,
        last_value: Any = None,
        filters: dict[str, Any] | None = None,
        where_clause: str | None = None,
        where_params: dict[str, Any] | None = None,
    ) -> tuple[Any, bool]:
        """The highest non-NULL value of ``column`` now: the fixed upper bound of one run.

        Returns ``(bound, same_as_last)``. The bound is never below ``last_value``
        (a table whose highest value went down keeps the saved one), it is None only
        when there is nothing at all, and it is exact: ISO text for date and time
        columns, the plain value otherwise. ``same_as_last`` says the bound equals
        ``last_value`` by the database's own comparison.
        """
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")
        data_type = self._get_column_types(table).get(self._real(table, column))
        qcol = self._c(table, column)
        names = self._param_names(where_params, "v0")
        select = f"{self._cursor_select(qcol, data_type)} AS etl_ub"
        if last_value is not None:
            v0 = self._param(names["v0"], data_type)
            select += f", ({qcol} >= {v0}) AS etl_above, ({qcol} = {v0}) AS etl_same"
        where_str, params = self._build_where(
            filters, where_clause, where_params, [f"{qcol} IS NOT NULL"],
            reserved=tuple(names.values()), table=table
        )
        if last_value is not None:
            params[names["v0"]] = last_value
        rows = self.source.fetch(
            f"SELECT {select} FROM {self._t(table)} {where_str} "
            f"ORDER BY {qcol} DESC NULLS LAST LIMIT 1",
            params,
        )
        if not rows:
            return (last_value, True) if last_value is not None else (None, False)
        row = rows[0]
        if last_value is not None and not row["etl_above"]:
            return last_value, True
        bound = row["etl_ub"]
        if not self._is_datetime(data_type):
            bound = serialize_checkpoint(bound)
        return bound, (bool(row["etl_same"]) if last_value is not None else False)

    def _lower_condition(self, qcol, names, data_type, last_value, params) -> str:
        """``col >= saved value``; fills ``params``."""
        params[names["v0"]] = last_value
        return f"{qcol} >= {self._param(names['v0'], data_type)}"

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
        chunk_size: int,
        upper_bound: Any = _UNSET,
        include_nulls: bool = True,
    ) -> Generator[list[dict[str, Any]], None, None]:
        """
        Read the rows of an incremental load in two passes.

        Pass 1 reads the rows whose incremental value is at least ``last_value`` and at most a bound fixed before the first page, by keyset on
        ``(incremental column, primary key)``: each page asks for the rows after the last
        row of the previous page, so a row that changes while the run is going is never
        skipped because of it (it may be read twice). Pass 2 reads the rows where the
        column is NULL, by primary key. Without a primary key, pages end only between two
        different values (a group of equal values is never split) and pass 2 uses OFFSET.

        Every yielded chunk is a list of plain row dicts with a parallel ``info`` list:
        for each row ``kind`` (``value`` or ``null``), ``key`` (exact text of its primary
        key, or None), ``lo`` (its value equals ``last_value``) and ``hi`` (its value
        equals the upper bound). The caller decides what to do with rows at the boundary.
        The bound used is left in ``upper_bound_used`` / ``upper_same_as_last``.
        """
        ic = incremental_column
        pk = schema.get("primary_key")
        types = self._get_column_types(table)
        ic_r = self._real(table, ic)
        pk_r = self._real(table, pk) if pk else None
        dt_ic = types.get(ic_r)
        dt_pk = types.get(pk_r) if pk else None
        qtable, qic = self._t(table), self._c(table, ic)
        qpk = self._c(table, pk) if pk else None
        by_pk = bool(pk) and pk != ic

        if upper_bound is _UNSET:
            ub, same = self.incremental_upper_bound(
                schema, ic, last_value, filters, where_clause, where_params
            )
        else:
            ub, same = upper_bound, False
        self.upper_bound_used, self.upper_same_as_last = ub, same

        taken = set(types) | set(columns or [])
        a_cur = self._hidden_alias("__etl_cursor", taken)
        a_key = self._hidden_alias("__etl_key", taken)
        a_pkc = self._hidden_alias("__etl_pkpos", taken)
        a_lo = self._hidden_alias("__etl_lo", taken)
        a_hi = self._hidden_alias("__etl_hi", taken)
        hidden = {a_cur, a_key, a_pkc, a_lo, a_hi}
        n = self._param_names(where_params, "v0", "ub", "cc", "ck", "lb", "pe")
        reserved = tuple(n.values())
        select = self._build_select_columns(table, columns or ["*"])

        key_extras = []
        if pk and self._is_datetime(dt_pk):
            key_extras.append(f"{self._key_select(qpk, dt_pk)} AS {a_key}")
            key_extras.append(f"{self._cursor_select(qpk, dt_pk)} AS {a_pkc}")
        value_extras = list(key_extras)
        if self._is_datetime(dt_ic):
            value_extras.append(f"{self._cursor_select(qic, dt_ic)} AS {a_cur}")
        if last_value is not None:
            value_extras.append(f"({qic} = {self._param(n['v0'], dt_ic)}) AS {a_lo}")
        if ub is not None:
            value_extras.append(f"({qic} = {self._param(n['ub'], dt_ic)}) AS {a_hi}")
        select_value = ", ".join([select] + value_extras)
        select_null = ", ".join([select] + key_extras)

        def check(row):
            if ic_r not in row:
                raise ValueError(
                    f"Incremental column '{ic}' is missing from the extracted "
                    f"rows of {table}; include it in extract_columns"
                )
            if pk and pk_r not in row:
                raise ValueError(
                    f"Primary key column '{pk}' missing from extracted rows of "
                    f"{table}; include it in extract_columns for incremental extraction"
                )

        def finish(rows, kind):
            clean, info = _Chunk(), []
            for row in rows:
                clean.append({k: v for k, v in row.items() if k not in hidden})
                key = None
                if pk:
                    key = row[a_key] if a_key in row else (
                        None if row.get(pk_r) is None else str(row.get(pk_r))
                    )
                    if key is None:
                        raise ValueError(
                            f"Primary key column '{pk}' has a NULL or missing value in "
                            f"{table}; incremental extraction needs the key"
                        )
                info.append({
                    "kind": kind,
                    "key": key,
                    "lo": bool(row.get(a_lo)) if last_value is not None else False,
                    "hi": bool(row.get(a_hi)) if ub is not None else False,
                })
            clean.info = info
            return clean

        # ---- pass 1: rows that have a value ----
        pos_c = pos_k = None
        started = False
        while ub is not None:
            qparams: dict[str, Any] = {n["ub"]: ub}
            conds = [f"{qic} <= {self._param(n['ub'], dt_ic)}"]
            if last_value is not None:
                conds.append(self._lower_condition(qic, n, dt_ic, last_value, qparams))
            if started:
                cc = self._param(n["cc"], dt_ic)
                qparams[n["cc"]] = pos_c
                if by_pk:
                    qparams[n["ck"]] = pos_k
                    conds.append(f"({qic}, {qpk}) > ({cc}, {self._param(n['ck'], dt_pk)})")
                else:
                    conds.append(f"{qic} > {cc}")
            where_str, params = self._build_where(
                filters, where_clause, where_params, conds, reserved=reserved, table=table
            )
            params.update(qparams)
            last_page = by_pk
            tail = f"ORDER BY {qic}, {qpk} LIMIT {chunk_size}"
            if not by_pk:
                # No key: never end a page inside a group of equal values.
                ends = self.source.fetch(
                    f"SELECT {self._cursor_select(qic, dt_ic)} AS etl_pe FROM {qtable} "
                    f"{where_str} ORDER BY {qic} LIMIT 1 OFFSET {chunk_size - 1}",
                    params,
                )
                last_page = not ends
                tail = f"ORDER BY {qic}"
                if ends:
                    where_str += f" AND {qic} <= {self._param(n['pe'], dt_ic)}"
                    params[n["pe"]] = ends[0]["etl_pe"]
            rows = self.source.fetch(
                f"SELECT {select_value} FROM {qtable} {where_str} {tail}", params
            )
            if not rows:
                break
            check(rows[0])
            chunk = finish(rows, "value")
            started = True
            last = rows[-1]
            pos_c = last[a_cur] if a_cur in last else last.get(ic_r)
            if pos_c is None:
                raise ValueError(f"Incremental column '{ic}' has no value in a row of {table}")
            if by_pk:
                pos_k = last[a_pkc] if a_pkc in last else last.get(pk_r)
            yield chunk
            if last_page and len(rows) < chunk_size:
                break
            if not by_pk and not ends:
                break

        if not include_nulls or pk == ic:
            return

        # ---- pass 2: rows where the column is NULL ----
        pos_k = None
        started = False
        offset = 0
        sort_keys = [self._qualify_order_item(table, item) for item in order_by]
        while True:
            conds = [f"{qic} IS NULL"]
            qparams = {}
            if by_pk and started:
                qparams[n["ck"]] = pos_k
                conds.append(f"{qpk} > {self._param(n['ck'], dt_pk)}")
            where_str, params = self._build_where(
                filters, where_clause, where_params, conds, reserved=reserved, table=table
            )
            params.update(qparams)
            if by_pk:
                tail = f"ORDER BY {qpk} LIMIT {chunk_size}"
            else:
                tail = f"{self._build_order_clause(sort_keys)} LIMIT {chunk_size} OFFSET {offset}"
            rows = self.source.fetch(f"SELECT {select_null} FROM {qtable} {where_str} {tail}", params)
            if not rows:
                break
            check(rows[0])
            chunk = finish(rows, "null")
            if by_pk:
                started = True
                last = rows[-1]
                pos_k = last[a_pkc] if a_pkc in last else last.get(pk_r)
            else:
                offset += chunk_size
            yield chunk
            if len(rows) < chunk_size:
                break

    def _cursor_param(self, table: str, column: str) -> str:
        """The ``:last_value`` placeholder, cast to the column type for date/time columns."""
        data_type = self._get_column_types(table).get(self._real(table, column))
        if self._should_cast_to_text(data_type):
            return f"CAST(:last_value AS {data_type})"
        return ":last_value"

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

        query = f"SELECT * FROM {self._t(table)} WHERE {self._cs(table, pk_column)} = :id"
        rows = self.source.fetch(query, {"id": row_id})

        return rows[0] if rows else None

    def get_count(self, schema: dict, filters: dict[str, Any] | None = None,
              where_clause: str | None = None, where_params: dict[str, Any] | None = None) -> int:
        """Get total row count for a table. Errors are raised, never turned into 0."""
        table = schema.get("source_table")
        if not table:
            raise ValueError("Source table not specified in schema")

        where_str, params = self._build_where(filters, where_clause, where_params, table=table)
        query = f"SELECT COUNT(*) as count FROM {self._t(table)} {where_str}"

        result = self.source.fetch(query, params)
        if not result:
            raise RuntimeError(f"Counting the rows of {table} returned no result")
        return result[0]["count"]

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
        select_clause = self._build_select_columns(table, columns or ["*"])

        use_cursor = bool(incremental and incremental_column and last_value is not None)
        extra = []
        if use_cursor:
            extra.append(
                f"{self._c(table, incremental_column)} > {self._cursor_param(table, incremental_column)}"
            )
        where_str, params = self._build_where(
            filters, where_clause, where_params, extra, reserved=("last_value",), table=table
        )
        if use_cursor:
            params["last_value"] = last_value

        order_clause = self._build_order_clause(
            [self._qualify_order_item(table, item) for item in self._order_list(order_by)]
        )

        query = f"""
            SELECT {select_clause}
            FROM {self._t(table)}
            {where_str}
            {order_clause}
        """
        return query, params

    def _build_select_columns(self, table: str | None, columns: list[str]) -> str:
        """Build SELECT column list and cast date/time columns to text."""
        if columns == ["*"]:
            if not table:
                return "*"
            column_types = self._get_column_types(table)
            select_parts = []
            for column_name, data_type in column_types.items():
                quoted = escape_colons(quote_ident(column_name))
                if self._should_cast_to_text(data_type):
                    select_parts.append(f"{quoted}::text AS {quoted}")
                else:
                    select_parts.append(quoted)
            return ", ".join(select_parts) if select_parts else "*"

        if not table:
            return ", ".join(columns)

        column_types = self._get_column_types(table)
        select_parts = []
        for column in columns:
            data_type = column_types.get(self._real(table, column))
            ref = self._cs(table, column)
            if self._should_cast_to_text(data_type):
                select_parts.append(f"{ref}::text AS {ref}")
            else:
                select_parts.append(ref)
        return ", ".join(select_parts)

    def _get_column_types(self, table: str) -> dict[str, str]:
        """Return source column data types for a table.

        ``table`` may be schema-qualified (``public.users``). The relation is
        resolved the way PostgreSQL resolves it in the query itself
        (``to_regclass``: the given schema, or the search_path), so a table of
        the same name in another schema can never supply the types.
        """
        if table in self._column_type_cache:
            return self._column_type_cache[table]

        names = getattr(self.source, "column_names", None)
        known = names(table) if names else None
        if known:
            # The database resolved the name itself: real column names and types.
            column_types = {name: self._base_type(kind) for name, kind in known.items()}
            self._column_type_cache[table] = column_types
            return column_types

        query = """
            SELECT c.column_name, c.data_type
            FROM information_schema.columns AS c
            JOIN (
                SELECT n.nspname AS schema_name, r.relname AS table_name
                FROM pg_catalog.pg_class AS r
                JOIN pg_catalog.pg_namespace AS n ON n.oid = r.relnamespace
                WHERE r.oid = to_regclass(:table)
            ) AS rel
              ON c.table_schema = rel.schema_name AND c.table_name = rel.table_name
            ORDER BY c.ordinal_position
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

    # ---- WHERE building --------------------------------------------------------

    def _build_where(
        self,
        filters: dict[str, Any] | None,
        where_clause: str | None,
        where_params: dict[str, Any] | None,
        extra: list[str] | None = None,
        reserved: tuple[str, ...] = (),
        table: str | None = None
    ) -> tuple[str, dict[str, Any]]:
        """Build ``WHERE ...`` and its bound parameters.

        Parameter names for filter values are generated (``filter_0``, ...) and
        skip every name already used by ``where_params`` or ``reserved``
        (``last_value``), so they can never collide with another parameter.

        A list value means IN; ``None`` inside it also matches NULL; an empty
        list matches nothing (``1 = 0``).
        """
        params: dict[str, Any] = dict(where_params or {})
        used = set(params) | set(reserved)
        counter = 0

        def new_name() -> str:
            nonlocal counter
            while f"filter_{counter}" in used:
                counter += 1
            name = f"filter_{counter}"
            used.add(name)
            return name

        conditions = []
        for raw_key, value in (filters or {}).items():
            key = self._filter_ref(table, raw_key)
            if isinstance(value, (list, tuple, set, frozenset)):
                items = [v for v in value if v is not None]
                has_null = len(items) != len(value)
                parts = []
                if items:
                    names = []
                    for item in items:
                        name = new_name()
                        params[name] = item
                        names.append(f":{name}")
                    parts.append(f"{key} IN ({', '.join(names)})")
                if has_null:
                    parts.append(f"{key} IS NULL")
                if not parts:
                    conditions.append("1 = 0")
                elif len(parts) == 1:
                    conditions.append(parts[0])
                else:
                    conditions.append(f"({' OR '.join(parts)})")
            elif value is None:
                conditions.append(f"{key} IS NULL")
            else:
                name = new_name()
                params[name] = value
                conditions.append(f"{key} = :{name}")

        conditions.extend(extra or [])
        if where_clause:
            conditions.append(f"({where_clause})")
        where_str = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        return where_str, params

    def _filter_ref(self, table: str | None, key: str) -> str:
        """SQL for a filter key: a plain or quoted column name is resolved, other text kept."""
        if table and (_IDENT.match(key) or (key.startswith('"') and key.endswith('"'))):
            return self._cs(table, key)
        return key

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

        where_str, params = self._build_where(filters, None, None, table=table)
        query = f"SELECT * FROM {self._t(table)} {where_str} LIMIT {int(sample_size)}"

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

        where_str, params = self._build_where(filters, None, None, table=table)
        query = f"""
            SELECT DISTINCT {self._cs(table, column)}
            FROM {self._t(table)}
            {where_str}
            ORDER BY {self._cs(table, column)}
        """

        results = self.source.fetch(query, params)
        real = self._real(table, column)
        return [row[real] if real in row else row[column] for row in results]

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
