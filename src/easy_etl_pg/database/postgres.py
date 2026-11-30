"""PostgreSQL access through SQLAlchemy.

Security note: table and column names come from trusted schema files, never
from end-user input. They are resolved in the PostgreSQL catalogue and quoted
(see ``table_sql`` and ``column_sql``) before they go into SQL text. Values
and generated parameter names (p0, p1, ...) are always bound parameters.
"""

import contextlib
import logging
from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import URL
from sqlalchemy.orm import sessionmaker

from .base import (
    BaseDatabase,
    describe_error,
    is_fatal_db_error,
    is_value_conversion_error,
    validate_replace_keys,
)
from .identifiers import (
    AmbiguousNameError,
    check_distinct_columns,
    escape_colons,
    match_column,
    name_candidates,
    parse_name,
    quote_ident,
)
from .jsonvalues import JsonString, dumps_json, plain_str, register_json_loaders, wrap_json

logger = logging.getLogger(__name__)

_REQUIRED_KEYS = ("host", "name", "username", "password")

DEFAULT_CONNECT_TIMEOUT = 10

# Largest number of known keys checked by one query.
_EXISTING_CHUNK = 500


def parse_connect_timeout(value: Any, where: str = "connect_timeout") -> int:
    """Whole seconds (at least 1), from an int or a text of digits (``${VAR}``).

    None means "not set" and gives the default of 10 seconds. The error names
    the setting and the type, never the value.
    """
    if value is None:
        return DEFAULT_CONNECT_TIMEOUT
    if isinstance(value, str) and value.strip().isascii() and value.strip().isdigit():
        value = int(value.strip())
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(
            f"{where} must be a whole number of seconds, at least 1 "
            f"(got a value of type {type(value).__name__})"
        )
    return value


def build_url(config: dict[str, Any]) -> URL:
    """Build a SQLAlchemy URL from a config mapping (handles special characters)."""
    missing = [k for k in _REQUIRED_KEYS if config.get(k) is None]
    if missing:
        raise ValueError(f"Database config is missing key(s): {', '.join(missing)}")
    port = config.get("port")
    return URL.create(
        "postgresql+psycopg",
        username=str(config["username"]),
        password=str(config["password"]),
        host=str(config["host"]),
        port=int(port) if port not in (None, "") else None,
        database=str(config["name"]),
    )


# One catalogue query resolves a table name (every candidate spelling) and
# lists its columns. to_regclass parses a quoted candidate exactly as SQL text
# would, so search_path (including a temporary table that hides a permanent
# one), schemas, views and partitioned tables behave as in the statement itself.
_RELATION_SQL = (
    "SELECT k.i AS cand, n.nspname AS schema_name, c.relname AS rel_name, "
    "a.attname AS col, "
    "format_type(COALESCE(NULLIF(t.typbasetype, 0), a.atttypid), NULL) AS type, "
    "format_type(COALESCE(NULLIF(t.typbasetype, 0), a.atttypid), "
    "CASE WHEN t.typbasetype <> 0 THEN t.typtypmod ELSE a.atttypmod END) AS cast_type "
    "FROM unnest(CAST(:cands AS text[])) WITH ORDINALITY AS k(name, i) "
    "JOIN pg_class c ON c.oid = to_regclass(k.name) "
    "JOIN pg_namespace n ON n.oid = c.relnamespace "
    "LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped "
    "LEFT JOIN pg_type t ON t.oid = a.atttypid "
    "ORDER BY k.i, a.attnum"
)

# Values that may need a JSON wrapper (or a marker removed) before they are written.
_JSON_SCALARS = (dict, list, bool, int, float, Decimal)
_NEEDS_TYPES = (*_JSON_SCALARS, JsonString)


class _Relation:
    """A resolved table: its SQL reference and its real columns."""

    __slots__ = ("cast_types", "columns", "sql")

    def __init__(self, sql: str, columns: dict[str, str], cast_types: dict[str, str]):
        self.sql = sql
        self.columns = columns
        self.cast_types = cast_types


class _Names:
    """How a write refers to a table and its columns.

    ``ident`` maps each configured column name to the name used inside the
    prepared rows (the real column name when it exists, else as given);
    ``ref`` maps that name to its SQL text.
    """

    __slots__ = ("ident", "ref", "rel", "table")

    def __init__(self, rel: _Relation | None, table: str):
        self.rel = rel
        self.table = table
        self.ident: dict[str, str] = {}
        self.ref: dict[str, str] = {}

    def add(self, name: str) -> str:
        known = self.ident.get(name)
        if known is not None:
            return known
        hit = None
        if self.rel is not None:
            hit = match_column(name, self.rel.columns, f" of table {self.table}")
        if hit is None:
            self.ident[name] = name
            self.ref.setdefault(name, name)
            return name
        self.ident[name] = hit
        self.ref[hit] = escape_colons(quote_ident(hit))
        return hit


class PostgresDatabase(BaseDatabase):
    def __init__(self, config: dict[str, Any]):
        self.config = config
        self.engine = None
        self.Session = None
        self._relations: dict[str, _Relation] = {}
        self._scope_depth = 0
        # Set when a driver reports an unknown (-1) rowcount for a batch; later
        # batches that need exact counts are then executed one row at a time.
        self._single_row_counts = False

    def connect(self):
        self.close()
        url = build_url(self.config)
        timeout = parse_connect_timeout(
            self.config.get("connect_timeout"), "database.connect_timeout"
        )
        # Never log the password: render_as_string(hide_password=True) masks it.
        logger.info("Connecting to: %s", url.render_as_string(hide_password=True))
        self.engine = create_engine(
            url,
            pool_size=10,
            max_overflow=20,
            future=True,
            echo=False,
            hide_parameters=True,
            connect_args={"connect_timeout": timeout},
        )
        # JSON strings load as JsonString, on this library's connections only.
        event.listen(
            self.engine, "connect", lambda dbapi_conn, _record: register_json_loaders(dbapi_conn)
        )
        self.Session = sessionmaker(bind=self.engine)

    def close(self):
        """Dispose of the connection pool (safe to call repeatedly)."""
        self._relations = {}
        self._scope_depth = 0
        if self.engine is not None:
            self.engine.dispose()
            self.engine = None
            self.Session = None

    def fetch(self, query, params=None):
        with self.engine.connect() as conn:
            result = conn.execute(text(query), params or {})
            return result.mappings().all()

    def execute(self, query, params=None):
        with self.engine.begin() as conn:
            conn.execute(text(query), params or {})

    @contextlib.contextmanager
    def transaction(self):
        """One transaction on one connection; commits on exit, rolls back on error.

        Pass the yielded connection as ``conn`` to ``bulk_insert``,
        ``insert_returning``, ``update_by_key`` and ``existing_ids``.
        """
        with self.engine.begin() as conn:
            yield conn

    @contextlib.contextmanager
    def _txn(self, conn):
        if conn is not None:
            yield conn
        else:
            with self.engine.begin() as own:
                yield own

    def _savepoint(self, conn):
        """A savepoint on PostgreSQL, so one failed statement cannot abort the transaction."""
        return conn.begin_nested() if self._is_postgres() else contextlib.nullcontext()

    # ---- names -----------------------------------------------------------

    def _is_postgres(self) -> bool:
        return self.engine is not None and self.engine.dialect.name == "postgresql"

    @contextlib.contextmanager
    def catalog_scope(self):
        """Reuse catalogue lookups inside this block (one load of one batch).

        Nothing is kept outside a scope, so a table that is dropped and
        recreated, or altered, between batches is always seen as it is.
        """
        self._scope_depth += 1
        try:
            yield
        finally:
            self._scope_depth -= 1
            if self._scope_depth <= 0:
                self._scope_depth = 0
                self._relations = {}

    def _catalog_rows(self, sql: str, params: dict, conn=None):
        if conn is None:
            return self.fetch(sql, params)
        with self._savepoint(conn):
            return conn.execute(text(sql), params).mappings().all()

    def _relation(self, table: str, conn=None) -> _Relation | None:
        """The resolved table, or None (not PostgreSQL, not found, lookup failed).

        Raises AmbiguousNameError when two different real tables match, and
        fatal database errors. Other lookup errors give None, uncached, so the
        name is used as given and the next call asks again.
        """
        if not self._is_postgres():
            return None
        cached = self._relations.get(table) if self._scope_depth else None
        if cached is not None:
            return cached
        try:
            rel = self._lookup_relation(table, conn)
        except AmbiguousNameError:
            raise
        except Exception as e:
            if is_fatal_db_error(e):
                raise
            logger.debug("Catalogue lookup for %s failed: %s", table, describe_error(e))
            return None
        if rel is not None and self._scope_depth:
            self._relations[table] = rel
        return rel

    def _lookup_relation(self, table: str, conn=None) -> _Relation | None:
        parts = parse_name(table)
        if parts is None or len(parts) > 2:
            return None
        if len(parts) == 1:
            pairs = [(None, t) for t in name_candidates(*parts[0])]
        else:
            pairs = [
                (s, t)
                for s in name_candidates(*parts[0])
                for t in name_candidates(*parts[1])
            ]
        candidates = [
            quote_ident(t) if s is None else f"{quote_ident(s)}.{quote_ident(t)}" for s, t in pairs
        ]
        rows = self._catalog_rows(_RELATION_SQL, {"cands": candidates}, conn)
        if not rows:
            return None
        found: dict[int, list] = {}
        for r in rows:
            found.setdefault(r["cand"], []).append(r)
        if len(found) > 1:
            shown = [
                f"{quote_ident(group[0]['schema_name'])}.{quote_ident(group[0]['rel_name'])}"
                for group in found.values()
            ]
            raise AmbiguousNameError(
                f"Table '{table}' matches two different tables, {shown[0]} and {shown[1]}; "
                "write the intended name in double quotes"
            )
        group = next(iter(found.values()))
        first = group[0]
        if len(parts) == 1:
            sql = quote_ident(first["rel_name"])
        else:
            sql = f"{quote_ident(first['schema_name'])}.{quote_ident(first['rel_name'])}"
        columns, casts = {}, {}
        for r in group:
            if r["col"] is None:
                continue
            columns[r["col"]] = r["type"]
            kind = r["cast_type"]
            if kind.startswith("character varying("):
                kind = "character varying"
            elif kind.startswith("character("):
                kind = "bpchar"
            casts[r["col"]] = kind
        return _Relation(sql, columns, casts)

    def table_sql(self, table: str) -> str:
        """A safe SQL reference for ``table`` (see ``easy_etl_pg.database.identifiers``).

        Resolved in the catalogue: quoted parts are used exactly, otherwise the
        lower-case and the exact spelling are both tried. Two different matches
        raise AmbiguousNameError. Not found, or not PostgreSQL: the name as given.
        """
        rel = self._relation(table)
        return escape_colons(rel.sql) if rel is not None else table

    def table_name(self, table: str) -> str:
        """Resolved table name for a bound value (see BaseDatabase.table_name)."""
        rel = self._relation(table)
        return rel.sql if rel is not None else table

    def column_sql(self, table: str, column: str) -> str:
        """A safe SQL reference for ``column`` of ``table`` (as given if not found)."""
        rel = self._relation(table)
        if rel is None:
            return column
        hit = match_column(column, rel.columns, f" of table {table}")
        return escape_colons(quote_ident(hit)) if hit is not None else column

    def column_names(self, table: str) -> dict[str, str] | None:
        """Real column name -> type name of ``table``; None if unknown."""
        return self._column_types(table)

    def _column_types(self, table: str) -> dict[str, str] | None:
        rel = self._relation(table)
        return dict(rel.columns) if rel is not None and rel.columns else None

    def column_cast_types(self, table: str) -> dict[str, str] | None:
        """Real column name -> exact type to CAST a value to, or None (not PostgreSQL / unknown).

        Includes the type modifier (numeric(10,2), timestamp(0), ...) so a cast
        rounds like an INSERT does. Domains are replaced by their base type,
        and character types lose their length (a cast to varchar(n) would
        truncate where an INSERT is rejected; char(n) becomes bpchar, which
        compares without trailing spaces like the stored value).
        """
        rel = self._relation(table)
        return dict(rel.cast_types) if rel is not None and rel.cast_types else None

    def _names(
        self, table: str, names: Iterable[str], row_keys: Iterable[str] = (), conn=None
    ) -> _Names:
        """Resolve ``table`` and every configured column name in ``names``.

        Raises AmbiguousNameError for an ambiguous name, and when two row keys
        are different spellings of one real column.
        """
        rel = self._relation(table, conn)
        resolved = _Names(rel, table)
        keys = list(dict.fromkeys(row_keys))
        if rel is not None:
            check_distinct_columns(keys, rel.columns, f" of table {table}")
        for name in (*keys, *names):
            resolved.add(name)
        return resolved

    @staticmethod
    def _table_ref(resolved: _Names, table: str) -> str:
        return escape_colons(resolved.rel.sql) if resolved.rel is not None else table

    @staticmethod
    def _normalize(rows: list[dict[str, Any]], resolved: _Names) -> list[dict[str, Any]]:
        """Rows keyed by real column names (the same list when nothing changes)."""
        ident = resolved.ident
        if all(k == ident[k] for row in rows for k in row):
            return rows
        return [{ident[k]: v for k, v in row.items()} for row in rows]

    @staticmethod
    def _keys(rows: list[dict[str, Any]]) -> list[str]:
        seen: dict[str, None] = {}
        for row in rows:
            for k in row:
                seen[k] = None
        return list(seen)

    # ---- statements ------------------------------------------------------

    @staticmethod
    def _insert_query(
        table: str,
        columns: list[str],
        conflict_columns: list[str] | None = None,
        update_columns: list[str] | None = None,
        ignore: bool = False,
        returning: str | None = None,
    ) -> str:
        """Build the INSERT statement (with optional ON CONFLICT and RETURNING).

        ``table`` and every column are SQL text (already quoted). Values are
        bound as p0, p1, ... in the order of ``columns``. ``ignore`` and
        ``update_columns`` need ``conflict_columns`` (ValueError otherwise).
        ``update_columns=None`` updates every non-conflict column; an explicit
        empty list means DO NOTHING.
        """
        if (ignore or update_columns is not None) and not conflict_columns:
            raise ValueError("ignore and update_columns need conflict_columns")
        if columns:
            placeholders = ", ".join(f":p{i}" for i in range(len(columns)))
            query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"
        else:
            query = f"INSERT INTO {table} DEFAULT VALUES"

        if conflict_columns:
            conflict_cols = ", ".join(conflict_columns)
            if ignore:
                query += f" ON CONFLICT ({conflict_cols}) DO NOTHING"
            else:
                if update_columns is None:
                    cols = [c for c in columns if c not in conflict_columns]
                else:
                    cols = list(update_columns)
                if cols:
                    updates = ", ".join(f"{col} = EXCLUDED.{col}" for col in cols)
                    query += f" ON CONFLICT ({conflict_cols}) DO UPDATE SET {updates}"
                else:
                    query += f" ON CONFLICT ({conflict_cols}) DO NOTHING"
        if returning:
            query += f" RETURNING {returning}"
        return query

    # ---- JSON values ----------------------------------------------------

    def _prepare_json(
        self, table: str, rows: list[dict[str, Any]], types: dict[str, str] | None = None
    ) -> list[dict[str, Any]]:
        """Make values loadable. Returns ``rows`` itself if nothing changes.

        Only a batch that holds a dict, list, bool, number or JsonString
        triggers anything, so ordinary text loads cost one scan. On PostgreSQL
        the destination column types decide (``types`` if given, else a
        lookup): json/jsonb columns get a serialised Json/Jsonb wrapper
        (a JsonString becomes a JSON string), array columns keep their Python
        list, other columns get a JsonString as plain text. Plain strings are
        left alone (already-serialised JSON). On other engines dicts and lists
        become JSON text.
        """
        if not any(isinstance(v, _NEEDS_TYPES) for row in rows for v in row.values()):
            return rows
        if not self._is_postgres():
            return [self._json_text_row(row) for row in rows]
        if types is None:
            types = self._column_types(table)
        if not types:
            out = [self._json_text_row(row, dicts=False) for row in rows]
            return rows if all(a is b for a, b in zip(out, rows)) else out
        return [self._json_row(row, types) for row in rows]

    @staticmethod
    def _json_text_row(row: dict[str, Any], dicts: bool = True) -> dict[str, Any]:
        wanted = (dict, list, JsonString) if dicts else (JsonString,)
        if not any(isinstance(v, wanted) for v in row.values()):
            return row
        out = dict(row)
        for col, value in row.items():
            if isinstance(value, JsonString):
                out[col] = plain_str(value)
            elif dicts and isinstance(value, (dict, list)):
                try:
                    out[col] = dumps_json(value)
                except (TypeError, ValueError) as e:
                    raise ValueError(f"Column {col}: {e}") from None
        return out

    @staticmethod
    def _json_row(row: dict[str, Any], types: dict[str, str]) -> dict[str, Any]:
        out = None
        for col, value in row.items():
            kind = types.get(col)
            if kind in ("json", "jsonb"):
                if isinstance(value, JsonString):
                    new = PostgresDatabase._wrap(col, plain_str(value), kind == "jsonb")
                elif isinstance(value, _JSON_SCALARS):
                    new = PostgresDatabase._wrap(col, value, kind == "jsonb")
                else:
                    continue
            elif kind in ("json[]", "jsonb[]") and isinstance(value, list):
                new = [
                    PostgresDatabase._wrap(
                        col, plain_str(v) if isinstance(v, JsonString) else v, kind == "jsonb[]"
                    )
                    if isinstance(v, (*_JSON_SCALARS, JsonString))
                    else v
                    for v in value
                ]
            elif isinstance(value, JsonString):
                new = plain_str(value)
            else:
                continue
            if out is None:
                out = dict(row)
            out[col] = new
        return row if out is None else out

    @staticmethod
    def _wrap(col: str, value: Any, jsonb: bool):
        try:
            return wrap_json(value, jsonb)
        except (TypeError, ValueError) as e:
            raise ValueError(f"Column {col}: {e}") from None

    # ---- writes ---------------------------------------------------------

    def replace_rows(self, table: str, rows: list[dict[str, Any]], key_columns: list[str]) -> int:
        """Replace rows by key: DELETE then INSERT per row, in ONE transaction.

        Keys are validated before anything is written. If any statement fails
        the whole transaction rolls back, so the old rows survive. Each row is
        inserted with its own columns, so omitted columns get their defaults.
        """
        if not rows:
            return 0
        try:
            resolved = self._names(table, key_columns, self._keys(rows))
            rows = self._normalize(rows, resolved)
            keys = [resolved.ident[c] for c in key_columns]
            validate_replace_keys(rows, keys)
            table_ref = self._table_ref(resolved, table)
            delete_query = f"DELETE FROM {table_ref} WHERE " + " AND ".join(
                f"{resolved.ref[c]} = :k{i}" for i, c in enumerate(keys)
            )
            types = resolved.rel.columns if resolved.rel else None
            prepared = self._prepare_json(table, rows, types)
            with self.engine.begin() as conn:
                for original, row in zip(rows, prepared):
                    conn.execute(
                        text(delete_query), {f"k{i}": original[c] for i, c in enumerate(keys)}
                    )
                    cols = list(row)
                    query = self._insert_query(table_ref, [resolved.ref[c] for c in cols])
                    conn.execute(text(query), self._params(row, cols))
            return len(rows)
        except Exception as e:
            # Row values are deliberately not logged.
            logger.error(
                "Replace in %s failed and was rolled back (%d rows): %s",
                table, len(rows), describe_error(e)
            )
            raise

    @staticmethod
    def _group_rows(rows: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
        """Split rows into runs of consecutive rows that have the same keys."""
        groups: list[list[dict[str, Any]]] = []
        current_keys = None
        for row in rows:
            keys = frozenset(row)
            if groups and keys == current_keys:
                groups[-1].append(row)
            else:
                groups.append([row])
                current_keys = keys
        return groups

    @staticmethod
    def _count_rows(result) -> int | None:
        """Rows written by a statement, or None if the driver does not know."""
        count = result.rowcount
        return count if isinstance(count, int) and count >= 0 else None

    @staticmethod
    def _params(row: dict[str, Any], columns: list[str]) -> dict[str, Any]:
        return {f"p{i}": row[c] for i, c in enumerate(columns)}

    def bulk_insert(
        self,
        table: str,
        rows: list[dict[str, Any]],
        conflict_columns: list[str] | None = None,
        update_columns: list[str] | None = None,
        ignore: bool = False,
        conn=None,
    ) -> int:
        """Bulk insert with optional ON CONFLICT handling, in ONE transaction.

        Rows are grouped by consecutive runs of the same keys, so a column
        missing from a row gets its database default (never another row's
        value). For a group, ``update_columns`` is cut down to the columns that
        group actually has. Column names are matched to the real columns
        (see ``column_sql``); two spellings of one column in a row raise
        AmbiguousNameError. With ``conn`` (from ``transaction()``) the
        statements run in the caller's transaction.

        Returns the number of rows written: ``len(rows)``, except for
        statements that end in DO NOTHING (``ignore=True``, or an update with
        no columns left to update), where it is the real count taken from the
        driver's rowcount, so skipped rows are not counted. If a driver
        reports an unknown rowcount (-1) the group is reported as 0 written
        (never over-count) and later batches run row by row to get exact counts.
        """
        if not rows:
            return 0
        if (ignore or update_columns is not None) and not conflict_columns:
            raise ValueError("ignore and update_columns need conflict_columns")

        query = ""
        try:
            resolved = self._names(
                table, (*(conflict_columns or ()), *(update_columns or ())), self._keys(rows), conn
            )
            rows = self._normalize(rows, resolved)
            table_ref = self._table_ref(resolved, table)
            ref, ident = resolved.ref, resolved.ident
            conflict = [ident[c] for c in conflict_columns] if conflict_columns else None
            update = [ident[c] for c in update_columns] if update_columns is not None else None
            types = resolved.rel.columns if resolved.rel else None
            prepared = self._prepare_json(table, rows, types)
            total = 0
            with self._txn(conn) as c:
                for group in self._group_rows(prepared):
                    columns = list(group[0].keys())
                    cols = None
                    if update is not None:
                        cols = [u for u in dict.fromkeys(update) if u in columns]
                    query = self._insert_query(
                        table_ref,
                        [ref[x] for x in columns],
                        [ref[x] for x in conflict] if conflict else None,
                        [ref[x] for x in cols] if cols is not None else None,
                        ignore,
                    )
                    params = [self._params(row, columns) for row in group]
                    if query.endswith("DO NOTHING"):
                        total += self._run_counted(c, query, params)
                    else:
                        c.execute(text(query), params)
                        total += len(group)
            return total
        except Exception as e:
            # Row values are deliberately not logged.
            logger.error(
                "Bulk insert into %s failed (%d rows): %s", table, len(rows), describe_error(e)
            )
            if query:
                logger.debug("Failed statement: %s", query)
            raise

    def _run_counted(self, conn, query: str, params: list[dict[str, Any]]) -> int:
        """Run a DO NOTHING statement for ``params``; return rows really written."""
        if self._single_row_counts:
            total = 0
            for row in params:
                total += self._count_rows(conn.execute(text(query), row)) or 0
            return total
        count = self._count_rows(conn.execute(text(query), params))
        if count is None:
            logger.warning(
                "The database driver did not report a row count; written rows are "
                "reported conservatively and later batches run row by row"
            )
            self._single_row_counts = True
            return 0
        return count

    # ---- rows whose key the database generates ---------------------------

    def insert_returning(
        self, table: str, rows: list[dict[str, Any]], returning: str, conn=None
    ) -> list[Any]:
        """Insert rows one statement each; return each row's ``returning`` value.

        One statement per row, in ONE transaction (``conn`` if given), so a
        returned value is certainly its row's, whatever order the database
        works in. The entry is None when the statement returned no row (a
        BEFORE INSERT trigger suppressed it). A failing row rolls back the
        whole transaction.
        """
        if not rows:
            return []
        try:
            resolved = self._names(table, [returning], self._keys(rows), conn)
            rows = self._normalize(rows, resolved)
            table_ref = self._table_ref(resolved, table)
            types = resolved.rel.columns if resolved.rel else None
            prepared = self._prepare_json(table, rows, types)
            ret = resolved.ref[resolved.ident[returning]]
            out: list[Any] = []
            with self._txn(conn) as c:
                for row in prepared:
                    columns = list(row)
                    query = self._insert_query(
                        table_ref, [resolved.ref[x] for x in columns], returning=ret
                    )
                    got = c.execute(text(query), self._params(row, columns)).fetchall()
                    if len(got) > 1:
                        raise RuntimeError("a single-row INSERT returned more than one row")
                    out.append(got[0][0] if got else None)
            return out
        except Exception as e:
            logger.error("Insert into %s failed (%d rows): %s", table, len(rows), describe_error(e))
            raise

    def update_by_key(
        self, table: str, row: dict[str, Any], key_column: str, key_value: Any, conn=None
    ) -> Any:
        """UPDATE the row whose key is ``key_value`` with ``row``'s columns.

        Returns the row's key, or None when no such row exists (it was deleted).
        ``row`` must not be empty. The key is converted to the column's type
        (a key saved as text still matches an integer or uuid column).
        """
        if not row:
            raise ValueError("update_by_key needs at least one column to set")
        try:
            resolved = self._names(table, [key_column], list(row), conn)
            row = self._normalize([row], resolved)[0]
            table_ref = self._table_ref(resolved, table)
            types = resolved.rel.columns if resolved.rel else None
            prepared = self._prepare_json(table, [row], types)[0]
            key = resolved.ident[key_column]
            columns = list(prepared)
            sets = ", ".join(f"{resolved.ref[c]} = :p{i}" for i, c in enumerate(columns))
            params = self._params(prepared, columns)
            params["k"] = key_value
            kind = resolved.rel.cast_types.get(key) if resolved.rel else None
            marker = f"CAST(:k AS {kind})" if kind else ":k"
            query = (
                f"UPDATE {table_ref} SET {sets} WHERE {resolved.ref[key]} = {marker} "
                f"RETURNING {resolved.ref[key]}"
            )
            with self._txn(conn) as c:
                got = c.execute(text(query), params).fetchall()
            return got[0][0] if got else None
        except Exception as e:
            logger.error("Update in %s failed: %s", table, describe_error(e))
            raise

    def existing_ids(
        self, table: str, key_column: str, ids: list[Any], lock: str | None = None, conn=None
    ) -> list[Any]:
        """For each id, the stored key of the row it names, or None if there is none.

        Ids are converted to the key column's type. An id that cannot be
        converted names no row. ``lock`` ("share" or "update") locks the rows
        that exist until the transaction ends (``conn``), so a concurrent
        DELETE cannot remove them between this check and the write.
        """
        if not ids:
            return []
        try:
            resolved = self._names(table, [key_column], (), conn)
            key = resolved.ident[key_column]
            table_ref = self._table_ref(resolved, table)
            key_ref = resolved.ref[key]
            kind = resolved.rel.cast_types.get(key) if resolved.rel else None
            lock_sql = ""
            if lock and self._is_postgres():
                strength = {"share": "KEY SHARE", "update": "NO KEY UPDATE"}[lock]
                lock_sql = f" FOR {strength} OF _etl_t"
            found: dict[int, Any] = {}
            with self._txn(conn) as c:
                for start in range(0, len(ids), _EXISTING_CHUNK):
                    chunk = list(range(start, min(start + _EXISTING_CHUNK, len(ids))))
                    try:
                        found.update(self._existing_chunk(
                            c, table_ref, key_ref, kind, ids, chunk, lock_sql))
                    except Exception as e:
                        if not is_value_conversion_error(e):
                            raise
                        # An id does not fit the key type: ask one by one.
                        for n in chunk:
                            try:
                                found.update(self._existing_chunk(
                                    c, table_ref, key_ref, kind, ids, [n], lock_sql))
                            except Exception as single:
                                if not is_value_conversion_error(single):
                                    raise
            return [found.get(n) for n in range(len(ids))]
        except Exception as e:
            logger.error("Existence check in %s failed: %s", table, describe_error(e))
            raise

    def _existing_chunk(self, conn, table_ref, key_ref, kind, ids, chunk, lock_sql) -> dict[int, Any]:
        params: dict[str, Any] = {}
        branches = []
        for position, n in enumerate(chunk):
            params[f"p{position}"] = ids[n]
            value = f"CAST(:p{position} AS {kind})" if kind else f":p{position}"
            branches.append(f"SELECT {n} AS n, {value} AS id")
        query = (
            f"SELECT x.n AS _etl_n, _etl_t.{key_ref} AS _etl_key "
            f"FROM ({' UNION ALL '.join(branches)}) AS x "
            f"JOIN {table_ref} AS _etl_t ON _etl_t.{key_ref} = x.id{lock_sql}"
        )
        with self._savepoint(conn):
            rows = conn.execute(text(query), params).fetchall()
        return {r[0]: r[1] for r in rows}
