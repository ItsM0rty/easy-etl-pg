"""Abstract database interface and error-description helper."""

import contextlib
from abc import ABC, abstractmethod
from collections.abc import Sequence

import psycopg
from sqlalchemy import exc as sa_exc

VALID_STRATEGIES = ("ignore", "update", "replace", "insert")


def describe_error(exc: BaseException) -> str:
    """Return a log-safe description of a database error.

    Driver and SQLAlchemy messages can embed row values (for example the
    ``DETAIL: Key (col)=(value) already exists`` line of a unique violation).
    This returns only the exception class and, when available, the driver's
    primary message, which never contains row data.
    """
    orig = getattr(exc, "orig", None) or exc
    diag = getattr(orig, "diag", None)
    primary = getattr(diag, "message_primary", None) if diag is not None else None
    name = type(orig).__name__
    return f"{name}: {primary}" if primary else name


def validate_strategy(strategy, where: str = "conflict_strategy") -> str:
    """Return ``strategy`` if it is one of ignore, update, replace, insert."""
    if strategy not in VALID_STRATEGIES:
        raise ValueError(
            f"Invalid {where}: {strategy!r}. Use one of: {', '.join(VALID_STRATEGIES)}"
        )
    return strategy


def validate_conflict_columns(columns, where: str = "conflict_columns") -> list[str] | None:
    """Check that ``columns`` is None or a non-empty list of column names."""
    if columns is None:
        return None
    if (
        not isinstance(columns, Sequence)
        or isinstance(columns, (str, bytes))
        or not columns
        or not all(isinstance(c, str) and c.strip() for c in columns)
    ):
        raise ValueError(f"Invalid {where}: expected a non-empty list of column names")
    return list(columns)


def validate_batch_size(value, where: str = "batch_size") -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{where} must be an integer of at least 1")
    return value


# SQLSTATE classes that mean the connection or server is gone or unusable:
# 08 connection exception, 53 insufficient resources, 57 operator intervention
# (shutdown, crash). 57014 (query cancelled, e.g. a statement timeout) is
# excluded on purpose: a timeout can be caused by one slow batch, so the
# row-by-row fallback may still succeed and is bounded by the same timeout.
_FATAL_SQLSTATE_CLASSES = ("08", "53", "57")
_ROW_LEVEL_SQLSTATES = ("57014",)


def is_fatal_db_error(exc: BaseException) -> bool:
    """True when ``exc`` means the database is unreachable or gone.

    Such errors must stop a load: retrying every row would just repeat the
    failure. Errors that one bad row can cause (SQLSTATE classes 22, 23, 42,
    adaptation errors, transient class 40) and sqlite errors are not fatal.
    """
    if getattr(exc, "connection_invalidated", False):
        return True
    if isinstance(exc, (OSError, sa_exc.TimeoutError)):
        return True
    orig = getattr(exc, "orig", None) or exc
    if isinstance(orig, OSError):
        return True
    if isinstance(orig, (psycopg.OperationalError, psycopg.InterfaceError)):
        state = getattr(orig, "sqlstate", None)
        if not state:
            return True
        return state[:2] in _FATAL_SQLSTATE_CLASSES and state not in _ROW_LEVEL_SQLSTATES
    return False


def is_value_conversion_error(exc: BaseException) -> bool:
    """True only when a value cannot be converted to a column's type.

    Used when checking saved ids. Every other error (missing permission, lock
    timeout, deadlock, ...) says nothing about whether a row exists, so it must
    never be taken to mean that the row is missing.
    """
    orig = getattr(exc, "orig", None) or exc
    state = getattr(orig, "sqlstate", None) or ""
    return state[:2] == "22" or state == "42846"


def validate_replace_keys(rows, key_columns) -> None:
    """Check that every row carries every key column with a non-NULL value.

    Used before any write of the replace strategy: a missing or NULL key
    column would otherwise widen the DELETE and remove unrelated rows. Only
    column names appear in the error, never row values.
    """
    if not key_columns:
        raise ValueError("Replace strategy needs at least one key column")
    for index, row in enumerate(rows):
        bad = [col for col in key_columns if row.get(col) is None]
        if bad:
            raise ValueError(
                f"Replace strategy: row {index} has a missing or NULL key column: {', '.join(bad)}"
            )


class BaseDatabase(ABC):
    @abstractmethod
    def connect(self):
        pass

    @abstractmethod
    def fetch(self, query, params=None):
        pass

    @abstractmethod
    def execute(self, query, params=None):
        pass

    @abstractmethod
    def bulk_insert(self, table, rows):
        pass

    def table_sql(self, table: str) -> str:
        """A safe SQL reference for a configured table name.

        The default returns the name as given. PostgresDatabase resolves it in
        the catalogue and quotes it (see identifiers.py).
        """
        return table

    def table_name(self, table: str) -> str:
        """The resolved table name as SQL identifier text, for use as a BOUND value
        (for example ``CAST(:t AS regclass)``); unlike ``table_sql`` it has no
        text() escaping. Default: the name as given."""
        return table

    def column_sql(self, table: str, column: str) -> str:
        """A safe SQL reference for a configured column of ``table`` (default: as given)."""
        return column

    def column_names(self, table: str) -> dict[str, str] | None:
        """Real column name -> type name of ``table``, or None when unknown (default)."""
        return None

    def catalog_scope(self):
        """Context manager: catalogue lookups may be reused inside it (default: no-op)."""
        return contextlib.nullcontext()

    def replace_rows(self, table, rows, key_columns) -> int:
        """Delete rows matching each row's key, then insert it, all in ONE transaction.

        Everything rolls back if any statement fails. Implementations must
        validate keys with ``validate_replace_keys`` before writing.
        """
        raise NotImplementedError(f"{type(self).__name__} does not support replace_rows")
