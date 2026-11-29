"""Abstract database interface and error-description helper."""

from abc import ABC, abstractmethod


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

    def replace_rows(self, table, rows, key_columns) -> int:
        """Delete rows matching each row's key, then insert it, all in ONE transaction.

        Everything rolls back if any statement fails. Implementations must
        validate keys with ``validate_replace_keys`` before writing.
        """
        raise NotImplementedError(f"{type(self).__name__} does not support replace_rows")
