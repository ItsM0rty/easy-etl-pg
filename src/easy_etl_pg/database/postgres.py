"""PostgreSQL access through SQLAlchemy.

Security note: table and column names are interpolated into SQL text. They
must come from trusted schema files, never from end-user input. Values are
always passed as bound parameters.
"""

import logging
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.orm import sessionmaker

from .base import BaseDatabase, describe_error, validate_replace_keys

logger = logging.getLogger(__name__)

_REQUIRED_KEYS = ("host", "name", "username", "password")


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


class PostgresDatabase(BaseDatabase):
    def __init__(self, config: dict[str, Any]):
        self.config = config
        self.engine = None
        self.Session = None

    def connect(self):
        self.close()
        url = build_url(self.config)
        # Never log the password: render_as_string(hide_password=True) masks it.
        logger.info("Connecting to: %s", url.render_as_string(hide_password=True))
        self.engine = create_engine(
            url,
            pool_size=10,
            max_overflow=20,
            future=True,
            echo=False,
            hide_parameters=True,
        )
        self.Session = sessionmaker(bind=self.engine)

    def close(self):
        """Dispose of the connection pool (safe to call repeatedly)."""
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

    @staticmethod
    def _insert_query(
        table: str,
        columns: list[str],
        conflict_columns: list[str] | None = None,
        update_columns: list[str] | None = None,
        ignore: bool = False,
    ) -> str:
        """Build the INSERT statement (with optional ON CONFLICT clause)."""
        placeholders = ", ".join(f":{col}" for col in columns)
        query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders})"

        if conflict_columns:
            conflict_cols = ", ".join(conflict_columns)
            if ignore:
                query += f" ON CONFLICT ({conflict_cols}) DO NOTHING"
            else:
                cols = update_columns or [c for c in columns if c not in conflict_columns]
                if cols:
                    updates = ", ".join(f"{col} = EXCLUDED.{col}" for col in cols)
                    query += f" ON CONFLICT ({conflict_cols}) DO UPDATE SET {updates}"
                else:
                    query += f" ON CONFLICT ({conflict_cols}) DO NOTHING"
        return query

    def replace_rows(self, table: str, rows: list[dict[str, Any]], key_columns: list[str]) -> int:
        """Replace rows by key: DELETE then INSERT per row, in ONE transaction.

        Keys are validated before anything is written. If any statement fails
        the whole transaction rolls back, so the old rows survive.
        """
        if not rows:
            return 0
        validate_replace_keys(rows, key_columns)
        delete_query = (
            f"DELETE FROM {table} WHERE " + " AND ".join(f"{c} = :{c}" for c in key_columns)
        )
        try:
            with self.engine.begin() as conn:
                for row in rows:
                    conn.execute(text(delete_query), {c: row[c] for c in key_columns})
                    conn.execute(text(self._insert_query(table, list(row.keys()))), row)
            return len(rows)
        except Exception as e:
            # Row values are deliberately not logged.
            logger.error(
                "Replace in %s failed and was rolled back (%d rows): %s",
                table, len(rows), describe_error(e)
            )
            raise

    def bulk_insert(
        self,
        table: str,
        rows: list[dict[str, Any]],
        conflict_columns: list[str] | None = None,
        update_columns: list[str] | None = None,
        ignore: bool = False,
    ) -> int:
        """Bulk insert with optional ON CONFLICT handling. Returns len(rows)."""
        if not rows:
            return 0

        query = self._insert_query(
            table, list(rows[0].keys()), conflict_columns, update_columns, ignore
        )

        try:
            with self.engine.begin() as conn:
                conn.execute(text(query), rows)
            return len(rows)
        except Exception as e:
            # Row values are deliberately not logged.
            logger.error(
                "Bulk insert into %s failed (%d rows): %s", table, len(rows), describe_error(e)
            )
            logger.debug("Failed statement: %s", query)
            raise
