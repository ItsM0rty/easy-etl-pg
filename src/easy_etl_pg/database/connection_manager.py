"""Loads source/destination connection configs and opens the databases."""

import logging
import os
import re
from pathlib import Path
from typing import Any

import yaml

from .postgres import PostgresDatabase, parse_connect_timeout

logger = logging.getLogger(__name__)

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


class ConfigError(ValueError):
    """Raised for invalid or incomplete configuration."""


def expand_env(value: Any, source: str = "config") -> Any:
    """Recursively expand ``${VAR}`` / ``${VAR:-default}`` in string values.

    A missing variable without a default raises ConfigError that names the
    variable (never any value).
    """
    if isinstance(value, str):

        def repl(match):
            name, default = match.group(1), match.group(2)
            if name in os.environ:
                return os.environ[name]
            if default is not None:
                return default
            raise ConfigError(
                f"Environment variable '{name}' referenced in {source} is not set"
            )

        return _ENV_PATTERN.sub(repl, value)
    if isinstance(value, dict):
        return {k: expand_env(v, source) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env(v, source) for v in value]
    return value


class ConnectionManager:
    """Holds the source and destination databases.

    Config files default to ``<config_dir>/source.yaml`` and
    ``<config_dir>/destination.yaml`` and look like::

        database:
          host: localhost
          port: 5432
          name: mydb
          username: ${DB_USER}
          password: ${DB_PASSWORD:-}
    """

    def __init__(self, config_dir="config"):
        self.config_dir = config_dir
        self.source = None
        self.destination = None

    def load_yaml(self, path):
        path = Path(path)
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        if not isinstance(data, dict) or not isinstance(data.get("database"), dict):
            raise ConfigError(f"{path}: expected a top-level 'database' mapping")
        data = expand_env(data, source=str(path))
        # YAML turns yes, 0123 or 12345 into a bool or number, which would
        # silently become a different text. Values from ${VAR} are always text.
        # Only the key name is reported, never the value.
        for key in ("username", "password"):
            value = data["database"].get(key)
            if value is not None and not isinstance(value, str):
                raise ConfigError(
                    f"{path}: database.{key} was read as {type(value).__name__}, not text; "
                    f"put it in quotes (for example {key}: \"...\")"
                )
        timeout = data["database"].get("connect_timeout")
        if timeout is not None:
            try:
                data["database"]["connect_timeout"] = parse_connect_timeout(timeout)
            except ValueError:
                raise ConfigError(
                    f"{path}: database.connect_timeout must be a whole number of seconds, "
                    f"at least 1 (got a value of type {type(timeout).__name__})"
                ) from None
        return data

    def connect(self, source_path: str | None = None, dest_path: str | None = None):
        source_path = source_path or Path(self.config_dir) / "source.yaml"
        dest_path = dest_path or Path(self.config_dir) / "destination.yaml"
        source_config = self.load_yaml(source_path)
        dest_config = self.load_yaml(dest_path)
        self.source = PostgresDatabase(source_config["database"])
        self.destination = PostgresDatabase(dest_config["database"])
        try:
            self.source.connect()
            self.destination.connect()
        except BaseException:
            # Do not leave the source pool open if the destination failed.
            self.close()
            self.source = None
            self.destination = None
            raise

    def close(self):
        """Dispose both connection pools."""
        for db in (self.source, self.destination):
            if db is not None:
                db.close()
