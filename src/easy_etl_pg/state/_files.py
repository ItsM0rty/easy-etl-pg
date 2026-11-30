"""Shared helpers for the JSON state files (atomic writes, strict loading)."""

import json
import os
import tempfile
from typing import Any


def atomic_write_json(path: str, data: Any, **dump_kwargs: Any) -> None:
    """Write ``data`` as JSON to ``path`` so a crash never leaves a truncated file.

    The data is written to a temporary file in the same directory, flushed and
    fsynced, and then moved over the target with ``os.replace``.
    """
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".state_", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, **dump_kwargs)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def load_json_file(path: str, what: str) -> Any:
    """Read a JSON state file; raise a clear ValueError if it cannot be read.

    The file is never modified. ``what`` names the kind of file for the message.
    """
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise corrupt_file_error(path, what, f"{type(exc).__name__}: {exc}") from exc


def corrupt_file_error(path: str, what: str, reason: str) -> ValueError:
    return ValueError(
        f"The {what} file {path} cannot be used ({reason}). It was left untouched. "
        "Restore it from a backup, or move it away to start over."
    )
