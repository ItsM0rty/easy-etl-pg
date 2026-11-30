import json
import logging
import os
from typing import Any

from ._files import atomic_write_json, corrupt_file_error, load_json_file

_log = logging.getLogger(__name__)


class IDMapper:
    """
    Stores and retrieves source-to-destination primary key mappings.
    Supports in-memory and persistent storage for resume capability.

    Mappings live in memory and are written to ``storage_file`` by ``save``. When
    the destination database creates the keys, a crash between two saves would lose
    the only record of which source row got which key, so those mappings are also
    appended to a journal (``storage_file`` + ``.journal``, one JSON line per batch,
    flushed and fsynced) by ``journal``. The journal is replayed when the mapper is
    created and deleted again once ``save`` has folded it into the main file.
    """

    def __init__(self, storage_file: str = "state/id_mappings.json"):
        self.storage_file = storage_file
        self.journal_file = storage_file + ".journal"
        self.mappings = {}  # {source_table: {source_pk: dest_pk}}
        self._journal_handle = None
        self._journal_repair: tuple[str, int] | None = None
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
        """Load mappings from persistent storage, then replay the journal.

        A file that exists but cannot be read, or has the wrong structure, is an
        error: silently starting empty would overwrite the saved mappings later.
        """
        if not os.path.exists(self.storage_file):
            self.mappings = {}
        else:
            data = load_json_file(self.storage_file, "ID mapping")
            if not isinstance(data, dict) or not all(isinstance(v, dict) for v in data.values()):
                raise corrupt_file_error(
                    self.storage_file, "ID mapping",
                    "expected a JSON object that maps each table name to an object of id pairs"
                )
            self.mappings = data
        self._replay_journal()

    # ---- journal ---------------------------------------------------------------

    def _replay_journal(self):
        """Apply the journal on top of the main file; idempotent.

        Only a torn final line (a write that a crash cut short: it has no line
        end) is ignored, and only when every line before it is valid. Any other
        damage raises, and nothing is changed. A torn tail is cut off before the
        next append, never while loading.
        """
        if not os.path.exists(self.journal_file):
            return
        try:
            with open(self.journal_file, "rb") as f:
                data = f.read()
        except OSError as exc:
            raise corrupt_file_error(
                self.journal_file, "ID mapping journal", f"{type(exc).__name__}: {exc}"
            ) from exc
        if not data:
            return

        pieces = data.split(b"\n")
        tail = pieces.pop()  # b"" when the data ends with a line end
        entries = []
        for number, piece in enumerate(pieces, start=1):
            entries.append(self._parse_journal_line(piece, f"line {number}"))
        repair = None
        if tail:
            offset = len(data) - len(tail)
            try:
                entry = self._parse_journal_entry(tail)
            except ValueError:
                repair = ("truncate", offset)  # torn: never acknowledged, never applied
            else:
                entries.append(entry)
                repair = ("newline", len(data))
        # Apply only now: a damaged journal changes nothing.
        for table, pairs in entries:
            for source_pk, dest_pk in pairs.items():
                self.mappings.setdefault(table, {})[str(source_pk)] = dest_pk
        self._journal_repair = repair

    def _parse_journal_line(self, piece: bytes, where: str):
        try:
            return self._parse_journal_entry(piece)
        except ValueError as exc:
            raise corrupt_file_error(
                self.journal_file, "ID mapping journal", f"{where} is damaged ({exc})"
            ) from exc

    @staticmethod
    def _parse_journal_entry(piece: bytes):
        try:
            entry = json.loads(piece.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(type(exc).__name__) from exc
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("t"), str)
            or not isinstance(entry.get("m"), dict)
        ):
            raise ValueError("unexpected structure")  # noqa: TRY004
        return entry["t"], entry["m"]

    def journal(self, source_table: str, pairs: dict):
        """Append ``{source_pk: dest_pk}`` pairs of one batch to the journal, durably.

        Returns once the line is flushed and fsynced. The pairs are not added to
        the in-memory mappings: use ``store_mapping`` for that.
        """
        if not pairs:
            return
        line = json.dumps(
            {"t": source_table, "m": {str(k): v for k, v in pairs.items()}},
            default=str, separators=(",", ":"),
        ).encode("utf-8") + b"\n"
        if self._journal_handle is None:
            self._open_journal()
        handle = self._journal_handle
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())

    def _open_journal(self):
        directory = os.path.dirname(self.journal_file) or "."
        os.makedirs(directory, exist_ok=True)
        repair, self._journal_repair = self._journal_repair, None
        created = not os.path.exists(self.journal_file)
        if repair is not None and repair[0] == "truncate":
            with open(self.journal_file, "r+b") as f:
                f.truncate(repair[1])
                f.flush()
                os.fsync(f.fileno())
        handle = open(self.journal_file, "ab")  # noqa: SIM115 (kept open between batches)
        if repair is not None and repair[0] == "newline":
            handle.write(b"\n")
        self._journal_handle = handle
        if created:
            self._fsync_directory(directory)

    @staticmethod
    def _fsync_directory(directory: str):
        """Make a newly created file's name durable (not possible everywhere)."""
        try:
            fd = os.open(directory, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _close_journal(self):
        handle, self._journal_handle = self._journal_handle, None
        if handle is not None:
            try:
                handle.close()
            except OSError:
                pass

    # ---- saving ----------------------------------------------------------------

    def save(self):
        """Save mappings to persistent storage (atomically), then drop the journal.

        A crash between the two leaves a journal whose pairs the main file already
        holds; replaying it again changes nothing.
        """
        atomic_write_json(self.storage_file, self.mappings, indent=2, default=str)
        self._close_journal()
        self._journal_repair = None
        try:
            os.unlink(self.journal_file)
        except FileNotFoundError:
            pass
        except OSError as exc:
            _log.warning("Could not delete %s (%s); it is replayed harmlessly", self.journal_file, exc)

    def clear(self):
        """Clear all mappings."""
        self.mappings = {}
        self.save()

    def clear_table(self, source_table: str):
        """Clear mappings for a specific table."""
        if source_table in self.mappings:
            del self.mappings[source_table]
            self.save()
