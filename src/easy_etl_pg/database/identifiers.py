"""Helpers for SQL identifiers (table and column names).

Names come from YAML files and may be written the way PostgreSQL would read
them (``Users``, ``public.users``) or quoted (``"Order"``, ``"My Table"``).
This module parses them and builds safe SQL; looking names up in the
catalogue is done by ``PostgresDatabase``.
"""

from collections.abc import Mapping


class AmbiguousNameError(ValueError):
    """A configured name matches two different real tables or columns.

    This is a configuration error, never a row error: loaders re-raise it
    instead of retrying row by row.
    """


def quote_ident(name: str) -> str:
    """The name as a double-quoted SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def escape_colons(sql: str) -> str:
    """Protect colons in an identifier from SQLAlchemy ``text()`` bind parsing.

    ``text()`` reads ``:name`` as a bound parameter, even inside a quoted
    identifier. ``\\:`` is its escape for a literal colon. Percent signs need
    no escape: the driver layer doubles them itself.
    """
    return sql.replace(":", "\\:")


def fold_ident(name: str) -> str:
    """PostgreSQL's case folding of an unquoted identifier (ASCII letters only)."""
    return "".join(chr(ord(c) + 32) if "A" <= c <= "Z" else c for c in name)


def parse_name(text: str) -> list[tuple[str, bool]] | None:
    """Split a possibly qualified name into ``(value, was_quoted)`` parts.

    Parts are separated by dots outside double quotes; ``""`` inside quotes is
    one quote. Unquoted parts keep every other character as written (spaces,
    colons, percent signs, a stray quote) and lose surrounding spaces. Returns
    None for an empty or malformed name (unterminated quote, empty part,
    junk after a closing quote).
    """
    s = text.strip()
    parts: list[tuple[str, bool]] = []
    i, n = 0, len(s)
    while True:
        while i < n and s[i] == " ":
            i += 1
        if i < n and s[i] == '"':
            j, buf = i + 1, []
            while True:
                if j >= n:
                    return None
                if s[j] == '"':
                    if j + 1 < n and s[j + 1] == '"':
                        buf.append('"')
                        j += 2
                        continue
                    break
                buf.append(s[j])
                j += 1
            j += 1
            while j < n and s[j] == " ":
                j += 1
            value = "".join(buf)
            if not value:
                return None
            parts.append((value, True))
            if j >= n:
                return parts
            if s[j] != ".":
                return None
            i = j + 1
        else:
            j = s.find(".", i)
            raw = (s[i:] if j < 0 else s[i:j]).strip()
            if not raw:
                return None
            parts.append((raw, False))
            if j < 0:
                return parts
            i = j + 1


def name_candidates(value: str, quoted: bool) -> list[str]:
    """Real names a written name can stand for: exact when quoted, else the
    PostgreSQL lower-case form and the exact spelling."""
    if quoted:
        return [value]
    folded = fold_ident(value)
    return [folded] if folded == value else [folded, value]


def column_parts(column: str) -> tuple[str, bool]:
    """``(name, quoted)`` for a configured column name (never split on dots)."""
    parts = parse_name(column)
    if parts is not None and len(parts) == 1:
        return parts[0]
    return column.strip(), False


def match_column(column: str, real: Mapping, where: str = "") -> str | None:
    """The real column a configured name refers to, or None if there is none.

    Raises AmbiguousNameError when the lower-case form and the exact spelling
    are two different real columns (quote the intended one).
    """
    value, quoted = column_parts(column)
    hits = [c for c in name_candidates(value, quoted) if c in real]
    if len(hits) > 1:
        raise AmbiguousNameError(
            f"Column '{column}'{where} matches two different columns, "
            f"{quote_ident(hits[0])} and {quote_ident(hits[1])}; write the one you mean "
            "in double quotes (inside the YAML text, for example '\"name\"')"
        )
    return hits[0] if hits else None


def canonical_columns(
    names, real: Mapping, where: str = ""
) -> dict[str, str]:
    """Configured column name -> real column name, for every name that exists.

    Raises AmbiguousNameError for an ambiguous name. Names that are not in
    ``real`` are left out.
    """
    out = {}
    for name in names:
        hit = match_column(name, real, where)
        if hit is not None:
            out[name] = hit
    return out


def check_distinct_columns(names, real: Mapping, where: str = "") -> dict[str, str]:
    """Like ``canonical_columns``, and also raises when two different spellings
    refer to the same real column (they would overwrite each other)."""
    mapping = canonical_columns(names, real, where)
    seen: dict[str, str] = {}
    for name, hit in mapping.items():
        other = seen.setdefault(hit, name)
        if other != name:
            raise AmbiguousNameError(
                f"Columns '{other}' and '{name}'{where} both refer to the column "
                f"{quote_ident(hit)}; use one spelling"
            )
    return mapping
