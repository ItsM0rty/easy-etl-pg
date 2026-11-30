# ruff: noqa: TRY004
"""Generic, reusable transformer functions.

Each transformer takes ``(value, source_row, mapping, context)`` (a single
``value`` argument is also accepted) and returns the transformed value.
Functions whose names start with an underscore are not registered.
"""

import logging
import math
import re
from decimal import Decimal
from typing import Any

from . import _dates

logger = logging.getLogger(__name__)


def _text(value: Any) -> str:
    """Text form of a value. Bytes are decoded as UTF-8 (a bad byte is a ValueError)."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8")
    return str(value)


def lowercase(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert string to lowercase. Non-text values are returned unchanged."""
    return value.lower() if isinstance(value, str) else value

def uppercase(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert string to uppercase. Non-text values are returned unchanged."""
    return value.upper() if isinstance(value, str) else value

def trim(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Trim whitespace from string. Non-text values are returned unchanged."""
    return value.strip() if isinstance(value, str) else value

def normalize_email(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Normalize email address (lowercase, trimmed). Non-text values are returned unchanged."""
    if not isinstance(value, str):
        return value
    return value.lower().strip()

def split_first_name(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Split fullname and return first part as first name."""
    if value is None or value == "":
        return ""
    parts = _text(value).strip().split()
    return parts[0] if parts else ""

def split_last_name(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Split fullname and return remaining parts as last name."""
    if value is None or value == "":
        return ""
    parts = _text(value).strip().split()
    return " ".join(parts[1:]) if len(parts) > 1 else ""


_TRUE_WORDS = {"true", "1", "yes", "y", "t"}
_FALSE_WORDS = {"false", "0", "no", "n", "f"}


def _parse_bool(value: Any) -> bool | None:
    """True/False for a recognised value, None when the value is not recognised."""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return None if math.isnan(value) else value != 0
    if isinstance(value, int):
        return value != 0
    if isinstance(value, Decimal):
        return None if value.is_nan() else value != 0
    if isinstance(value, str):
        word = value.strip().lower()
        if word in _TRUE_WORDS:
            return True
        if word in _FALSE_WORDS:
            return False
    return None


def invert_boolean(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> bool | None:
    """Invert boolean value (e.g., banned=True becomes is_active=False).

    Parsing is the same as ``to_boolean`` (numbers, Decimal, true/false, yes/no, y/n,
    t/f, 1/0). A value that is not recognised returns None (NULL), never True.
    A None input returns False (unchanged).
    """
    if value is None:
        return False
    parsed = _parse_bool(value)
    return None if parsed is None else not parsed


def concat(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Concatenate multiple fields. Missing and None fields are skipped."""
    fields = mapping.get("concat_fields", [])
    separator = mapping.get("separator", " ")
    parts = [_text(source_row[f]) for f in fields if source_row.get(f) is not None]
    return separator.join(parts)

def prefix(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Add prefix to value (None and empty text are returned unchanged)."""
    prefix_text = mapping.get("prefix")
    if value is None or (isinstance(value, str) and value == ""):
        return value
    return f"{'' if prefix_text is None else prefix_text}{_text(value)}"

def suffix(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Add suffix to value (None and empty text are returned unchanged)."""
    suffix_text = mapping.get("suffix")
    if value is None or (isinstance(value, str) and value == ""):
        return value
    return f"{_text(value)}{'' if suffix_text is None else suffix_text}"

def default_empty(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> Any:
    """Replace empty string with default."""
    default_value = mapping.get("default", None)
    return default_value if value is None or (isinstance(value, str) and value == "") else value

def strip_html(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Remove HTML tags from string."""
    if value is None or (isinstance(value, str) and value == ""):
        return value
    return re.sub(r'<[^>]+>', '', _text(value))

def truncate(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Truncate string to max length."""
    max_length = mapping.get("max_length", 255)
    if value is None or (isinstance(value, str) and value == ""):
        return value
    return _text(value)[:max_length]

def combine_address(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Combine multiple address fields into one."""
    fields = mapping.get("concat_fields", [])
    separator = mapping.get("separator", ", ")

    parts = []
    for field in fields:
        val = source_row.get(field)
        if val is not None and _text(val).strip():
            parts.append(_text(val).strip())

    return separator.join(parts) if parts else ""


_INT_TEXT = re.compile(r"[+-]?([0-9]+)(?:\.([0-9]+))?", re.ASCII)
_FLOAT_TEXT = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", re.ASCII)


def _numeric_text(value: Any) -> str | None:
    """Stripped text of a str or bytes value, None for other types or undecodable bytes."""
    if isinstance(value, (bytes, bytearray)):
        try:
            value = bytes(value).decode("ascii")
        except UnicodeDecodeError:
            return None
    if isinstance(value, str):
        return value.strip()
    return None


def to_int_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> Any:
    """
    Convert value to an integer, or return None.

    Whole numbers only: '1.0', Decimal('2') and 3.0 are accepted, 1.5 is not
    (it is never truncated). Large integers keep every digit. Returns None for
    empty text, NaN, infinity, booleans, underscores, exponents and non-numeric text.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or not value.is_integer():
            return None
        return int(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            return None
        numerator, denominator = value.as_integer_ratio()
        return numerator if denominator == 1 else None
    text = _numeric_text(value)
    if text is None:
        return None
    match = _INT_TEXT.fullmatch(text)
    if match is None or (match.group(2) and match.group(2).strip("0")):
        return None
    return int(text.split(".")[0])

def default_current_timestamp(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Return current timestamp if value is None."""
    from datetime import datetime
    if value is None:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return value

def to_date(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert value to a date string (YYYY-MM-DD), or return the mapping default.

    Numeric dates are day first; year-first input is year-month-day. The date is
    returned as written (no time zone conversion). None gives ``default``; blank or
    short unparseable text gives None. Any other value that is not a valid date
    raises ValueError (the message never contains the value).
    """
    mapping = mapping or {}
    if value is None:
        return mapping.get("default", None)
    parsed = _dates.parse(value)
    if parsed is not None:
        return _dates.format_date(parsed)
    if isinstance(value, str):
        if len(value) < 10 or not value.strip():
            return None
        raise ValueError("to_date: value is not a valid date (numeric dates are day first, year-first is YYYY-MM-DD)")
    if not value:
        return mapping.get("default", None)
    raise ValueError("to_date: value is not a valid date")

def to_date_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """Convert value to date string or return null for invalid values."""
    parsed = _dates.parse(value)
    return None if parsed is None else _dates.format_date(parsed)

def to_float_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> float | None:
    """Convert value to float, or None for empty, invalid, NaN, infinite or boolean input."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (bytes, bytearray, str)):
        text = _numeric_text(value)
        if text is None or _FLOAT_TEXT.fullmatch(text) is None:
            return None
        value = text
    elif isinstance(value, Decimal):
        if not value.is_finite():
            return None
    elif not isinstance(value, (int, float)):
        return None
    try:
        result = float(value)
    except (ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None

def to_string(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert value to string."""
    return _text(value) if value is not None else ""


def _legacy_would_guess(text: str) -> bool:
    """True when the old lenient parser would have turned this text into some date."""
    try:
        from dateutil import parser
        return 1000 <= parser.parse(text).year <= 9999
    except Exception:  # noqa: BLE001
        return False


def to_timestamp(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """
    Convert value to a timestamp string, or return the mapping default.

    Output is ``YYYY-MM-DD HH:MM:SS``, plus ``.ffffff`` when there are fractional
    seconds and ``+HH:MM`` when the input carried a UTC offset (aware datetimes stay
    aware). Numeric dates are day first, year-first input is year-month-day. Numbers
    are epoch seconds (local time). Unparseable input returns the default (None). Text the
    old lenient parser would have guessed (for example the month-first 01/13/2020)
    and booleans raise ValueError (the message never contains the value).
    """
    mapping = mapping or {}
    if value is None:
        return mapping.get("default", None)
    parsed = _dates.parse(value, allow_epoch=True)
    if parsed is not None:
        return _dates.format_timestamp(parsed)
    if isinstance(value, bool):
        raise ValueError("to_timestamp: a boolean is not a timestamp")
    if isinstance(value, str) and _legacy_would_guess(value):
        raise ValueError(
            "to_timestamp: value is not a valid date (numeric dates are day first, "
            "year-first is YYYY-MM-DD); it was not guessed"
        )
    return mapping.get("default", None)

def to_timestamp_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """Convert value to timestamp string (see ``to_timestamp``) or return null for invalid values."""
    parsed = _dates.parse(value, allow_epoch=True)
    return None if parsed is None else _dates.format_timestamp(parsed)

def to_boolean(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> bool:
    """Convert value to boolean. Unrecognised values are False."""
    return bool(_parse_bool(value))


def sanitize_date(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """
    Sanitize date values to YYYY-MM-DD (as written, no zone conversion).
    Numeric dates are day first; epoch numbers are seconds, read in local time.
    Returns None for invalid dates.
    """
    parsed = _dates.parse(value, allow_epoch=True)
    return None if parsed is None else _dates.format_date(parsed)
