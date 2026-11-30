"""Shared date and timestamp parser used by the date transformers.

Rules:
  * Year-first input (``2020-01-02``, ``2020/01/02``, ``20200102``) is year, month, day.
  * Every other numeric date is DAY first (``02/01/2020`` is 2 January). A date that
    is only valid month first (``01/13/2020``) is invalid; it is never guessed.
  * Month names (English, full or abbreviated) are accepted: ``5 Jan 2020``,
    ``January 5, 2020``, ``2020 Jan 5``.
  * Two-digit years, impossible dates, trailing text and years outside 1-9999 are invalid.
  * A UTC offset (``Z``, ``+05``, ``+0545``, ``-05:30``) and fractional seconds are kept.

Names start with an underscore so that the transformer registry ignores this module.
"""

import math
import re
from datetime import date, datetime, timedelta, timezone

_MONTHS = {
    name: number
    for number, names in enumerate(
        [
            ("january", "jan"), ("february", "feb"), ("march", "mar"), ("april", "apr"),
            ("may",), ("june", "jun"), ("july", "jul"), ("august", "aug"),
            ("september", "sep", "sept"), ("october", "oct"), ("november", "nov"),
            ("december", "dec"),
        ],
        start=1,
    )
    for name in names
}

_FLAGS = re.ASCII | re.IGNORECASE

_TIME = (
    r"(?P<hour>[0-9]{1,2}):(?P<minute>[0-9]{2})(?::(?P<second>[0-9]{2})(?:\.(?P<frac>[0-9]+))?)?"
    r"(?:\s*(?P<ampm>[ap]m))?"
    r"(?:\s*(?P<zone>z|utc|gmt|[+-][0-9]{2}(?::?[0-9]{2})?))?"
)
_TIME_PART = rf"(?:(?:\s+|T){_TIME})?"

_DATE_PATTERNS = [
    # year first: year-month-day
    re.compile(r"(?P<y>[0-9]{4})(?P<sep>[-/.])(?P<m>[0-9]{1,2})(?P=sep)(?P<d>[0-9]{1,2})", _FLAGS),
    re.compile(r"(?P<y>[0-9]{4})(?P<m>[0-9]{2})(?P<d>[0-9]{2})", _FLAGS),
    # everything else numeric is day first: day-month-year
    re.compile(r"(?P<d>[0-9]{1,2})(?P<sep>[-/.])(?P<m>[0-9]{1,2})(?P=sep)(?P<y>[0-9]{4})", _FLAGS),
    # month names
    re.compile(r"(?P<d>[0-9]{1,2})(?:st|nd|rd|th)?[\s-]+(?P<mon>[a-z]+)\.?,?[\s-]+(?P<y>[0-9]{4})", _FLAGS),
    re.compile(r"(?P<mon>[a-z]+)\.?\s+(?P<d>[0-9]{1,2})(?:st|nd|rd|th)?,?\s+(?P<y>[0-9]{4})", _FLAGS),
    re.compile(r"(?P<y>[0-9]{4})[\s-]+(?P<mon>[a-z]+)\.?[\s-]+(?P<d>[0-9]{1,2})(?:st|nd|rd|th)?", _FLAGS),
]
_WEEKDAY = re.compile(
    r"(?:mon|tue|tues|wed|thu|thur|thurs|fri|sat|sun)[a-z]*\.?,?\s+", re.ASCII | re.IGNORECASE
)
_FULL = [re.compile(rf"{p.pattern}{_TIME_PART}", _FLAGS) for p in _DATE_PATTERNS]


def _zone(text: str | None):
    if text is None:
        return None
    lowered = text.lower()
    if lowered in ("z", "utc", "gmt"):
        return timezone.utc
    sign = -1 if lowered[0] == "-" else 1
    digits = lowered[1:].replace(":", "")
    hours = int(digits[:2])
    minutes = int(digits[2:4]) if len(digits) > 2 else 0
    if hours > 23 or minutes > 59:
        raise ValueError("offset out of range")
    return timezone(sign * timedelta(hours=hours, minutes=minutes))


def parse_string(text: str) -> tuple[datetime, bool] | None:
    """Parse a date or timestamp string.

    Returns ``(datetime, has_time)`` or ``None`` when the text is not a valid date.
    The datetime is aware only when the text carried an offset.
    """
    text = text.strip()
    if not text or len(text) > 64:
        return None
    weekday = _WEEKDAY.match(text)
    if weekday and len(text) > weekday.end() and text[weekday.end()].isalnum():
        text = text[weekday.end():]  # a leading weekday name is ignored (Thu, 02 Jan 2020)
    for pattern in _FULL:
        match = pattern.fullmatch(text)
        if match is None:
            continue
        groups = match.groupdict()
        try:
            if groups.get("mon") is not None:
                month = _MONTHS.get(groups["mon"].lower())
                if month is None:
                    continue
            else:
                month = int(groups["m"])
            hour = int(groups["hour"]) if groups["hour"] is not None else 0
            if groups["ampm"] is not None:
                if not 1 <= hour <= 12:
                    return None
                hour = hour % 12 + (12 if groups["ampm"].lower() == "pm" else 0)
            frac = groups["frac"]
            micro = int((frac + "000000")[:6]) if frac else 0
            parsed = datetime(
                int(groups["y"]), month, int(groups["d"]), hour,
                int(groups["minute"]) if groups["minute"] is not None else 0,
                int(groups["second"]) if groups["second"] is not None else 0,
                micro, tzinfo=_zone(groups["zone"]),
            )
        except (ValueError, OverflowError):
            return None
        return parsed, groups["hour"] is not None
    return None


def parse_epoch(value) -> datetime | None:
    """Epoch seconds as a naive datetime in the machine's local time zone.

    Returns None when out of range.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    try:
        return datetime.fromtimestamp(value)
    except (OverflowError, OSError, ValueError):
        return None


def parse(value, allow_epoch: bool = False) -> datetime | None:
    """Parse ``value`` (str, datetime, date or optionally epoch seconds)."""
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    if isinstance(value, str):
        result = parse_string(value)
        return result[0] if result else None
    if allow_epoch:
        return parse_epoch(value)
    return None


def format_date(value: datetime) -> str:
    """The date exactly as held by the value (no zone conversion)."""
    return f"{value.year:04d}-{value.month:02d}-{value.day:02d}"


def format_timestamp(value: datetime) -> str:
    """``YYYY-MM-DD HH:MM:SS[.ffffff][+HH:MM]``; fraction and offset only when present."""
    text = f"{format_date(value)} {value.hour:02d}:{value.minute:02d}:{value.second:02d}"
    if value.microsecond:
        text += f".{value.microsecond:06d}".rstrip("0")
    offset = value.utcoffset()
    if offset is not None:
        total = int(offset.total_seconds())
        sign = "-" if total < 0 else "+"
        total = abs(total)
        hours, rest = divmod(total, 3600)
        minutes, seconds = divmod(rest, 60)
        text += f"{sign}{hours:02d}:{minutes:02d}"
        if seconds:
            text += f":{seconds:02d}"
    return text
