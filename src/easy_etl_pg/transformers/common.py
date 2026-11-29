
"""Generic, reusable transformer functions.

Each transformer takes ``(value, source_row, mapping, context)`` (a single
``value`` argument is also accepted) and returns the transformed value.
Functions whose names start with an underscore are not registered.
"""

import logging
from typing import Any

logger = logging.getLogger(__name__)

def lowercase(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert string to lowercase."""
    return value.lower() if value else value

def uppercase(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert string to uppercase."""
    return value.upper() if value else value

def trim(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Trim whitespace from string."""
    return value.strip() if value else value

def normalize_email(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Normalize email address."""
    if not value:
        return value
    return value.lower().strip()

def split_first_name(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Split fullname and return first part as first name."""
    if not value:
        return ""
    parts = str(value).strip().split()
    return parts[0] if parts else ""

def split_last_name(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Split fullname and return remaining parts as last name."""
    if not value:
        return ""
    parts = str(value).strip().split()
    return " ".join(parts[1:]) if len(parts) > 1 else ""

def invert_boolean(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> bool:
    """Invert boolean value (e.g., banned=True becomes is_active=False)."""
    if value is None:
        return False
    return not bool(value)


def concat(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Concatenate multiple fields."""
    fields = mapping.get("concat_fields", [])
    separator = mapping.get("separator", " ")
    parts = [str(source_row.get(f, "")) for f in fields]
    return separator.join(parts)

def prefix(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Add prefix to value."""
    prefix_text = mapping.get("prefix", "")
    return f"{prefix_text}{value}" if value else value

def suffix(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Add suffix to value."""
    suffix_text = mapping.get("suffix", "")
    return f"{value}{suffix_text}" if value else value

def default_empty(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> Any:
    """Replace empty string with default."""
    default_value = mapping.get("default", None)
    return default_value if value == "" or value is None else value

def strip_html(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Remove HTML tags from string."""
    import re
    if not value:
        return value
    return re.sub(r'<[^>]+>', '', str(value))

def truncate(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Truncate string to max length."""
    max_length = mapping.get("max_length", 255)
    if not value:
        return value
    return str(value)[:max_length]

def combine_address(value: Any, source_row: dict, mapping: dict, context: dict | None = None) -> str:
    """Combine multiple address fields into one."""
    fields = mapping.get("concat_fields", [])
    separator = mapping.get("separator", ", ")
    
    parts = []
    for field in fields:
        val = source_row.get(field, "")
        if val and str(val).strip():
            parts.append(str(val).strip())
    
    return separator.join(parts) if parts else ""


def to_int_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> Any:
    """
    Convert value to integer or return None if invalid.
    Handles empty strings, None, and non-numeric values.
    """
    if value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        # Remove whitespace and check if empty
        cleaned = value.strip()
        if cleaned == "":
            return None
        # Check if it's a valid integer
        try:
            return int(cleaned)
        except ValueError:
            return None
    # If it's already a number
    try:
        return int(value)
    except (ValueError, TypeError):
        return None

def default_current_timestamp(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Return current timestamp if value is None."""
    from datetime import datetime
    if value is None:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return value

def to_date(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert value to date string or return default."""
    mapping = mapping or {}
    if value is None:
        return mapping.get("default", None)
    
    from datetime import datetime
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, str):
        try:
            # Try to parse various date formats
            for fmt in ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"]:
                try:
                    dt = datetime.strptime(value, fmt)
                    return dt.strftime("%Y-%m-%d")
                except ValueError:
                    continue
            return value[:10] if len(value) >= 10 else None
        except Exception:  # noqa: BLE001
            return mapping.get("default", None)
    return str(value)[:10] if value else mapping.get("default", None)

def to_date_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """Convert value to date string or return null for invalid values."""
    from datetime import datetime
    
    if value is None:
        return None
    
    if isinstance(value, datetime):
        if 1000 <= value.year <= 9999:
            return value.strftime("%Y-%m-%d")
        return None
    
    if isinstance(value, str):
        for fmt in ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"]:
            try:
                dt = datetime.strptime(value, fmt)
                if 1000 <= dt.year <= 9999:
                    return dt.strftime("%Y-%m-%d")
                return None
            except ValueError:
                continue
        # If it looks like a date but has invalid year
        import re
        match = re.search(r'(\d{4})-(\d{2})-(\d{2})', value)
        if match:
            year = int(match.group(1))
            if 1000 <= year <= 9999:
                return value[:10]
        return None
    
    return None

def to_float_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> float | None:
    """Convert value to float or return null."""
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None

def to_string(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str:
    """Convert value to string."""
    return str(value) if value is not None else ""


def to_timestamp(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """
    Convert value to timestamp string or return default.
    Handles invalid dates gracefully.
    """
    mapping = mapping or {}
    if value is None:
        return mapping.get("default", None)
    
    from datetime import datetime
    
    # If it's already a datetime object
    if isinstance(value, datetime):
        # Check if year is valid (between 1000 and 9999)
        if 1000 <= value.year <= 9999:
            return value.strftime("%Y-%m-%d %H:%M:%S")
        return mapping.get("default", None)
    
    # If it's a string
    if isinstance(value, str):
        # First, check for invalid years
        import re
        year_match = re.search(r'(\d{4})', value)
        if year_match:
            year = int(year_match.group(1))
            if year < 1000 or year > 9999:
                logger.warning("Invalid year in date value - skipping")
                return mapping.get("default", None)
        
        # Try to parse various datetime formats
        for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d", "%Y-%m-%d %H:%M"]:
            try:
                dt = datetime.strptime(value, fmt)
                if 1000 <= dt.year <= 9999:
                    return dt.strftime("%Y-%m-%d %H:%M:%S")
                return mapping.get("default", None)
            except ValueError:
                continue
        
        # Try with dateutil parser as fallback
        try:
            from dateutil import parser
            dt = parser.parse(value)
            if 1000 <= dt.year <= 9999:
                return dt.strftime("%Y-%m-%d %H:%M:%S")
            return mapping.get("default", None)
        except Exception:  # noqa: BLE001, S110
            pass
        
        return mapping.get("default", None)
    
    # For numeric values (timestamps)
    if isinstance(value, (int, float)):
        try:
            dt = datetime.fromtimestamp(value)
            if 1000 <= dt.year <= 9999:
                return dt.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:  # noqa: BLE001, S110
            pass
    
    return mapping.get("default", None)

def to_timestamp_or_null(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """Convert value to timestamp string or return null for invalid values."""
    if value is None:
        return None
    
    from datetime import datetime
    
    if isinstance(value, datetime):
        if 1000 <= value.year <= 9999:
            return value.strftime("%Y-%m-%d %H:%M:%S")
        return None
    
    if isinstance(value, str):
        import re
        # Check for invalid years first
        year_match = re.search(r'(\d{4})', value)
        if year_match:
            year = int(year_match.group(1))
            if year < 1000 or year > 9999:
                logger.warning("Invalid year in date value - skipping")
                return None
        
        for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d", "%Y-%m-%d %H:%M"]:
            try:
                dt = datetime.strptime(value, fmt)
                if 1000 <= dt.year <= 9999:
                    return dt.strftime("%Y-%m-%d %H:%M:%S")
                return None
            except ValueError:
                continue
        
        try:
            from dateutil import parser
            dt = parser.parse(value)
            if 1000 <= dt.year <= 9999:
                return dt.strftime("%Y-%m-%d %H:%M:%S")
            return None
        except Exception:  # noqa: BLE001, S110
            pass
        
        return None
    
    if isinstance(value, (int, float)):
        try:
            dt = datetime.fromtimestamp(value)
            if 1000 <= dt.year <= 9999:
                return dt.strftime("%Y-%m-%d %H:%M:%S")
        except Exception:  # noqa: BLE001, S110
            pass
    
    return None

def to_boolean(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> bool:
    """Convert value to boolean."""
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.lower() in ["true", "1", "yes", "y", "t"]
    return False


def sanitize_date(value: Any, source_row: dict | None = None, mapping: dict | None = None, context: dict | None = None) -> str | None:
    """
    Sanitize date values, handling invalid years and formats.
    Returns None for invalid dates.
    """
    from datetime import datetime
    
    if value is None:
        return None
    
    # If it's already a datetime object
    if isinstance(value, datetime):
        # Check if year is valid (between 1000 and 9999)
        if 1000 <= value.year <= 9999:
            return value.strftime("%Y-%m-%d")
        return None
    
    # If it's a string
    if isinstance(value, str):
        # Try to parse various date formats
        for fmt in ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%d-%m-%Y", "%m/%d/%Y"]:
            try:
                dt = datetime.strptime(value, fmt)
                # Check year range
                if 1000 <= dt.year <= 9999:
                    return dt.strftime("%Y-%m-%d")
                else:
                    # Invalid year - log and return None
                    logger.warning("Invalid year in date value")
                    return None
            except ValueError:
                continue
        
        # Try to extract date from string with regex
        import re
        date_match = re.search(r'(\d{4})-(\d{2})-(\d{2})', value)
        if date_match:
            year = int(date_match.group(1))
            if 1000 <= year <= 9999:
                return f"{year}-{date_match.group(2)}-{date_match.group(3)}"
        
        # If all parsing fails, return None
        logger.warning("Could not parse date value")
        return None
    
    # For numeric values (timestamps)
    if isinstance(value, (int, float)):
        try:
            dt = datetime.fromtimestamp(value)
            if 1000 <= dt.year <= 9999:
                return dt.strftime("%Y-%m-%d")
        except Exception:  # noqa: BLE001, S110
            pass
    
    return None


