# ruff: noqa: TRY004
"""Row validation.

Privacy note: validation error messages quote the offending field value (for
example ``got <value>`` or ``invalid email format: <value>``). These messages
are logged by the validator and written to the validation error log by the
runner.
"""

import ipaddress
import json
import logging
import math
import re
import xml.etree.ElementTree as ET
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from typing import Any

TYPE_NAMES = (
    "string", "int", "float", "number", "bool", "boolean", "dict", "list", "array",
    "date", "datetime", "null", "any",
)
FORMAT_NAMES = (
    "email", "phone", "url", "date", "datetime", "time", "uuid", "ip", "ipv4", "ipv6",
    "alphanumeric", "numeric", "json", "xml",
)
CROSS_TYPES = ("one_of", "all_or_none", "dependency", "conditional", "custom")

_EMAIL = re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")
_PHONE = re.compile(r"\+?[0-9 \t\-()]{7,20}")
_URL = re.compile(r"https?://[^\s/$.?#].[^\s]*")
_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)
_NUMERIC = re.compile(r"-?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)")
_DATE = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})")
_TIME_BODY = r"([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\.[0-9]+)?(?:Z|([+-])([0-9]{2})(?::?([0-9]{2}))?)?"
_DATETIME = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})[ T]" + _TIME_BODY)
_TIME = re.compile(_TIME_BODY)
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _is_nan(value: Any) -> bool:
    if isinstance(value, float):
        return math.isnan(value)
    if isinstance(value, Decimal):
        return value.is_nan()
    return False


def _is_number(value: Any) -> bool:
    """int, float or Decimal, but never a bool."""
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def _canonical(value: Any) -> Any:
    """A hashable key that is equal for equal values and different for different ones.

    bool never equals a number, text never equals a number, and unhashable JSON values
    (lists, dicts) compare by content.
    """
    if value is None:
        return ("null",)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float, Decimal)):
        if _is_nan(value):
            return ("nan",)
        try:
            return ("num", Decimal(value))
        except (ValueError, ArithmeticError):
            return ("num", repr(value))
    if isinstance(value, str):
        return ("str", value)
    if isinstance(value, (bytes, bytearray)):
        return ("bytes", bytes(value))
    if isinstance(value, dict):
        return ("dict", frozenset((_canonical(k), _canonical(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return ("list", tuple(_canonical(v) for v in value))
    if isinstance(value, (set, frozenset)):
        return ("set", frozenset(_canonical(v) for v in value))
    try:
        hash(value)
    except TypeError:
        return ("repr", type(value).__name__, repr(value))
    return ("obj", type(value).__name__, value)


def _same_value(a: Any, b: Any) -> bool:
    """Equality for enum lists: a bool never equals a number."""
    if isinstance(a, bool) != isinstance(b, bool):
        return False
    try:
        return bool(a == b)
    except (TypeError, ValueError, ArithmeticError):
        return False


def _offset_ok(sign: str | None, hours: str | None, minutes: str | None) -> bool:
    if sign is None:
        return True
    return int(hours) <= 23 and (minutes is None or int(minutes) <= 59)


def _time_ok(hour: str, minute: str, second: str) -> bool:
    return int(hour) <= 23 and int(minute) <= 59 and int(second) <= 59


class Validator:
    """
    Validates transformed data before insertion.
    Supports: required fields, data types, format validation, length checks,
    range validation, uniqueness, custom validators, and cross-field validation.
    """

    def __init__(self, custom_validators: dict[str, Callable] | None = None):
        self.custom_validators = custom_validators if custom_validators is not None else {}
        self.logger = logging.getLogger(__name__)
        self._pending_unique: list[tuple[set, Any]] | None = None

        # Default validators registry
        self.validators = {
            "required": self._validate_required,
            "type": self._validate_type,
            "format": self._validate_format,
            "length": self._validate_length,
            "min": self._validate_min,
            "max": self._validate_max,
            "range": self._validate_range,
            "pattern": self._validate_pattern,
            "enum": self._validate_enum,
            "unique": self._validate_unique,
            "custom": self._validate_custom,
        }
        self._builtin_validators = dict(self.validators)

    def register_validator(self, name: str, func: Callable):
        """Register a custom validator function."""
        self.validators[name] = func

    # ------------------------------------------------------------------
    # Configuration check
    # ------------------------------------------------------------------

    def check_schema(self, schema: dict) -> None:
        """Reject validation mistakes before any data is read.

        Raises ValueError naming the table and the setting (never a row value):
        unknown rules, invalid regexes, bad type/format names, bad rule settings and
        malformed cross_validation entries. Validators registered later count, so call
        this just before the run.
        """
        table = schema.get("source_table") or schema.get("destination_table") or "?"
        rules = schema.get("validation")
        if rules is not None:
            if not isinstance(rules, dict):
                raise ValueError(
                    f"Schema '{table}': 'validation' must map each field to a mapping of rules, "
                    "for example email: {required: true, format: email}"
                )
            for field, field_rules in rules.items():
                where = f"Schema '{table}': validation for field '{field}'"
                if field_rules is None:
                    continue
                if not isinstance(field_rules, dict):
                    raise ValueError(
                        f"{where}: expected a mapping of rules, for example "
                        f"{field}: {{required: true}}. Write one entry per field; a list of "
                        "field names under a rule name (required: [a, b]) is not supported"
                    )
                self._check_rules(field_rules, where)
        cross = schema.get("cross_validation")
        if cross is None:
            return
        if not isinstance(cross, list):
            raise ValueError(f"Schema '{table}': 'cross_validation' must be a list")
        for position, rule in enumerate(cross, start=1):
            self._check_cross_rule(rule, f"Schema '{table}': cross_validation #{position}")

    def _check_rules(self, rules: dict, where: str) -> None:
        for name, config in rules.items():
            if name in self.validators:
                if self.validators[name] == self._builtin_validators.get(name):
                    self._check_rule_config(name, config, where)
            elif name not in self.custom_validators:
                raise ValueError(f"{where}: Unknown validation rule '{name}'")

    def _check_rule_config(self, name: str, config: Any, where: str) -> None:
        def bad(detail: str):
            return ValueError(f"{where}: rule '{name}' {detail}")

        if name in ("required", "unique"):
            if not isinstance(config, bool):
                raise bad("must be true or false")
        elif name == "type":
            names = config if isinstance(config, list) else [config]
            if not names:
                raise bad("needs at least one type name")
            for item in names:
                if not isinstance(item, str) or item not in TYPE_NAMES:
                    raise bad(f"has an unknown type (allowed: {', '.join(TYPE_NAMES)})")
        elif name == "format":
            if not isinstance(config, str) or not config:
                raise bad("must be a format name or a regular expression")
            if config not in FORMAT_NAMES:
                if _IDENTIFIER.fullmatch(config):
                    raise bad(
                        f"'{config}' is not a known format ({', '.join(FORMAT_NAMES)}); "
                        "use 'pattern' or a regular expression for anything else"
                    )
                self._check_regex(config, name, where)
        elif name == "pattern":
            if not isinstance(config, str):
                raise bad("must be a regular expression string")
            self._check_regex(config, name, where)
        elif name == "length":
            self._check_length_config(config, bad)
        elif name in ("min", "max"):
            if not _is_number(config) or _is_nan(config):
                raise bad("must be a number")
        elif name == "range":
            self._check_range_config(config, bad)
        elif name == "enum":
            if not isinstance(config, (list, tuple)):
                raise bad("must be a list of allowed values")
            if any(isinstance(v, bool) for v in config) and any(isinstance(v, str) for v in config):
                raise bad(
                    "mixes booleans and text. YAML reads unquoted yes, no, on, off, true and "
                    "false as booleans; quote the values"
                )
        elif name == "custom":
            if not isinstance(config, dict) or not isinstance(config.get("name"), str) or not config["name"]:
                raise bad("must be a mapping with a 'name'")
            extra = set(config) - {"name", "params"}
            if extra:
                raise bad(f"has unknown key(s) {sorted(map(str, extra))} (allowed: name, params)")
            if config["name"] not in self.custom_validators:
                raise bad(f"names a custom validator '{config['name']}' that is not registered")
            if config.get("params") is not None and not isinstance(config["params"], dict):
                raise bad("'params' must be a mapping")

    @staticmethod
    def _check_regex(pattern: str, name: str, where: str) -> None:
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ValueError(f"{where}: rule '{name}' is not a valid regular expression ({exc})") from exc

    @staticmethod
    def _check_length_config(config: Any, bad: Callable) -> None:
        def count(v: Any) -> bool:
            return isinstance(v, int) and not isinstance(v, bool) and v >= 0

        if isinstance(config, dict):
            extra = set(config) - {"min", "max"}
            if extra or not config:
                raise bad("as a mapping needs min and/or max")
            low, high = config.get("min"), config.get("max")
            if any(v is not None and not count(v) for v in (low, high)):
                raise bad("min and max must be non-negative integers")
            if low is not None and high is not None and low > high:
                raise bad("has min greater than max")
        elif isinstance(config, list):
            if len(config) != 2 or not all(count(v) for v in config) or config[0] > config[1]:
                raise bad("as a list must be [min, max] with min <= max")
        elif not count(config):
            raise bad("must be an integer, {min, max} or [min, max]")

    @staticmethod
    def _check_range_config(config: Any, bad: Callable) -> None:
        if isinstance(config, list):
            if len(config) != 2:
                raise bad("as a list must be [min, max]")
            bounds = config
        elif isinstance(config, dict):
            if set(config) - {"min", "max"} or not config:
                raise bad("as a mapping needs min and/or max")
            bounds = [config.get("min"), config.get("max")]
        else:
            raise bad("must be [min, max] or {min, max}")

        def kind(v: Any) -> str | None:
            if _is_number(v) and not _is_nan(v):
                return "number"
            if isinstance(v, str):
                return "text"
            if isinstance(v, datetime):
                return "datetime"
            if isinstance(v, date):
                return "date"
            return None

        given = [v for v in bounds if v is not None]
        if not given:
            raise bad("needs at least one bound")
        kinds = {kind(v) for v in given}
        if None in kinds or len(kinds) != 1:
            raise bad("bounds must all be numbers, all text, or all dates")
        if len(given) == 2 and given[0] > given[1]:
            raise bad("has min greater than max")

    def _check_cross_rule(self, rule: Any, where: str) -> None:
        if not isinstance(rule, dict):
            raise ValueError(f"{where}: must be a mapping")
        rule_type = rule.get("type")
        if rule_type not in CROSS_TYPES:
            raise ValueError(f"{where}: 'type' must be one of {', '.join(CROSS_TYPES)}")
        required_keys = {
            "one_of": ["fields"],
            "all_or_none": ["fields"],
            "dependency": ["dependent", "dependency"],
            "conditional": ["condition_field", "condition_value", "field", "validation"],
            "custom": ["validator"],
        }[rule_type]
        allowed = {"type", *required_keys, *(["params"] if rule_type == "custom" else [])}
        extra = set(rule) - allowed
        if extra:
            raise ValueError(f"{where} ({rule_type}): unknown key(s) {sorted(map(str, extra))}")
        for key in required_keys:
            if key not in rule:
                raise ValueError(f"{where} ({rule_type}): missing '{key}'")

        def name_ok(v: Any) -> bool:
            return isinstance(v, str) and bool(v)

        if rule_type in ("one_of", "all_or_none"):
            fields = rule["fields"]
            if not isinstance(fields, list) or not fields or not all(name_ok(f) for f in fields):
                raise ValueError(f"{where} ({rule_type}): 'fields' must be a non-empty list of field names")
        elif rule_type == "dependency":
            for key in ("dependent", "dependency"):
                if not name_ok(rule[key]):
                    raise ValueError(f"{where} (dependency): '{key}' must be a field name")
        elif rule_type == "conditional":
            for key in ("condition_field", "field"):
                if not name_ok(rule[key]):
                    raise ValueError(f"{where} (conditional): '{key}' must be a field name")
            if not isinstance(rule["validation"], dict) or not rule["validation"]:
                raise ValueError(f"{where} (conditional): 'validation' must be a mapping of rules")
            self._check_rules(rule["validation"], f"{where} (conditional) validation")
        else:
            validator = rule["validator"]
            if not name_ok(validator) or validator not in self.custom_validators:
                raise ValueError(f"{where} (custom): validator is not registered")
            if rule.get("params") is not None and not isinstance(rule["params"], dict):
                raise ValueError(f"{where} (custom): 'params' must be a mapping")

    # ------------------------------------------------------------------
    # Row validation
    # ------------------------------------------------------------------

    def validate_row(
        self,
        row: dict[str, Any],
        schema: dict,
        context: dict | None = None,
        strict_mode: bool = False
    ) -> dict[str, Any]:
        """
        Validate a single row against schema validation rules.
        Returns: {
            "valid": bool,
            "errors": List[str],
            "warnings": List[str],
            "row": Dict (original row)
        }

        Unique values are recorded only when the whole row passes every rule.
        """
        if not row:
            return {"valid": False, "errors": ["Empty row"], "warnings": [], "row": row}

        context = {} if context is None else context
        validation_rules = schema.get("validation") or {}

        if not validation_rules:
            # No validation rules - pass through
            return {"valid": True, "errors": [], "warnings": [], "row": row}
        if not isinstance(validation_rules, dict):
            raise ValueError("'validation' must map each field to a mapping of rules")

        errors = []
        warnings = []
        pending: list[tuple[set, Any]] = []
        previous_pending, self._pending_unique = self._pending_unique, pending
        try:
            # Validate each field based on rules
            for field, rules in validation_rules.items():
                if rules is None:
                    continue
                if not isinstance(rules, dict):
                    raise ValueError(
                        f"validation for field '{field}' must be a mapping of rules"
                    )
                errors.extend(self._validate_field(
                    field, row.get(field), rules, row, context, strict_mode
                ))

            # Cross-field validations
            for cross_rule in schema.get("cross_validation") or []:
                errors.extend(self._validate_cross_field(row, cross_rule, context))
        finally:
            self._pending_unique = previous_pending

        # Deduplicate errors
        errors = list(dict.fromkeys(errors))

        if not errors:
            for seen, key in pending:
                seen.add(key)

        return {
            "valid": len(errors) == 0,
            "errors": errors,
            "warnings": warnings,
            "row": row
        }

    def _validate_field(
        self,
        field: str,
        value: Any,
        rules: dict,
        row: dict[str, Any],
        context: dict,
        strict_mode: bool = False
    ) -> list[str]:
        """Validate a single field against its rules."""
        errors = []

        for rule_name, rule_config in rules.items():
            if rule_name in self.validators:
                validator_func = self.validators[rule_name]
                result = validator_func(field, value, rule_config, row, context)

                if isinstance(result, str):
                    errors.append(result)
                elif isinstance(result, list):
                    errors.extend(result)
                elif result is False:
                    errors.append(f"Field '{field}' failed validation: {rule_name}")
            elif rule_name in self.custom_validators:
                # Custom validator
                custom_func = self.custom_validators[rule_name]
                result = custom_func(field, value, rule_config, row, context)
                if result:
                    errors.append(result if isinstance(result, str) else str(result))
            else:
                raise ValueError(f"Unknown validation rule '{rule_name}' for field '{field}'")

        return errors

    def _validate_required(
        self,
        field: str,
        value: Any,
        config: Any,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate that field is present and not None/empty."""
        if config is False:
            return None

        if value is None or value == "" or value == [] or value == {}:
            return f"Field '{field}' is required but missing or empty"
        return None

    def _validate_type(
        self,
        field: str,
        value: Any,
        expected_type: str | list[str],
        row: dict,
        context: dict
    ) -> str | None:
        """Validate field data type."""
        if value is None:
            return None  # Allow None unless required

        # Handle list of allowed types
        if isinstance(expected_type, list):
            for t in expected_type:
                if self._check_type(value, t, field):
                    return None
            return f"Field '{field}' must be one of {expected_type}, got {type(value).__name__}"

        if not self._check_type(value, expected_type, field):
            return f"Field '{field}' must be of type {expected_type}, got {type(value).__name__}"
        return None

    def _check_type(self, value: Any, expected_type: str, field: str = "?") -> bool:
        """Check if value matches expected type.

        ``number`` and ``float`` accept int, float and Decimal (PostgreSQL numeric); NaN is
        rejected. ``int`` accepts int only. A bool is never an int or a number.
        """
        if expected_type in ("number", "float"):
            return _is_number(value) and not _is_nan(value)
        if expected_type == "int":
            return isinstance(value, int) and not isinstance(value, bool)
        if expected_type in ("bool", "boolean"):
            return isinstance(value, bool)
        simple = {
            "string": str,
            "dict": dict,
            "list": list,
            "array": list,
            "date": date,
            "datetime": datetime,
            "null": type(None),
            "any": object,
        }
        if expected_type not in simple:
            raise ValueError(f"Unknown type '{expected_type}' in validation for field '{field}'")
        return isinstance(value, simple[expected_type])

    def _validate_format(
        self,
        field: str,
        value: Any,
        format_type: str,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate field format (email, phone, date, etc.).

        Built-in formats must match the whole value. Any other string is a regular
        expression applied with ``re.match`` (prefix match), as before.
        """
        if value is None:
            return None

        if not isinstance(format_type, str):
            raise ValueError(f"Invalid 'format' for field '{field}': must be a string")
        if format_type == "json" and isinstance(value, (dict, list)):
            value_str = json.dumps(value, default=str)
        else:
            value_str = value if isinstance(value, str) else str(value)

        format_validators = {
            "email": self._validate_email,
            "phone": self._validate_phone,
            "url": self._validate_url,
            "date": self._validate_date_format,
            "datetime": self._validate_datetime_format,
            "time": self._validate_time_format,
            "uuid": self._validate_uuid,
            "ip": self._validate_ip,
            "ipv4": self._validate_ipv4,
            "ipv6": self._validate_ipv6,
            "alphanumeric": self._validate_alphanumeric,
            "numeric": self._validate_numeric_string,
            "json": self._validate_json,
            "xml": self._validate_xml,
        }

        if format_type in format_validators:
            validator = format_validators[format_type]
            if not validator(value_str):
                return f"Field '{field}' has invalid {format_type} format: {value}"
        else:
            # Custom format using regex
            try:
                if not re.match(format_type, value_str):
                    return f"Field '{field}' does not match pattern: {format_type}"
            except re.error as exc:
                raise ValueError(f"Invalid regex in 'format' for field '{field}'") from exc

        return None

    def _validate_email(self, value: str) -> bool:
        """Validate email format."""
        return bool(_EMAIL.fullmatch(value))

    def _validate_phone(self, value: str) -> bool:
        """Validate phone number format."""
        # Simple phone validation - can be customized
        return bool(_PHONE.fullmatch(value))

    def _validate_url(self, value: str) -> bool:
        """Validate URL format."""
        return bool(_URL.fullmatch(value))

    def _validate_date_format(self, value: str) -> bool:
        """Validate date format (YYYY-MM-DD, ASCII digits, a real date)."""
        match = _DATE.fullmatch(value)
        if match is None:
            return False
        try:
            date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        except ValueError:
            return False
        return True

    def _validate_datetime_format(self, value: str) -> bool:
        """Validate datetime format (YYYY-MM-DD HH:MM:SS, optional fraction and UTC offset)."""
        match = _DATETIME.fullmatch(value)
        if match is None:
            return False
        year, month, day, hour, minute, second, sign, off_h, off_m = match.groups()
        try:
            date(int(year), int(month), int(day))
        except ValueError:
            return False
        return _time_ok(hour, minute, second) and _offset_ok(sign, off_h, off_m)

    def _validate_time_format(self, value: str) -> bool:
        """Validate time format (HH:MM:SS, optional fraction and UTC offset)."""
        match = _TIME.fullmatch(value)
        if match is None:
            return False
        hour, minute, second, sign, off_h, off_m = match.groups()
        return _time_ok(hour, minute, second) and _offset_ok(sign, off_h, off_m)

    def _validate_uuid(self, value: str) -> bool:
        """Validate UUID format."""
        return bool(_UUID.fullmatch(value))

    def _validate_ip(self, value: str) -> bool:
        """Validate IP address (IPv4 or IPv6)."""
        return self._validate_ipv4(value) or self._validate_ipv6(value)

    def _validate_ipv4(self, value: str) -> bool:
        """Validate IPv4 address."""
        try:
            ipaddress.IPv4Address(value)
        except ValueError:
            return False
        return True

    def _validate_ipv6(self, value: str) -> bool:
        """Validate IPv6 address (no scope id such as %eth0)."""
        if "%" in value:
            return False
        try:
            ipaddress.IPv6Address(value)
        except ValueError:
            return False
        return True

    def _validate_alphanumeric(self, value: str) -> bool:
        """Validate alphanumeric string (letters and ASCII digits)."""
        return value.isalnum() and not any(c.isnumeric() and not ("0" <= c <= "9") for c in value)

    def _validate_numeric_string(self, value: str) -> bool:
        """Validate numeric string (optional minus, ASCII digits, one optional dot)."""
        return bool(_NUMERIC.fullmatch(value))

    def _validate_json(self, value: str) -> bool:
        """Validate JSON string."""
        try:
            json.loads(value)
            return True
        except (json.JSONDecodeError, TypeError, ValueError):
            return False

    def _validate_xml(self, value: str) -> bool:
        """Validate XML string."""
        try:
            ET.fromstring(value)
            return True
        except (ET.ParseError, ValueError):
            return False

    def _validate_length(
        self,
        field: str,
        value: Any,
        config: int | dict,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate string/list length."""
        if value is None:
            return None

        # Convert to string for length check
        value_str = str(value)
        length = len(value_str)

        if isinstance(config, int):
            # Exact length
            if length != config:
                return f"Field '{field}' must be exactly {config} characters, got {length}"
        elif isinstance(config, dict):
            min_len = config.get("min")
            max_len = config.get("max")

            if min_len is not None and length < min_len:
                return f"Field '{field}' must be at least {min_len} characters, got {length}"
            if max_len is not None and length > max_len:
                return f"Field '{field}' must be at most {max_len} characters, got {length}"
        elif isinstance(config, list) and len(config) == 2:
            # [min, max]
            min_len, max_len = config
            if length < min_len:
                return f"Field '{field}' must be at least {min_len} characters, got {length}"
            if length > max_len:
                return f"Field '{field}' must be at most {max_len} characters, got {length}"

        return None

    def _validate_min(
        self,
        field: str,
        value: Any,
        min_value: float,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate minimum value (numbers by value; text, lists and dicts by length)."""
        if value is None:
            return None

        if isinstance(value, bool):
            return f"Field '{field}' must be a number to check its minimum, got bool"
        try:
            if _is_number(value):
                if _is_nan(value) or value < min_value:
                    return f"Field '{field}' must be at least {min_value}, got {value}"
            elif isinstance(value, (str, list, dict)) and len(value) < min_value:
                return f"Field '{field}' length must be at least {min_value}, got {len(value)}"
        except (TypeError, ArithmeticError) as exc:
            raise ValueError(f"Invalid 'min' setting for field '{field}'") from exc

        return None

    def _validate_max(
        self,
        field: str,
        value: Any,
        max_value: float,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate maximum value (numbers by value; text, lists and dicts by length)."""
        if value is None:
            return None

        if isinstance(value, bool):
            return f"Field '{field}' must be a number to check its maximum, got bool"
        try:
            if _is_number(value):
                if _is_nan(value) or value > max_value:
                    return f"Field '{field}' must be at most {max_value}, got {value}"
            elif isinstance(value, (str, list, dict)) and len(value) > max_value:
                return f"Field '{field}' length must be at most {max_value}, got {len(value)}"
        except (TypeError, ArithmeticError) as exc:
            raise ValueError(f"Invalid 'max' setting for field '{field}'") from exc

        return None

    def _validate_range(
        self,
        field: str,
        value: Any,
        range_config: list | dict,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate value is within range.

        A value that cannot be compared with the bounds (text against numbers, a bool, NaN)
        rejects the row.
        """
        if value is None:
            return None

        if isinstance(range_config, list) and len(range_config) == 2:
            min_val, max_val = range_config
            listed = True
        elif isinstance(range_config, dict):
            min_val = range_config.get("min")
            max_val = range_config.get("max")
            listed = False
        else:
            raise ValueError(f"Invalid 'range' setting for field '{field}'")

        if isinstance(value, bool) or _is_nan(value):
            return f"Field '{field}' must be a number within the range, got {value}"
        try:
            below = min_val is not None and value < min_val
            above = max_val is not None and value > max_val
        except (TypeError, ArithmeticError):
            return f"Field '{field}' cannot be compared with the range, got {type(value).__name__}"
        if listed:
            if below or above:
                return f"Field '{field}' must be between {min_val} and {max_val}, got {value}"
        else:
            if below:
                return f"Field '{field}' must be at least {min_val}, got {value}"
            if above:
                return f"Field '{field}' must be at most {max_val}, got {value}"

        return None

    def _validate_pattern(
        self,
        field: str,
        value: Any,
        pattern: str,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate value against regex pattern (``re.match``, a prefix match)."""
        if value is None:
            return None

        value_str = str(value)
        try:
            if not re.match(pattern, value_str):
                return f"Field '{field}' does not match pattern: {pattern}"
        except (re.error, TypeError) as exc:
            raise ValueError(f"Invalid regex in 'pattern' for field '{field}'") from exc

        return None

    def _validate_enum(
        self,
        field: str,
        value: Any,
        enum_values: list[Any],
        row: dict,
        context: dict
    ) -> str | None:
        """Validate value is in enum list (a bool never equals a number)."""
        if value is None:
            return None

        if not isinstance(enum_values, (list, tuple)):
            raise ValueError(f"Invalid 'enum' setting for field '{field}': must be a list")
        if not any(_same_value(value, allowed) for allowed in enum_values):
            return f"Field '{field}' must be one of {enum_values}, got {value}"
        return None

    def _validate_unique(
        self,
        field: str,
        value: Any,
        config: bool,
        row: dict,
        context: dict
    ) -> str | None:
        """
        Validate uniqueness.
        Note: This only checks against previously seen values in the batch.
        For database uniqueness, use the destination database constraints.
        The value is recorded only after the whole row has passed every rule.
        """
        if not config or value is None:
            return None

        # Get unique tracker from context
        unique_tracker = context.setdefault("unique_tracker", {})
        seen = unique_tracker.setdefault(field, set())
        key = _canonical(value)

        if key in seen:
            return f"Field '{field}' has duplicate value: {value}"

        if self._pending_unique is None:
            seen.add(key)
        else:
            self._pending_unique.append((seen, key))
        return None

    def _validate_custom(
        self,
        field: str,
        value: Any,
        config: dict,
        row: dict,
        context: dict
    ) -> str | None:
        """Execute custom validation function."""
        validator_name = config.get("name")
        if not validator_name:
            return None

        if validator_name not in self.custom_validators:
            return f"Custom validator '{validator_name}' not found"

        validator_func = self.custom_validators[validator_name]
        result = validator_func(field, value, config.get("params", {}), row, context)

        if isinstance(result, str):
            return result
        elif result is False:
            return f"Field '{field}' failed custom validation: {validator_name}"
        elif result is True:
            return None
        else:
            return str(result) if result else None

    def _validate_cross_field(
        self,
        row: dict[str, Any],
        rule: dict,
        context: dict
    ) -> list[str]:
        """Validate relationships between multiple fields."""
        errors = []
        rule_type = rule.get("type")
        fields = rule.get("fields", [])

        if rule_type == "one_of":
            # At least one field must have a value
            if not any(row.get(f) for f in fields):
                errors.append(f"At least one of {fields} must be provided")

        elif rule_type == "all_or_none":
            # Either all fields have values or all are None
            values = [row.get(f) for f in fields]
            has_value = [v is not None for v in values]
            if any(has_value) and not all(has_value):
                errors.append(f"All of {fields} must be provided or all must be None")

        elif rule_type == "dependency":
            # Field depends on another field
            dependent = rule.get("dependent")
            dependency = rule.get("dependency")
            if row.get(dependent) and not row.get(dependency):
                errors.append(f"Field '{dependent}' requires field '{dependency}'")

        elif rule_type == "conditional":
            # Conditional validation based on another field
            condition_field = rule.get("condition_field")
            condition_value = rule.get("condition_value")
            validation_rule = rule.get("validation")

            if row.get(condition_field) == condition_value:
                # Apply validation rule
                field = rule.get("field")
                value = row.get(field)
                field_errors = self._validate_field(
                    field, value, validation_rule, row, context, False
                )
                errors.extend(field_errors)

        elif rule_type == "custom":
            # Custom cross-field validation
            validator_name = rule.get("validator")
            if validator_name in self.custom_validators:
                result = self.custom_validators[validator_name](row, rule.get("params", {}), context)
                if isinstance(result, str):
                    errors.append(result)
                elif result is False:
                    errors.append(f"Cross-field validation failed: {validator_name}")
        else:
            raise ValueError(f"Unknown cross_validation type '{rule_type}'")

        return errors

    def validate_batch(
        self,
        rows: list[dict[str, Any]],
        schema: dict,
        context: dict | None = None,
        strict_mode: bool = False,
        stop_on_first_error: bool = False
    ) -> dict[str, Any]:
        """
        Validate a batch of rows.
        Returns: {
            "valid_rows": List[Dict],
            "invalid_rows": List[Dict],
            "errors": List[str],
            "valid_count": int,
            "invalid_count": int
        }
        """
        if not rows:
            return {"valid_rows": [], "invalid_rows": [], "errors": [], "valid_count": 0, "invalid_count": 0}
        
        context = {} if context is None else context
        
        # Initialize unique tracker in context
        if "unique_tracker" not in context:
            context["unique_tracker"] = {}
        
        valid_rows = []
        invalid_rows = []
        all_errors = []
        
        for i, row in enumerate(rows):
            result = self.validate_row(row, schema, context, strict_mode)
            
            if result["valid"]:
                valid_rows.append(row)
            else:
                invalid_rows.append({
                    "row": row,
                    "index": i,
                    "errors": result["errors"]
                })
                all_errors.extend(result["errors"])
                
                # Log first few validation errors for debugging
                if len(invalid_rows) <= 5:
                    self.logger.warning(
                        f"Validation failed for row {i}: {result['errors']}"
                    )
                
                if stop_on_first_error:
                    break
        
        # Log summary
        if invalid_rows:
            self.logger.warning(
                f"Validation complete: {len(valid_rows)} valid, {len(invalid_rows)} invalid rows"
            )
        else:
            self.logger.info(f"Validation complete: {len(valid_rows)} valid rows")
        
        return {
            "valid_rows": valid_rows,
            "invalid_rows": invalid_rows,
            "errors": all_errors,
            "valid_count": len(valid_rows),
            "invalid_count": len(invalid_rows)
        }