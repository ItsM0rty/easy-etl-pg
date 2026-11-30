# ruff: noqa: TRY004
import importlib
import importlib.util
import inspect
import logging
import math
import re
import sys
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

from ..database.jsonvalues import JsonString

logger = logging.getLogger(__name__)

DEFAULT_TRANSFORMER_MODULES = ["easy_etl_pg.transformers.common"]

# Legacy module names are accepted and redirected to the packaged modules.
# ``None`` means the legacy module no longer exists and is skipped silently.
MODULE_ALIASES: dict[str, str | None] = {
    "transformers.common": "easy_etl_pg.transformers.common",
    "transformers.validators": "easy_etl_pg.transformers.validators",
    "transformers.dates": None,
    "transformers.enums": None,
}


def _import_module(name: str):
    """Import a module by dotted name, or load a ``.py`` file by path."""
    if name.endswith(".py") or "/" in name or "\\" in name:
        path = Path(name)
        if not path.is_file():
            raise ModuleNotFoundError(f"Transformer file not found: {name}", name=name)
        mod_name = f"_easy_etl_user_{path.stem}"
        spec = importlib.util.spec_from_file_location(mod_name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load transformer file: {name}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[mod_name] = module
        spec.loader.exec_module(module)
        return module
    return importlib.import_module(name)


KNOWN_FORMATTERS = ("currency", "percent", "decimal_2", "decimal_4")

_MISSING = object()

OPERATORS: dict[str, Callable[[Any, Any], Any]] = {
    "eq": lambda v, c: v == c,
    "ne": lambda v, c: v != c,
    "gt": lambda v, c: v > c,
    "gte": lambda v, c: v >= c,
    "lt": lambda v, c: v < c,
    "lte": lambda v, c: v <= c,
    "in": lambda v, c: v in c,
    "not_in": lambda v, c: v not in c,
    "contains": lambda v, c: c in v if v else False,
    "startswith": lambda v, c: v.startswith(c) if v else False,
    "endswith": lambda v, c: v.endswith(c) if v else False,
}

_INT_TEXT = re.compile(r"-?[0-9]+", re.ASCII)


def check_enum_keys(enum_map: Any, where: str) -> None:
    """Reject enum maps whose keys YAML probably misread.

    Unquoted yes/no/on/off/true/false become booleans and an empty key or ``null``
    becomes None. Boolean keys mixed with other keys, or a None key, are an error
    (quote the key). A map whose keys are ALL booleans is accepted: it cannot be told
    apart from yes/no, so the mapper refuses text source values against it at run time.
    """
    if not isinstance(enum_map, dict):
        raise ValueError(f"{where}: 'enum' must be a mapping of source value to destination value")
    if any(key is None for key in enum_map):
        raise ValueError(
            f"{where}: enum has a null key (YAML reads an empty key, ~ and null as null); "
            "quote the key, for example 'null': value"
        )
    booleans = sum(1 for key in enum_map if isinstance(key, bool))
    if booleans and booleans != len(enum_map):
        raise ValueError(
            f"{where}: enum mixes boolean keys with other keys. YAML reads unquoted "
            "yes, no, on, off, true and false as booleans; quote the key, for example 'yes': value"
        )


def _condition_error(where: str, detail: str) -> ValueError:
    return ValueError(f"{where}: invalid condition: {detail}")


def _check_test(node: Any, where: str) -> None:
    """Validate one condition test: a field test, or and/or/not of tests."""
    if not isinstance(node, dict):
        raise _condition_error(where, "a test must be a mapping")
    kinds = [k for k in ("field", "and", "or", "not") if k in node]
    if len(kinds) != 1:
        raise _condition_error(where, "a test needs exactly one of field, and, or, not")
    kind = kinds[0]
    if kind == "field":
        extra = set(node) - {"field", "op", "value"}
        if extra:
            raise _condition_error(where, f"unknown key(s) {sorted(map(str, extra))} (allowed: field, op, value)")
        _check_leaf(node, where)
    elif kind in ("and", "or"):
        if set(node) != {kind}:
            raise _condition_error(where, f"'{kind}' cannot be combined with other keys")
        items = node[kind]
        if not isinstance(items, list) or not items:
            raise _condition_error(where, f"'{kind}' must be a non-empty list of tests")
        for item in items:
            _check_test(item, where)
    else:
        if set(node) != {"not"}:
            raise _condition_error(where, "'not' cannot be combined with other keys")
        _check_test(node["not"], where)


def _check_leaf(node: dict, where: str) -> None:
    field = node.get("field")
    if not isinstance(field, str) or not field:
        raise _condition_error(where, "'field' must be a non-empty string")
    op = node.get("op", "eq")
    if not isinstance(op, str) or op not in OPERATORS:
        raise ValueError(f"{where}: Unknown operator: {op}")
    if "value" not in node:
        raise _condition_error(where, f"a test on '{field}' needs a 'value'")
    value = node["value"]
    if op in ("in", "not_in") and not isinstance(value, (list, tuple, set)):
        raise _condition_error(where, f"'{op}' needs a list as its value")
    if op in ("startswith", "endswith") and not isinstance(value, str):
        raise _condition_error(where, f"'{op}' needs a string as its value")


def check_condition(condition: Any, where: str) -> None:
    """Validate the structure of a mapping ``condition`` (simple or branch form)."""
    if not isinstance(condition, dict) or not condition:
        raise _condition_error(where, "must be a non-empty mapping")
    if "if" in condition:
        extra = set(condition) - {"if", "branches", "else"}
        if extra:
            raise _condition_error(where, f"unknown key(s) {sorted(map(str, extra))} (allowed: if, branches, else)")
        branches = condition.get("branches")
        if not isinstance(branches, list) or not branches:
            raise _condition_error(where, "'branches' must be a non-empty list")
        for branch in branches:
            if not isinstance(branch, dict) or "when" not in branch:
                raise _condition_error(where, "each branch needs a 'when' test")
            extra = set(branch) - {"when", "then"}
            if extra:
                raise _condition_error(where, f"unknown branch key(s) {sorted(map(str, extra))} (allowed: when, then)")
            _check_test(branch["when"], where)
        return
    extra = set(condition) - {"field", "op", "value", "then", "else"}
    if extra:
        raise _condition_error(
            where, f"unknown key(s) {sorted(map(str, extra))} (allowed: field, op, value, then, else)"
        )
    if "field" not in condition:
        raise _condition_error(where, "'field' is required")
    _check_leaf(condition, where)
    if "then" not in condition and "else" not in condition:
        raise _condition_error(where, "needs 'then' or 'else'")


def _lookup(source_row: dict, field: Any) -> Any:
    """Value of a source field. An exact (flat) key wins; otherwise a dotted name walks nested dicts."""
    if field in source_row:
        return source_row[field]
    if isinstance(field, str) and "." in field:
        value: Any = source_row
        for part in field.split("."):
            if isinstance(value, dict) and part in value:
                value = value[part]
            else:
                return _MISSING
        return value
    return _MISSING


class Mapper:
    """
    Maps source fields into destination fields based on schema configuration.
    Supports: field renaming, multiple sources to one dest, constants,
    defaults, enums, conditionals, and custom transformers.
    """
    
    def __init__(self, transformer_modules: list[str] | None = None):
        self.transformer_registry = {}
        self._checked: dict[int, dict] = {}
        self._enum_bool_keys: dict[int, tuple[dict, bool]] = {}
        self._load_transformers(transformer_modules or DEFAULT_TRANSFORMER_MODULES)
    
    def _load_transformers(self, modules: list[str]):
        """Load transformer functions from specified modules."""
        for module_name in modules:
            if module_name in MODULE_ALIASES:
                target = MODULE_ALIASES[module_name]
                if target is None:
                    logger.debug("Transformer module %s no longer exists; skipped", module_name)
                    continue
                module_name = target
            try:
                module = _import_module(module_name)
            except ModuleNotFoundError as exc:
                # Only a missing transformer module is tolerated; a missing
                # dependency inside an existing module is a real error.
                if exc.name and (module_name == exc.name or module_name.startswith(exc.name + ".")):
                    raise ValueError(
                        f"Transformer module '{module_name}' could not be loaded: not found"
                    ) from exc
                raise
            for name, func in inspect.getmembers(module, inspect.isfunction):
                if not name.startswith("_"):
                    self.transformer_registry[name] = func
    
    def register_transformer(self, name: str, func: Callable):
        """Register a custom transformer function at runtime."""
        self.transformer_registry[name] = func
    
    def map_row(
        self, 
        source_row: dict[str, Any], 
        schema: dict,
        context: dict | None = None
    ) -> dict[str, Any]:
        """
        Transform a single source row into a destination row based on schema mappings.
        """
        if not source_row:
            return {}
        
        context = context or {}
        dest_row = {}
        mappings = schema.get("mappings", [])
        
        for mapping in mappings:
            dest_field = mapping["destination_field"]
            self._check_mapping(mapping)
            value = self._apply_mapping(source_row, mapping, context)
            
            # Apply validation/transformation if needed
            if value is not None or mapping.get("include_null", True):
                dest_row[dest_field] = value
        
        return dest_row
    
    def check_schema(self, schema: dict) -> None:
        """Reject mapping mistakes before any data is read.

        Raises ValueError naming the table and the destination field (never a row
        value): unknown transform or number format, bad enum keys, unknown condition
        operator, misspelled or incomplete condition structure, bad option types.
        Transformers registered later count, so call this just before the run.
        """
        table = schema.get("source_table") or schema.get("destination_table") or "?"
        mappings = schema.get("mappings", [])
        if mappings is None:
            mappings = []
        if not isinstance(mappings, list):
            raise ValueError(f"Schema '{table}': 'mappings' must be a list")
        for position, mapping in enumerate(mappings, start=1):
            if not isinstance(mapping, dict):
                raise ValueError(f"Schema '{table}': 'mappings' entry #{position} must be a mapping")
            self._check_mapping(mapping, table, use_cache=False)

    def _check_mapping(self, mapping: dict, table: str | None = None, use_cache: bool = True) -> None:
        """Validate one mapping definition (cached per mapping object for map_row).

        The message names the setting and the destination field, never a value.
        """
        if use_cache and self._checked.get(id(mapping)) is mapping:
            return
        dest_field = mapping.get("destination_field")
        where = f"Schema '{table}': " if table else ""
        where += f"mapping for destination field '{dest_field}'"
        if not isinstance(dest_field, str) or not dest_field:
            raise ValueError(f"{where}: 'destination_field' must be a non-empty string")
        if "constant" not in mapping:
            source = mapping.get("source_field")
            if not isinstance(source, str) or not source:
                raise ValueError(f"{where}: 'source_field' must be a non-empty string (or use 'constant')")
        transform_name = mapping.get("transform")
        if transform_name is not None and (
            not isinstance(transform_name, str) or transform_name not in self.transformer_registry
        ):
            shown = transform_name if isinstance(transform_name, str) else type(transform_name).__name__
            raise ValueError(f"{where}: Unknown transform '{shown}' for destination field '{dest_field}'")
        formatter = mapping.get("format")
        if formatter is not None and (not isinstance(formatter, str) or formatter not in KNOWN_FORMATTERS):
            shown = formatter if isinstance(formatter, str) else type(formatter).__name__
            raise ValueError(
                f"{where}: Unknown formatter '{shown}' for destination field '{dest_field}' "
                f"(known: {', '.join(KNOWN_FORMATTERS)})"
            )
        if mapping.get("enum") is not None:
            check_enum_keys(mapping["enum"], where)
        if "include_null" in mapping and not isinstance(mapping["include_null"], bool):
            raise ValueError(f"{where}: 'include_null' must be true or false")
        if mapping.get("condition") is not None:
            check_condition(mapping["condition"], where)
        fields = mapping.get("concat_fields")
        if fields is not None and (not isinstance(fields, list) or not all(isinstance(f, str) for f in fields)):
            raise ValueError(f"{where}: 'concat_fields' must be a list of field names")
        separator = mapping.get("separator")
        if separator is not None and not isinstance(separator, str):
            raise ValueError(f"{where}: 'separator' must be a string")
        max_length = mapping.get("max_length")
        if max_length is not None and (
            isinstance(max_length, bool) or not isinstance(max_length, int) or max_length < 0
        ):
            raise ValueError(f"{where}: 'max_length' must be a non-negative integer")
        if use_cache:
            self._checked[id(mapping)] = mapping

    def _apply_mapping(
        self, 
        source_row: dict[str, Any], 
        mapping: dict,
        context: dict
    ) -> Any:
        """Apply a single mapping definition to extract and transform a value."""
        
        # 1. Handle constant values
        if "constant" in mapping:
            return mapping["constant"]
        
        # 2. Handle default values when source is None
        source_field = mapping.get("source_field")
        value = _lookup(source_row, source_field)
        if value is _MISSING or value is None:
            return mapping.get("default")

        # 4. Apply transformations
        result = self._apply_transformations(value, mapping, source_row, context)

        # A JSON string stays a JSON string through transforms, enums, conditions
        # and formats while the result is text; any other result loses the marker.
        if isinstance(value, JsonString) and type(result) is str:
            return JsonString(result)
        return result
    
    def _extract_value(self, source_row: dict[str, Any], mapping: dict) -> Any:
        """Extract value from source row (supports nested fields); None when missing."""
        source_field = mapping.get("source_field")
        if not source_field:
            return None
        value = _lookup(source_row, source_field)
        return None if value is _MISSING else value

    def _apply_transformations(
        self, 
        value: Any, 
        mapping: dict,
        source_row: dict[str, Any],
        context: dict
    ) -> Any:
        """Apply all transformations in sequence."""
        if value is None:
            return value
        
        # 1. Apply transform function
        transform_name = mapping.get("transform")
        if transform_name:
            value = self._apply_transform(value, transform_name, source_row, mapping, context)
        
        # 2. Apply enum conversion
        enum_map = mapping.get("enum")
        if enum_map:
            value = self._apply_enum(
                value, enum_map, mapping.get("enum_default"), mapping.get("destination_field")
            )
        
        # 3. Apply conditional logic
        condition = mapping.get("condition")
        if condition:
            value = self._apply_condition(value, condition, source_row, context)
        
        # 4. Apply formatter
        formatter = mapping.get("format")
        if formatter:
            value = self._apply_formatter(value, formatter)
        
        return value
    
    def _apply_transform(
        self, 
        value: Any, 
        transform_name: str,
        source_row: dict[str, Any],
        mapping: dict,
        context: dict
    ) -> Any:
        """Apply a named transformer function."""
        if transform_name not in self.transformer_registry:
            raise ValueError(f"Transformer '{transform_name}' not found in registry")
        
        transformer_func = self.transformer_registry[transform_name]
        
        # Check if transformer expects additional args
        sig = inspect.signature(transformer_func)
        params = list(sig.parameters.keys())
        
        if len(params) == 1:
            return transformer_func(value)
        elif len(params) >= 2:
            return transformer_func(value, source_row, mapping, context)
        else:
            return transformer_func(value)
    
    def _apply_enum(
        self, value: Any, enum_map: dict, default: Any = None, dest_field: str | None = None
    ) -> Any:
        """Map value through enum dictionary.

        A boolean only matches boolean keys and a boolean key only matches a boolean
        (True never matches 1). An int key also matches the same number written as
        text ('1'). A map whose keys are booleans (YAML turns unquoted yes/no into
        booleans) refuses a text value rather than silently mismatching it.
        """
        found = self._enum_lookup(value, enum_map, dest_field)
        if found is _MISSING:
            return default if default is not None else value
        return found

    def _enum_lookup(self, value: Any, enum_map: dict, dest_field: str | None) -> Any:
        if isinstance(value, bool):
            for key, mapped in enum_map.items():
                if isinstance(key, bool) and key == value:
                    return mapped
            return _MISSING
        cached = self._enum_bool_keys.get(id(enum_map))
        if cached is None or cached[0] is not enum_map:
            cached = (enum_map, any(isinstance(key, bool) for key in enum_map))
            self._enum_bool_keys[id(enum_map)] = cached
        if cached[1]:
            if isinstance(value, str):
                raise ValueError(
                    f"Enum for destination field '{dest_field}' has boolean keys but the source value is "
                    "text. YAML reads unquoted yes, no, on, off, true and false as booleans; "
                    "quote the keys, for example 'yes': value"
                )
            return _MISSING
        try:
            found = enum_map.get(value, _MISSING)
        except TypeError:  # unhashable (for example a JSON list)
            return _MISSING
        if found is _MISSING and isinstance(value, str) and _INT_TEXT.fullmatch(value):
            number = int(value)
            if str(number) == value:
                found = enum_map.get(number, _MISSING)
        return found

    def _apply_condition(
        self, 
        value: Any, 
        condition: dict,
        source_row: dict[str, Any],
        context: dict
    ) -> Any:
        """Apply conditional logic to value."""
        # Support both simple and complex conditions
        if "if" in condition:
            # Complex condition with multiple branches
            for branch in condition.get("branches", []):
                if self._evaluate_condition(branch["when"], source_row, context):
                    return branch.get("then", value)
            
            # Default fallback
            return condition.get("else", value)
        else:
            # Simple condition
            field_value = _lookup(source_row, condition.get("field"))
            if field_value is not _MISSING:
                operator = condition.get("op", "eq")
                check_value = condition.get("value")
                
                if self._compare(field_value, operator, check_value):
                    return condition.get("then", value)
            
            return condition.get("else", value)
    
    def _evaluate_condition(self, condition: dict, source_row: dict, context: dict) -> bool:
        """Evaluate a condition expression."""
        if "field" in condition:
            field_value = _lookup(source_row, condition["field"])
            if field_value is _MISSING:
                field_value = None
            operator = condition.get("op", "eq")
            check_value = condition.get("value")
            return self._compare(field_value, operator, check_value)
        elif "and" in condition:
            return all(self._evaluate_condition(c, source_row, context) for c in condition["and"])
        elif "or" in condition:
            return any(self._evaluate_condition(c, source_row, context) for c in condition["or"])
        elif "not" in condition:
            return not self._evaluate_condition(condition["not"], source_row, context)
        raise ValueError("Malformed condition: a test needs one of field, and, or, not")
    
    def _compare(self, value: Any, operator: str, check_value: Any) -> bool:
        """Compare two values using the specified operator.

        Values that cannot be compared (None against a number, text against a number,
        a non-container for in/contains) give False instead of failing the table.
        ``ne`` keeps Python semantics: None differs from every value except None.
        """
        if operator not in OPERATORS:
            raise ValueError(f"Unknown operator: {operator}")
        try:
            return bool(OPERATORS[operator](value, check_value))
        except (TypeError, ValueError, AttributeError, ArithmeticError):
            return False

    def _apply_formatter(self, value: Any, formatter: str) -> Any:
        """Apply a string formatter to a number (int, float or Decimal; never a bool).

        Other values and non-finite numbers are returned unchanged.
        """
        if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
            return value
        if isinstance(value, float) and not math.isfinite(value):
            return value
        if isinstance(value, Decimal) and not value.is_finite():
            return value
        if formatter == "currency":
            return f"${value:.2f}"
        elif formatter == "percent":
            return f"{value * 100:.1f}%"
        elif formatter == "decimal_2":
            return f"{value:.2f}"
        elif formatter == "decimal_4":
            return f"{value:.4f}"
        return value

    def map_batch(
        self, 
        source_rows: list[dict[str, Any]], 
        schema: dict,
        context: dict | None = None
    ) -> list[dict[str, Any]]:
        """Transform a batch of source rows."""
        if not source_rows:
            return []
        
        return [self.map_row(row, schema, context) for row in source_rows]
    
    def get_required_fields(self, schema: dict) -> list[str]:
        """Extract list of required source fields from schema."""
        required = []
        for mapping in schema.get("mappings", []):
            if "source_field" in mapping:
                required.append(mapping["source_field"])
        return required
    
    def get_destination_fields(self, schema: dict) -> list[str]:
        """Extract list of destination fields from schema."""
        return [m["destination_field"] for m in schema.get("mappings", [])]