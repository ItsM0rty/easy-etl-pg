import importlib
import importlib.util
import inspect
import logging
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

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


class Mapper:
    """
    Maps source fields into destination fields based on schema configuration.
    Supports: field renaming, multiple sources to one dest, constants,
    defaults, enums, conditionals, and custom transformers.
    """
    
    def __init__(self, transformer_modules: list[str] | None = None):
        self.transformer_registry = {}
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
            self._check_mapping_names(mapping)
            value = self._apply_mapping(source_row, mapping, context)
            
            # Apply validation/transformation if needed
            if value is not None or mapping.get("include_null", True):
                dest_row[dest_field] = value
        
        return dest_row
    
    def _check_mapping_names(self, mapping: dict) -> None:
        """Fail on an unknown transform or formatter, whatever the row value is.

        The message names the transform/formatter and the destination field,
        never a value.
        """
        dest_field = mapping["destination_field"]
        transform_name = mapping.get("transform")
        if transform_name and transform_name not in self.transformer_registry:
            raise ValueError(
                f"Unknown transform '{transform_name}' for destination field '{dest_field}'"
            )
        formatter = mapping.get("format")
        if formatter and formatter not in KNOWN_FORMATTERS:
            raise ValueError(
                f"Unknown formatter '{formatter}' for destination field '{dest_field}'"
            )
    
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
        if source_field not in source_row or source_row[source_field] is None:
            return mapping.get("default")
        
        # 3. Extract source value
        value = self._extract_value(source_row, mapping)
        
        # 4. Apply transformations
        value = self._apply_transformations(value, mapping, source_row, context)
        
        return value
    
    def _extract_value(self, source_row: dict[str, Any], mapping: dict) -> Any:
        """Extract value from source row (supports nested fields)."""
        source_field = mapping.get("source_field")
        
        if not source_field:
            return None
        
        # Handle nested fields (e.g., "user.address.city")
        if "." in source_field:
            parts = source_field.split(".")
            value = source_row
            for part in parts:
                if isinstance(value, dict):
                    value = value.get(part)
                else:
                    return None
            return value
        
        # Simple field
        return source_row.get(source_field)
    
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
            value = self._apply_enum(value, enum_map, mapping.get("enum_default"))
        
        # 3. Apply conditional logic
        condition = mapping.get("condition")
        if condition:
            value = self._apply_condition(value, condition, source_row, context)
        
        # 4. Apply formatter
        formatter = mapping.get("format")
        if formatter and isinstance(value, (int, float)):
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
    
    def _apply_enum(self, value: Any, enum_map: dict, default: Any = None) -> Any:
        """Map value through enum dictionary."""
        return enum_map.get(value, default if default is not None else value)
    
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
            if condition.get("field") in source_row:
                field_value = source_row.get(condition["field"])
                operator = condition.get("op", "eq")
                check_value = condition.get("value")
                
                if self._compare(field_value, operator, check_value):
                    return condition.get("then", value)
            
            return condition.get("else", value)
    
    def _evaluate_condition(self, condition: dict, source_row: dict, context: dict) -> bool:
        """Evaluate a condition expression."""
        if "field" in condition:
            field_value = source_row.get(condition["field"])
            operator = condition.get("op", "eq")
            check_value = condition.get("value")
            return self._compare(field_value, operator, check_value)
        elif "and" in condition:
            return all(self._evaluate_condition(c, source_row, context) for c in condition["and"])
        elif "or" in condition:
            return any(self._evaluate_condition(c, source_row, context) for c in condition["or"])
        elif "not" in condition:
            return not self._evaluate_condition(condition["not"], source_row, context)
        return True
    
    def _compare(self, value: Any, operator: str, check_value: Any) -> bool:
        """Compare two values using the specified operator."""
        operators = {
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
        
        if operator not in operators:
            raise ValueError(f"Unknown operator: {operator}")
        
        return operators[operator](value, check_value)
    
    def _apply_formatter(self, value: Any, formatter: str) -> Any:
        """Apply a string formatter to the value."""
        # Simple formatters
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