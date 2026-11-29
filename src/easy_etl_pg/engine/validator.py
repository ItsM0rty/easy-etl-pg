"""Row validation.

Privacy note: validation error messages quote the offending field value (for
example ``got <value>`` or ``invalid email format: <value>``). These messages
are logged by the validator and written to the validation error log by the
runner.
"""

import json
import logging
import re
import xml.etree.ElementTree as ET
from collections.abc import Callable
from datetime import datetime
from typing import Any


class Validator:
    """
    Validates transformed data before insertion.
    Supports: required fields, data types, format validation, length checks,
    range validation, uniqueness, custom validators, and cross-field validation.
    """
    
    def __init__(self, custom_validators: dict[str, Callable] | None = None):
        self.custom_validators = custom_validators or {}
        self.logger = logging.getLogger(__name__)
        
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
    
    def register_validator(self, name: str, func: Callable):
        """Register a custom validator function."""
        self.validators[name] = func
    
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
        """
        if not row:
            return {"valid": False, "errors": ["Empty row"], "warnings": [], "row": row}
        
        context = context or {}
        validation_rules = schema.get("validation", {})
        
        if not validation_rules:
            # No validation rules - pass through
            return {"valid": True, "errors": [], "warnings": [], "row": row}
        
        errors = []
        warnings = []
        
        # Validate each field based on rules
        for field, rules in validation_rules.items():
            value = row.get(field)
            
            # Handle nested validation (field is a dict of rules)
            if isinstance(rules, dict):
                field_errors = self._validate_field(
                    field, value, rules, row, context, strict_mode
                )
                errors.extend(field_errors)
            # Handle shorthand validation (e.g., "required: true")
            elif isinstance(rules, list):
                # List of validation rules
                for rule in rules:
                    if isinstance(rule, str):
                        # Shorthand: "required" or "email"
                        field_errors = self._validate_field(
                            field, value, {rule: True}, row, context, strict_mode
                        )
                        errors.extend(field_errors)
                    elif isinstance(rule, dict):
                        field_errors = self._validate_field(
                            field, value, rule, row, context, strict_mode
                        )
                        errors.extend(field_errors)
            elif isinstance(rules, (bool, str, int, float)):
                field_errors = self._validate_field(
                    field, value, {rules: True} if not isinstance(rules, bool) else {"required": rules},
                    row, context, strict_mode
                )
                errors.extend(field_errors)
        
        # Cross-field validations
        cross_rules = schema.get("cross_validation", [])
        for cross_rule in cross_rules:
            cross_errors = self._validate_cross_field(row, cross_rule, context)
            errors.extend(cross_errors)
        
        # Deduplicate errors
        errors = list(dict.fromkeys(errors))
        
        # In strict mode, treat warnings as errors
        if strict_mode:
            # Move warnings to errors if strict
            pass
        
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
                # Unknown validator - log warning but don't fail
                self.logger.warning(f"Unknown validator: {rule_name}")
        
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
                if self._check_type(value, t):
                    return None
            return f"Field '{field}' must be one of {expected_type}, got {type(value).__name__}"
        
        if not self._check_type(value, expected_type):
            return f"Field '{field}' must be of type {expected_type}, got {type(value).__name__}"
        return None
    
    def _check_type(self, value: Any, expected_type: str) -> bool:
        """Check if value matches expected type."""
        type_mapping = {
            "string": str,
            "int": int,
            "float": (int, float),
            "number": (int, float),
            "bool": bool,
            "boolean": bool,
            "dict": dict,
            "list": list,
            "array": list,
            "date": datetime,
            "datetime": datetime,
            "null": type(None),
            "any": object,
        }
        
        if expected_type in type_mapping:
            expected = type_mapping[expected_type]
            return isinstance(value, expected)
        
        # Try to convert
        try:
            if expected_type == "int":
                int(value)
                return True
            elif expected_type == "float":
                float(value)
                return True
            elif expected_type == "bool" or expected_type == "boolean":
                if isinstance(value, str):
                    return value.lower() in ["true", "false", "1", "0"]
                return True
        except (ValueError, TypeError):
            pass
        
        return False
    
    def _validate_format(
        self,
        field: str,
        value: Any,
        format_type: str,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate field format (email, phone, date, etc.)."""
        if value is None:
            return None
        
        value_str = str(value)
        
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
            except re.error:
                self.logger.warning(f"Invalid regex pattern: {format_type}")
        
        return None
    
    def _validate_email(self, value: str) -> bool:
        """Validate email format."""
        pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        return bool(re.match(pattern, value))
    
    def _validate_phone(self, value: str) -> bool:
        """Validate phone number format."""
        # Simple phone validation - can be customized
        pattern = r'^\+?[\d\s\-()]{7,20}$'
        return bool(re.match(pattern, value))
    
    def _validate_url(self, value: str) -> bool:
        """Validate URL format."""
        pattern = r'^https?://[^\s/$.?#].[^\s]*$'
        return bool(re.match(pattern, value))
    
    def _validate_date_format(self, value: str) -> bool:
        """Validate date format (YYYY-MM-DD)."""
        try:
            datetime.strptime(value, '%Y-%m-%d')
            return True
        except ValueError:
            return False
    
    def _validate_datetime_format(self, value: str) -> bool:
        """Validate datetime format (YYYY-MM-DD HH:MM:SS)."""
        try:
            datetime.strptime(value, '%Y-%m-%d %H:%M:%S')
            return True
        except ValueError:
            return False
    
    def _validate_time_format(self, value: str) -> bool:
        """Validate time format (HH:MM:SS)."""
        try:
            datetime.strptime(value, '%H:%M:%S')
            return True
        except ValueError:
            return False
    
    def _validate_uuid(self, value: str) -> bool:
        """Validate UUID format."""
        pattern = r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
        return bool(re.match(pattern, value.lower()))
    
    def _validate_ip(self, value: str) -> bool:
        """Validate IP address (IPv4 or IPv6)."""
        return self._validate_ipv4(value) or self._validate_ipv6(value)
    
    def _validate_ipv4(self, value: str) -> bool:
        """Validate IPv4 address."""
        pattern = r'^(\d{1,3}\.){3}\d{1,3}$'
        if not re.match(pattern, value):
            return False
        parts = value.split('.')
        return all(0 <= int(p) <= 255 for p in parts)
    
    def _validate_ipv6(self, value: str) -> bool:
        """Validate IPv6 address."""
        pattern = r'^([0-9a-f]{1,4}:){7}[0-9a-f]{1,4}$'
        return bool(re.match(pattern, value.lower()))
    
    def _validate_alphanumeric(self, value: str) -> bool:
        """Validate alphanumeric string."""
        return value.isalnum()
    
    def _validate_numeric_string(self, value: str) -> bool:
        """Validate numeric string."""
        return value.replace('.', '').replace('-', '').isdigit()
    
    def _validate_json(self, value: str) -> bool:
        """Validate JSON string."""
        try:
            json.loads(value)
            return True
        except (json.JSONDecodeError, TypeError):
            return False
    
    def _validate_xml(self, value: str) -> bool:
        """Validate XML string."""
        try:
            ET.fromstring(value)
            return True
        except ET.ParseError:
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
        """Validate minimum value."""
        if value is None:
            return None
        
        try:
            if isinstance(value, (int, float)):
                if value < min_value:
                    return f"Field '{field}' must be at least {min_value}, got {value}"
            elif isinstance(value, (str, list, dict)) and len(value) < min_value:
                return f"Field '{field}' length must be at least {min_value}, got {len(value)}"
        except TypeError:
            pass
        
        return None
    
    def _validate_max(
        self,
        field: str,
        value: Any,
        max_value: float,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate maximum value."""
        if value is None:
            return None
        
        try:
            if isinstance(value, (int, float)):
                if value > max_value:
                    return f"Field '{field}' must be at most {max_value}, got {value}"
            elif isinstance(value, (str, list, dict)) and len(value) > max_value:
                return f"Field '{field}' length must be at most {max_value}, got {len(value)}"
        except TypeError:
            pass
        
        return None
    
    def _validate_range(
        self,
        field: str,
        value: Any,
        range_config: list | dict,
        row: dict,
        context: dict
    ) -> str | None:
        """Validate value is within range."""
        if value is None:
            return None
        
        if isinstance(range_config, list) and len(range_config) == 2:
            min_val, max_val = range_config
            if not (min_val <= value <= max_val):
                return f"Field '{field}' must be between {min_val} and {max_val}, got {value}"
        elif isinstance(range_config, dict):
            min_val = range_config.get("min")
            max_val = range_config.get("max")
            if min_val is not None and value < min_val:
                return f"Field '{field}' must be at least {min_val}, got {value}"
            if max_val is not None and value > max_val:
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
        """Validate value against regex pattern."""
        if value is None:
            return None
        
        value_str = str(value)
        try:
            if not re.match(pattern, value_str):
                return f"Field '{field}' does not match pattern: {pattern}"
        except re.error:
            self.logger.warning(f"Invalid regex pattern: {pattern}")
        
        return None
    
    def _validate_enum(
        self,
        field: str,
        value: Any,
        enum_values: list[Any],
        row: dict,
        context: dict
    ) -> str | None:
        """Validate value is in enum list."""
        if value is None:
            return None
        
        if value not in enum_values:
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
        """
        if not config or value is None:
            return None
        
        # Get unique tracker from context
        unique_tracker = context.get("unique_tracker", {})
        
        if field not in unique_tracker:
            unique_tracker[field] = set()
        
        if value in unique_tracker[field]:
            return f"Field '{field}' has duplicate value: {value}"
        
        unique_tracker[field].add(value)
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
        
        context = context or {}
        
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