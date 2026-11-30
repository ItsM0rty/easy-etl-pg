# ruff: noqa: TRY004
from pathlib import Path

import yaml

from .mapper import check_enum_keys

CONFLICT_STRATEGIES = ("ignore", "update", "replace", "insert")
ON_MISSING_MODES = ("reject", "error", "null")
RELATION_KEYS = (
    "source_field", "target_field", "source_table", "destination_table",
    "source_fk_column", "destination_pk_column", "on_missing",
)


class SchemaLoader:
    """
    Loads and validates schema configuration files.
    Schemas define: source table, destination table, field mappings,
    relationships, validations, and transformations.
    """

    def __init__(self, schema_dir: str | Path = "schemas"):
        self.schema_dir = Path(schema_dir)
        self.schemas = {}
        self._files: dict[str, Path] = {}

    def load_all(self) -> dict[str, dict]:
        """Load all schema YAML files from the schema directory."""
        if not self.schema_dir.exists():
            raise FileNotFoundError(f"Schema directory not found: {self.schema_dir}")

        for file_path in sorted(self.schema_dir.glob("*.yaml")):
            schema = self.load_file(file_path)
            table_name = schema.get("source_table") or schema.get("name")
            if table_name:
                earlier = self._files.get(table_name)
                if earlier is not None and earlier != file_path:
                    raise ValueError(
                        f"Duplicate source_table '{table_name}' in {earlier.name} and {file_path.name}: "
                        "each source table needs exactly one schema file"
                    )
                self._files[table_name] = file_path
                self.schemas[table_name] = schema

        return self.schemas

    def load_file(self, file_path: str | Path) -> dict:
        """Load and validate a single schema file."""
        with open(file_path, "r", encoding="utf-8") as f:
            schema = yaml.safe_load(f)

        self._validate_schema(schema, file_path)
        return schema

    def _validate_schema(self, schema: dict, file_path: str):
        """Ensure required fields exist and the structure is well formed.

        Rule names, regexes, transform names and similar settings are checked later
        by ``Validator.check_schema`` and ``Mapper.check_schema``, once custom
        transformers and validators are registered.
        """
        if not isinstance(schema, dict):
            raise ValueError(f"Schema {file_path} must be a YAML mapping")
        required = ["source_table", "destination_table", "mappings"]
        for field in required:
            if field not in schema:
                raise ValueError(f"Schema {file_path} missing required field: {field}")
        for field in ("source_table", "destination_table"):
            if not isinstance(schema[field], str) or not schema[field].strip():
                raise ValueError(f"Schema {file_path}: '{field}' must be a non-empty table name")

        # Validate mappings structure
        if not isinstance(schema["mappings"], list):
            raise ValueError(f"Schema {file_path}: 'mappings' must be a list")
        for mapping in schema["mappings"]:
            if not isinstance(mapping, dict):
                raise ValueError(f"Schema {file_path}: each mapping must be a mapping, got: {mapping!r}")
            if "source_field" not in mapping and "constant" not in mapping:
                raise ValueError(f"Mapping must have 'source_field' or 'constant': {mapping}")
            if "destination_field" not in mapping:
                raise ValueError(f"Mapping missing 'destination_field': {mapping}")
            if mapping.get("enum") is not None:
                check_enum_keys(
                    mapping["enum"],
                    f"Schema {file_path}: mapping for destination field '{mapping['destination_field']}'",
                )

        self._validate_validation(schema, file_path)
        self._validate_load_settings(schema, file_path)
        self._validate_relations(schema, file_path)
        self._validate_incremental(schema, file_path)
        self._normalize_depends_on(schema, file_path)

    @staticmethod
    def _validate_validation(schema: dict, file_path) -> None:
        rules = schema.get("validation")
        if rules is not None:
            if not isinstance(rules, dict):
                raise ValueError(
                    f"Schema {file_path}: 'validation' must map each destination field to a mapping "
                    "of rules, for example email: {required: true, format: email}"
                )
            for field, field_rules in rules.items():
                if not isinstance(field, str):
                    raise ValueError(
                        f"Schema {file_path}: validation field names must be text; quote the name {field!r}"
                    )
                if field_rules is not None and not isinstance(field_rules, dict):
                    raise ValueError(
                        f"Schema {file_path}: validation for '{field}' must be a mapping of rules, for "
                        f"example {field}: {{required: true}}. Write one entry per field; a list of "
                        "field names under a rule name (required: [id, email]) is not supported"
                    )
        cross = schema.get("cross_validation")
        if cross is not None and not isinstance(cross, list):
            raise ValueError(f"Schema {file_path}: 'cross_validation' must be a list")

    @staticmethod
    def _validate_load_settings(schema: dict, file_path) -> None:
        if "conflict_strategy" in schema:
            strategy = schema["conflict_strategy"]
            if not isinstance(strategy, str) or strategy not in CONFLICT_STRATEGIES:
                raise ValueError(
                    f"Schema {file_path}: conflict_strategy must be one of "
                    f"{', '.join(CONFLICT_STRATEGIES)}"
                )
        columns = schema.get("conflict_columns")
        if columns is not None and (
            not isinstance(columns, list) or not columns
            or not all(isinstance(c, str) and c for c in columns)
        ):
            raise ValueError(f"Schema {file_path}: 'conflict_columns' must be a list of column names")

    @staticmethod
    def _validate_incremental(schema: dict, file_path) -> None:
        config = schema.get("incremental")
        if isinstance(config, dict) and config.get("lookback") is not None:
            raise ValueError(
                f"Schema {file_path}: incremental.lookback is not supported; remove it"
            )

    @staticmethod
    def _validate_relations(schema: dict, file_path) -> None:
        relations = schema.get("relations")
        if relations is None:
            return
        if not isinstance(relations, list):
            raise ValueError(f"Schema {file_path}: 'relations' must be a list")
        for position, relation in enumerate(relations, start=1):
            where = f"Schema {file_path}: relation #{position}"
            if not isinstance(relation, dict):
                raise ValueError(f"{where} must be a mapping")
            for key in ("source_field", "source_table", "destination_table"):
                if not isinstance(relation.get(key), str) or not relation[key]:
                    raise ValueError(f"{where} needs '{key}' (a non-empty name)")
            extra = set(relation) - set(RELATION_KEYS)
            if extra:
                raise ValueError(
                    f"{where} has unknown key(s) {sorted(map(str, extra))} (allowed: {', '.join(RELATION_KEYS)})"
                )
            for key in ("target_field", "source_fk_column", "destination_pk_column"):
                if key in relation and (not isinstance(relation[key], str) or not relation[key]):
                    raise ValueError(f"{where}: '{key}' must be a non-empty name")
            if "on_missing" in relation:
                mode = relation["on_missing"]
                if not isinstance(mode, str) or mode not in ON_MISSING_MODES:
                    raise ValueError(
                        f"{where}: on_missing must be one of {', '.join(ON_MISSING_MODES)} "
                        "(write the null mode as the quoted text \"null\", because an unquoted null is "
                        "read as empty)"
                    )

    @staticmethod
    def _normalize_depends_on(schema: dict, file_path) -> None:
        if "depends_on" not in schema:
            return
        value = schema["depends_on"]
        if value is None:
            value = []
        elif isinstance(value, str):
            value = [value]
        if not isinstance(value, list) or not all(isinstance(v, str) and v.strip() for v in value):
            raise ValueError(
                f"Schema {file_path}: 'depends_on' must be a source table name or a list of "
                "source table names"
            )
        schema["depends_on"] = value

    def get_schema(self, table_name: str) -> dict | None:
        """Retrieve a specific schema by source table name."""
        return self.schemas.get(table_name)

    def get_dependencies(self) -> dict[str, list[str]]:
        """Extract dependency graph from all schemas."""
        deps = {}
        for table, schema in self.schemas.items():
            deps[table] = schema.get("depends_on") or []
        return deps
