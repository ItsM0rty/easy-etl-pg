from pathlib import Path

import yaml


class SchemaLoader:
    """
    Loads and validates schema configuration files.
    Schemas define: source table, destination table, field mappings,
    relationships, validations, and transformations.
    """
    
    def __init__(self, schema_dir: str | Path = "schemas"):
        self.schema_dir = Path(schema_dir)
        self.schemas = {}
    
    def load_all(self) -> dict[str, dict]:
        """Load all schema YAML files from the schema directory."""
        if not self.schema_dir.exists():
            raise FileNotFoundError(f"Schema directory not found: {self.schema_dir}")
        
        for file_path in sorted(self.schema_dir.glob("*.yaml")):
            schema = self.load_file(file_path)
            table_name = schema.get("source_table") or schema.get("name")
            if table_name:
                self.schemas[table_name] = schema
        
        return self.schemas
    
    def load_file(self, file_path: str | Path) -> dict:
        """Load and validate a single schema file."""
        with open(file_path, "r", encoding="utf-8") as f:
            schema = yaml.safe_load(f)
        
        self._validate_schema(schema, file_path)
        return schema
    
    def _validate_schema(self, schema: dict, file_path: str):
        """Ensure required fields exist."""
        if not isinstance(schema, dict):
            raise ValueError(f"Schema {file_path} must be a YAML mapping")  # noqa: TRY004
        required = ["source_table", "destination_table", "mappings"]
        for field in required:
            if field not in schema:
                raise ValueError(f"Schema {file_path} missing required field: {field}")
        
        # Validate mappings structure
        if not isinstance(schema["mappings"], list):
            raise ValueError(f"Schema {file_path}: 'mappings' must be a list")  # noqa: TRY004
        for mapping in schema["mappings"]:
            if "source_field" not in mapping and "constant" not in mapping:
                raise ValueError(f"Mapping must have 'source_field' or 'constant': {mapping}")
            if "destination_field" not in mapping:
                raise ValueError(f"Mapping missing 'destination_field': {mapping}")
    
    def get_schema(self, table_name: str) -> dict | None:
        """Retrieve a specific schema by source table name."""
        return self.schemas.get(table_name)
    
    def get_dependencies(self) -> dict[str, list[str]]:
        """Extract dependency graph from all schemas."""
        deps = {}
        for table, schema in self.schemas.items():
            deps[table] = schema.get("depends_on") or []
        return deps