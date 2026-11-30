import logging
from typing import Any

from ..state.id_mapper import IDMapper

logger = logging.getLogger(__name__)


class RelationResolver:
    """
    Resolves foreign key relationships between source and destination tables.
    Uses IDMapper to track source-to-destination primary key mappings.
    Supports: direct FK, composite keys, and conditional relationships.
    """
    
    def __init__(self, id_mapper: IDMapper):
        self.id_mapper = id_mapper
        # Only values stored explicitly with cache_relationship_batch are kept
        # here. Lookups are never cached: IDMapper is already a dict lookup, and
        # a cached miss would hide a parent that is loaded later.
        self.resolved_cache: dict[tuple, Any] = {}
    
    @staticmethod
    def _cache_key(source_table: str, destination_table: str, value: Any) -> tuple:
        # Same normalisation as IDMapper (str of the key). The type name keeps
        # True and 1 apart, which compare equal in Python.
        return (source_table, destination_table, type(value).__name__, str(value))
    
    def resolve_foreign_key(
        self, 
        source_value: Any, 
        source_table: str,
        destination_table: str,
        source_fk_column: str,
        destination_pk_column: str = "id"
    ) -> Any | None:
        """
        Resolve a single foreign key value.
        Returns the destination primary key or None if not found.
        """
        if source_value is None:
            return None
        
        cache_key = self._cache_key(source_table, destination_table, source_value)
        if cache_key in self.resolved_cache:
            return self.resolved_cache[cache_key]
        
        return self.id_mapper.get_destination_id(
            source_table=source_table,
            source_pk=source_value
        )
    
    def resolve_foreign_keys_in_row(
        self,
        row: dict[str, Any],
        schema: dict,
        relation_definitions: list[dict]
    ) -> dict[str, Any]:
        """
        Resolve all foreign keys in a single row based on schema relations.
        Mutates the row with resolved destination IDs.
        """
        resolved_row = row.copy()
        
        for relation in relation_definitions:
            source_field = relation["source_field"]
            target_field = relation.get("target_field", source_field)
            source_table = relation["source_table"]
            dest_table = relation["destination_table"]
            fk_column = relation.get("source_fk_column", source_field)
            dest_pk = relation.get("destination_pk_column", "id")
            
            source_value = row.get(source_field)
            
            if source_value is None:
                resolved_row[target_field] = None
                continue
            
            # Resolve the FK
            dest_value = self.resolve_foreign_key(
                source_value=source_value,
                source_table=source_table,
                destination_table=dest_table,
                source_fk_column=fk_column,
                destination_pk_column=dest_pk
            )
            
            if dest_value is None:
                # FK not found - log and continue (may be parent not migrated yet)
                # Engine will handle this based on dependency ordering
                resolved_row[target_field] = None
            else:
                resolved_row[target_field] = dest_value
        
        return resolved_row
    
    def resolve_row_detailed(
        self,
        row: dict[str, Any],
        relation_definitions: list[dict]
    ) -> tuple[dict[str, Any], list[tuple[dict, Any]]]:
        """
        Resolve the given relations of one row and report the ones that failed.

        Returns ``(resolved_row, missing)``. ``missing`` holds a
        ``(relation, source_value)`` pair for every relation whose source value
        is not NULL but has no ID mapping. A NULL source value stays NULL and is
        never missing. For a missing relation the target field is left as it was
        so the caller can apply its ``on_missing`` policy.
        """
        resolved_row = row.copy()
        missing: list[tuple[dict, Any]] = []
        for relation in relation_definitions:
            source_field = relation["source_field"]
            target_field = relation.get("target_field", source_field)
            source_value = row.get(source_field)
            if source_value is None:
                resolved_row[target_field] = None
                continue
            dest_value = self.resolve_foreign_key(
                source_value=source_value,
                source_table=relation["source_table"],
                destination_table=relation.get("destination_table"),
                source_fk_column=relation.get("source_fk_column", source_field),
                destination_pk_column=relation.get("destination_pk_column", "id")
            )
            if dest_value is None:
                missing.append((relation, source_value))
            else:
                resolved_row[target_field] = dest_value
        return resolved_row, missing
    
    def resolve_relationships_batch(
        self,
        rows: list[dict[str, Any]],
        schema: dict,
        dependencies: dict[str, list[str]]
    ) -> list[dict[str, Any]]:
        """
        Resolve relationships for a batch of rows.
        Handles dependencies: ensures parent tables are migrated first.
        """
        if not rows:
            return rows
        
        relation_defs = schema.get("relations", [])
        if not relation_defs:
            return rows
        
        resolved_rows = []
        for row in rows:
            resolved_row = self.resolve_foreign_keys_in_row(
                row, schema, relation_defs
            )
            resolved_rows.append(resolved_row)
        
        return resolved_rows
    
    @staticmethod
    def normalise_dependencies(deps: Any) -> list[str]:
        """``depends_on`` as a list; a single string is one table name."""
        if deps is None:
            return []
        if isinstance(deps, str):
            return [deps]
        return list(deps)
    
    def get_migration_order(
        self,
        schema_dependencies: dict[str, list[str]]
    ) -> list[str]:
        """
        Topological sort of tables based on dependencies.
        Ensures parent tables are migrated before child tables.
        """
        # Build dependency graph
        graph = {
            table: set(self.normalise_dependencies(deps))
            for table, deps in schema_dependencies.items()
        }
        # Dependencies on tables that are not part of the graph cannot be
        # ordered; ignore them instead of reporting a bogus cycle.
        for table, deps in graph.items():
            unknown = deps - set(graph)
            if unknown:
                logger.warning(
                    "Table %s depends on unknown table(s) %s; ignoring", table, sorted(unknown)
                )
                deps -= unknown
        
        # Topological sort (Kahn's algorithm)
        in_degree = {table: len(deps) for table, deps in graph.items()}
        queue = [table for table, deg in in_degree.items() if deg == 0]
        
        sorted_tables = []
        
        while queue:
            table = queue.pop(0)
            sorted_tables.append(table)
            
            # Remove this table from dependencies of others
            for other, deps in graph.items():
                if table in deps:
                    in_degree[other] -= 1
                    if in_degree[other] == 0:
                        queue.append(other)
        
        # Check for circular dependencies
        if len(sorted_tables) != len(graph):
            remaining = sorted(set(graph) - set(sorted_tables))
            raise ValueError(
                "Circular dependency detected in schema relationships among: "
                + ", ".join(remaining)
            )
        
        return sorted_tables
    
    def resolve_composite_key(
        self,
        source_values: tuple,
        source_table: str,
        destination_table: str
    ) -> Any | None:
        """
        Resolve composite keys (multiple columns).
        """
        if not source_values:
            return None
        
        # Build composite key string
        composite_key = "|".join(str(v) for v in source_values)
        
        return self.resolve_foreign_key(
            source_value=composite_key,
            source_table=source_table,
            destination_table=destination_table,
            source_fk_column="composite_key"
        )
    
    def cache_relationship_batch(
        self,
        source_table: str,
        destination_table: str,
        source_pks: list[Any],
        dest_pks: list[Any]
    ):
        """
        Pre-cache multiple relationship mappings for performance.
        Useful for bulk migrations.
        """
        for src, dest in zip(source_pks, dest_pks):
            cache_key = self._cache_key(source_table, destination_table, src)
            self.resolved_cache[cache_key] = dest
    
    def clear_cache(self, table: str | None = None):
        """
        Clear relationship cache.
        If table specified, only clear cache for that table.
        """
        if table is None:
            self.resolved_cache.clear()
        else:
            # Remove all cache entries for this table
            keys_to_remove = [
                k for k in self.resolved_cache 
                if k[0] == table or k[1] == table
            ]
            for key in keys_to_remove:
                del self.resolved_cache[key]