"""easy-etl-pg: a configuration-driven ETL toolkit for PostgreSQL.

Importing this package has no side effects: no connections are opened and no
files or directories are created.
"""

from .database.connection_manager import ConnectionManager
from .database.postgres import PostgresDatabase
from .engine.extractor import Extractor
from .engine.loader import Loader
from .engine.logger import MigrationLogger
from .engine.mapper import Mapper
from .engine.migration_runner import MigrationRunner
from .engine.relation import RelationResolver
from .engine.schema_loader import SchemaLoader
from .engine.seeder import Seeder
from .engine.sequence_reset import SequenceResetter
from .engine.validator import Validator
from .state.id_mapper import IDMapper
from .state.migration_state import MigrationState

__version__ = "0.1.0"

__all__ = [
    "ConnectionManager",
    "Extractor",
    "IDMapper",
    "Loader",
    "Mapper",
    "MigrationLogger",
    "MigrationRunner",
    "MigrationState",
    "PostgresDatabase",
    "RelationResolver",
    "SchemaLoader",
    "Seeder",
    "SequenceResetter",
    "Validator",
    "__version__",
]
