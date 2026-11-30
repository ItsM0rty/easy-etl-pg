"""Command line interface for easy-etl-pg."""

import argparse
import logging
import sys
from pathlib import Path

from . import __version__
from .database.base import describe_error
from .database.connection_manager import ConfigError, ConnectionManager
from .engine.logger import SafeStreamHandler, safe_text
from .engine.migration_runner import MigrationRunner
from .engine.sequence_reset import SequenceResetter

_SAFE_ERRORS = (ConfigError, FileNotFoundError, ValueError, KeyError)


def _say(message: str = "", file=None) -> None:
    """Print without ever failing on characters the console cannot encode."""
    stream = file or sys.stdout
    stream.write(safe_text(str(message), stream) + chr(10))


class _StderrHandler(SafeStreamHandler):
    """Stream handler that always writes to the current ``sys.stderr``."""

    def __init__(self):
        super().__init__(sys.stderr)

    @property
    def stream(self):
        return sys.stderr

    @stream.setter
    def stream(self, value):
        pass


def _configure_logging() -> None:
    logger = logging.getLogger("easy_etl_pg")
    if not any(isinstance(h, _StderrHandler) for h in logger.handlers):
        handler = _StderrHandler()
        handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)


def _safe_message(exc: BaseException) -> str:
    """Short, secret-free description of an exception for stderr."""
    if isinstance(exc, _SAFE_ERRORS):
        return str(exc.args[0]) if isinstance(exc, KeyError) and exc.args else str(exc)
    return describe_error(exc)


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="easy-etl-pg", description="ETL Migration Tool")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--tables", nargs="+", help="Specific tables to migrate (default: all)")
    parser.add_argument("--resume", action="store_true", help="Resume from last successful table")
    parser.add_argument(
        "--dry-run", action="store_true", help="Validate and transform but do not load"
    )
    parser.add_argument("--strict", action="store_true", help="Fail on validation errors")
    parser.add_argument("--stop-on-error", action="store_true", help="Stop on first error")
    parser.add_argument(
        "--batch-size", type=_positive_int, default=1000, help="Batch size for loading"
    )
    parser.add_argument(
        "--chunk-size", type=_positive_int, default=10000, help="Chunk size for extraction"
    )
    parser.add_argument(
        "--validate-config", action="store_true", help="Validate configuration and exit"
    )
    parser.add_argument("--seed", action="store_true", help="Run seed data instead of migration")
    parser.add_argument("--seed-files", nargs="+", help="Specific seed files to load (default: all)")
    parser.add_argument(
        "--seed-strategy",
        choices=["ignore", "update", "replace"],
        default="ignore",
        help="Conflict strategy for seeding",
    )
    parser.add_argument(
        "--seed-columns",
        nargs="+",
        default=["id"],
        help="Columns to check for conflicts during seeding",
    )
    parser.add_argument(
        "--reset-sequences",
        type=str,
        help="Reset sequences for tables listed in a text file",
    )
    paths = parser.add_argument_group("paths")
    paths.add_argument(
        "--config-dir",
        default="config",
        help="Directory with source.yaml and destination.yaml (default: config)",
    )
    paths.add_argument(
        "--schema-dir", default="schemas", help="Directory with schema YAML files (default: schemas)"
    )
    paths.add_argument("--log-dir", default="logs", help="Directory for log files (default: logs)")
    paths.add_argument(
        "--state-dir", default="state", help="Directory for resume state (default: state)"
    )
    paths.add_argument(
        "--seed-dir", default="seeds", help="Directory with seed YAML files (default: seeds)"
    )
    paths.add_argument(
        "--transformer-modules",
        nargs="+",
        help="Extra transformer modules (dotted names or .py paths) loaded after the built-in ones",
    )
    return parser


def _reset_sequences(args) -> int:
    path = Path(args.reset_sequences)
    try:
        with open(path, "r", encoding="utf-8") as f:
            tables = [
                line.strip()
                for line in f
                if line.strip() and not line.strip().startswith("#")
            ]
    except FileNotFoundError:
        _say(f"Error: file not found: {path}", file=sys.stderr)
        return 1
    if not tables:
        _say("Error: no tables found in file", file=sys.stderr)
        return 1

    _say(f"Found {len(tables)} tables to process")
    connections = ConnectionManager(config_dir=args.config_dir)
    try:
        connections.connect()
        results = SequenceResetter(connections.destination).reset_sequences(tables)
    finally:
        connections.close()

    _say(f"Successfully reset: {len(results['success'])} tables")
    _say(f"Failed: {len(results['failed'])} tables")
    _say(f"Skipped (already up-to-date): {len(results['skipped'])} tables")
    for table, new_value in results["success"]:
        _say(f"  reset {table}: {new_value}")
    for table, error in results["failed"]:
        _say(f"  failed {table}: {error}", file=sys.stderr)
    return 1 if results["failed"] else 0


def _run(args) -> int:
    if args.reset_sequences:
        return _reset_sequences(args)

    connections = ConnectionManager(config_dir=args.config_dir)
    try:
        connections.connect()
        runner = MigrationRunner(
            connection_manager=connections,
            config_dir=args.config_dir,
            schema_dir=args.schema_dir,
            log_dir=args.log_dir,
            state_dir=args.state_dir,
            seed_dir=args.seed_dir,
            batch_size=args.batch_size,
            chunk_size=args.chunk_size,
            transformer_modules=[
                "easy_etl_pg.transformers.common",
                *(args.transformer_modules or []),
            ],
        )

        if args.validate_config:
            _say("Validating configuration...")
            if runner.validate_configuration(tables=args.tables):
                _say("Configuration is valid")
                return 0
            _say("Error: configuration validation failed", file=sys.stderr)
            return 1

        if args.seed:
            _say("Starting seeding...")
            stats = runner.run_seed(
                seed_files=args.seed_files,
                conflict_strategy=args.seed_strategy,
                conflict_columns=args.seed_columns,
                dry_run=args.dry_run,
            )
            _say(f"Seeding complete: {stats['inserted']} inserted, {stats['failed']} failed")
            return 1 if stats["failed"] else 0

        _say("Starting migration...")
        stats = runner.run_migration(
            tables=args.tables,
            resume=args.resume,
            dry_run=args.dry_run,
            strict_mode=args.strict,
            stop_on_error=args.stop_on_error,
        )
        _say(f"Tables processed: {len(stats.get('tables', {}))}")
        _say(f"Total rows read: {stats.get('total_rows_read', 0)}")
        _say(f"Total rows transformed: {stats.get('total_rows_transformed', 0)}")
        _say(f"Total rows inserted: {stats.get('total_rows_inserted', 0)}")
        _say(f"Total errors: {stats.get('total_errors', 0)}")
        start, end = stats.get("start_time"), stats.get("end_time")
        if start and end:
            _say(f"Duration: {(end - start).total_seconds():.2f}s")
        failed = stats.get("failed_tables") or []
        if failed:
            _say(f"Error: table(s) failed: {', '.join(failed)}", file=sys.stderr)
            return 1
        if stats.get("total_rows_failed"):
            _say(f"Error: {stats['total_rows_failed']} row(s) could not be loaded", file=sys.stderr)
            return 1
        return 0
    finally:
        connections.close()


def main(argv: list[str] | None = None) -> int:
    """CLI entry point. Returns a process exit code."""
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
        if args.reset_sequences and args.dry_run:
            # Resetting sequences writes to the database; there is no dry run for it.
            parser.error("--reset-sequences cannot be combined with --dry-run")
        # Modes that would otherwise silently ignore the other flag and write
        # something the user did not ask for.
        if args.validate_config and (args.seed or args.reset_sequences):
            parser.error("--validate-config cannot be combined with --seed or --reset-sequences")
        if args.seed and args.reset_sequences:
            parser.error("--seed cannot be combined with --reset-sequences")
        if args.seed_files and not args.seed:
            parser.error("--seed-files only works together with --seed")
        if args.tables and (args.seed or args.reset_sequences):
            parser.error("--tables selects tables to migrate; it cannot be combined with "
                         "--seed or --reset-sequences")
    except SystemExit as exc:  # --help / --version / usage errors
        code = exc.code
        return code if isinstance(code, int) else (0 if code is None else 1)

    _configure_logging()
    try:
        return _run(args)
    except KeyboardInterrupt:
        _say("Interrupted by user", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001
        _say(f"Error: {_safe_message(exc)}", file=sys.stderr)
        return 1
