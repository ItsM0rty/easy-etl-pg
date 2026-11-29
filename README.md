# easy-etl-pg

YAML-configured ETL and data migration from one PostgreSQL database to another.
You describe each table in a schema file (mappings, transforms, validation,
load strategy, foreign keys). The tool reads rows in chunks, maps and validates
them, resolves foreign keys, and loads them in batches.

Status: **beta**. Python 3.10+, Apache 2.0 license. This project is unrelated to the
`easy-etl` package on PyPI.

## When to use it (and when not)

Use it to move or reshape data between two PostgreSQL databases with rules kept
in reviewable YAML: validation, parent-before-child ordering, foreign-key
remapping. Do not use it for other databases, streaming/CDC, DDL migrations, or
anything that must be all-or-nothing in one transaction.

Features: column mappings (rename, constants, defaults, enums, conditions,
built-in and custom transformers); row validation with a rejected-row log;
`depends_on` ordering; foreign-key remapping; ignore/upsert/replace load
strategies; keyset and incremental extraction; table-level resume; dry run; YAML
seed data; a sequence-reset helper; a CLI and a Python API.

## Install

```bash
pip install easy-etl-pg
easy-etl-pg --version
```

Dependencies: SQLAlchemy 2, psycopg 3 (binary), PyYAML, python-dateutil.

## Quick start

**Back up the destination database first** (or use a test copy). The source is
only read; the destination is written. Destination tables must already exist;
the tool never creates or alters tables.

```sql
-- in the source database
CREATE TABLE users (user_id serial PRIMARY KEY, email_address text,
                    full_name text, is_banned boolean);
-- in the destination database
CREATE TABLE customers (id integer PRIMARY KEY, email text UNIQUE,
                        name text, is_active boolean);
```

Layout, relative to where you run the command:
`connections/source.yaml`, `connections/destination.yaml`, `schemas/users.yaml`.

Credentials come from environment variables:

```bash
# bash / Git Bash
export SOURCE_DB_NAME=source_db  SOURCE_DB_USER=etl_reader
export DEST_DB_NAME=dest_db      DEST_DB_USER=etl_writer
read -rsp "Source password: " SOURCE_DB_PASSWORD; export SOURCE_DB_PASSWORD; echo
read -rsp "Dest password: "   DEST_DB_PASSWORD;   export DEST_DB_PASSWORD;   echo
```

```powershell
# PowerShell
$env:SOURCE_DB_NAME = "source_db"; $env:SOURCE_DB_USER = "etl_reader"
$env:DEST_DB_NAME = "dest_db";     $env:DEST_DB_USER = "etl_writer"
$env:SOURCE_DB_PASSWORD = Read-Host "Source password"
$env:DEST_DB_PASSWORD = Read-Host "Dest password"
```

`connections/source.yaml` (`destination.yaml` is identical with `DEST_DB_*`):

```yaml
database:
  host: ${SOURCE_DB_HOST:-localhost}
  port: ${SOURCE_DB_PORT:-5432}
  name: ${SOURCE_DB_NAME}
  username: ${SOURCE_DB_USER}
  password: ${SOURCE_DB_PASSWORD}
```

`${VAR}` must be set, otherwise the run stops with an error naming the
variable. `${VAR:-default}` falls back to the default. Keep passwords out of
the YAML.

`schemas/users.yaml`:

```yaml
source_table: users
destination_table: customers
primary_key: user_id
destination_primary_key: id
conflict_strategy: update      # upsert on the conflict columns
conflict_columns: [id]
mappings:
  - {source_field: user_id, destination_field: id}
  - {source_field: email_address, destination_field: email, transform: normalize_email}
  - {source_field: full_name, destination_field: name, transform: trim}
  - {source_field: is_banned, destination_field: is_active, transform: invert_boolean}
validation:
  id: {required: true, type: int}
  email: {required: true, format: email, unique: true}
```

Validate the configuration, do a dry run, then the real run (in PowerShell keep
each command on one line or end lines with a backtick):

```bash
easy-etl-pg --config-dir connections --schema-dir schemas --log-dir run_logs --state-dir run_state --validate-config
easy-etl-pg --config-dir connections --schema-dir schemas --log-dir run_logs --state-dir run_state --dry-run
easy-etl-pg --config-dir connections --schema-dir schemas --log-dir run_logs --state-dir run_state
```

The summary prints tables processed, rows read, transformed, inserted and errors.

## Schema reference

One YAML file per source table in `--schema-dir` (`*.yaml`, not recursive).
Required: `source_table`, `destination_table`, `mappings`.

| Key | Meaning |
|---|---|
| `primary_key` | Source key column (default `id`). Enables keyset pagination and ID mapping. |
| `destination_primary_key` | Destination key column (default `id`), used for the ID mapping. |
| `depends_on` | **Source table names** that load first. Unknown names are ignored with a warning; a cycle is an error. |
| `conflict_strategy`, `conflict_columns` | Load strategy and key columns (see Load strategies). |
| `extract_filters` | `{col: value}` equality filters; a list becomes `IN`, null `IS NULL`. Bound parameters. |
| `where_clause`, `where_params` | Extra source SQL condition; `:name` placeholders come from `where_params`. |
| `extract_columns` | Columns to select (default all). Include the key and any incremental column. |
| `extract_order_by` | Sort columns (default `[primary_key]`). |
| `incremental` | `{enabled: true, column: updated_at}`. |
| `relations`, `validation`, `cross_validation` | See below. |

### Mappings

Each mapping needs `destination_field` and either `source_field` or `constant`.

```yaml
mappings:
  - {source_field: id, destination_field: id}
  - {source_field: country, destination_field: country, transform: uppercase, default: unknown}
  - {destination_field: account_type, constant: standard}
  - {source_field: state_code, destination_field: state, enum: {A: active, C: closed}, enum_default: unknown}
  - source_field: total
    destination_field: size
    condition: {field: total, op: gte, value: 1000, then: large, else: small}
```

For a non-null source value the steps run in this order: `transform`, `enum`,
`condition`, `format`. A null or missing source value yields `default` (or
null) and skips all steps, so transformers never receive null.

- `enum`: lookup; unmatched values become `enum_default`, or stay unchanged.
- `condition` (simple): `field` (a **source** column), `op`, `value`, `then`,
  `else`. Ops: `eq ne gt gte lt lte in not_in contains startswith endswith`.
  Branch form: `{if: true, branches: [{when: {...}, then: x}], else: y}`, where
  `when` is a simple test or `and`/`or` lists or `not`.
- `format`: numbers only: `currency`, `percent`, `decimal_2`, `decimal_4` (gives a string).
- Built-in transforms: `lowercase uppercase trim normalize_email split_first_name
  split_last_name invert_boolean concat prefix suffix default_empty strip_html
  truncate combine_address to_int_or_null to_float_or_null to_string to_boolean
  to_date to_date_or_null to_timestamp to_timestamp_or_null sanitize_date
  default_current_timestamp`. Some read extra mapping keys (`prefix`, `suffix`,
  `max_length`, `separator`, `concat_fields`); see `transformers/common.py`.
- An unknown `transform` or `format` name, or an exception in a transformer,
  fails the whole table.
- Date/time columns are read as text (`::text`) when all columns are selected,
  so they arrive as strings. PostgreSQL `numeric` arrives as `Decimal`, which
  `type: number` rejects and `min`/`max` skip: convert with `to_float_or_null`
  or use `range`.
- Dotted `source_field` names for nested values do not work in this version.

### Relations

`depends_on` only orders tables. To swap a source foreign-key value for the
parent's destination key, add `relations`:

```yaml
depends_on: [users]
relations:
  - source_field: customer_id     # field of the mapped (destination) row
    target_field: customer_id     # where the resolved value is written
    source_table: users           # source table of the parent
    destination_table: customers
```

Lookups use the source-to-destination key mappings recorded while the parent
loaded (`id_mappings.json` in the state dir). If none is found the value
becomes **NULL, with no error**. A dry run records no mappings, so a dry run of
a child table shows NULL keys unless an earlier real run exists.

### Validation

Rules are keyed by **destination** field name, as a mapping of field to a
mapping of rule to config. This is the only supported shape:

```yaml
validation:
  email:  {required: true, format: email, unique: true}
  name:   {length: {max: 100}}
  status: {enum: [pending, shipped]}
  amount: {type: number, range: [0, 100000]}
```

Rules: `required`; `type` (string int float number bool dict list datetime);
`format` (email phone url date datetime time uuid ip ipv4 ipv6 alphanumeric
numeric json xml, or a regex); `length` (int, `{min,max}` or `[min,max]`); `min`;
`max`; `range`; `pattern`; `enum`; `unique` (in memory, per table, this run
only); `custom`. Cross-field types: `one_of all_or_none dependency conditional custom`.

> Do **not** write `validation: {required: [id, email]}`. It loads without
> error but validates nothing: `required` is read as a field name and each
> entry as an unknown rule that only logs a warning. A misspelled rule name is
> likewise only a warning.

Rejected rows are skipped, counted as errors and written to the validation log.
They do not change the exit code unless you pass `--strict`.

### Load strategies

`conflict_strategy` defaults to `ignore`, `conflict_columns` to `[id]`.

| Strategy | Behaviour |
|---|---|
| `ignore` | `ON CONFLICT (cols) DO NOTHING`. The "inserted" counter also counts skipped rows. |
| `update` | Upsert: `ON CONFLICT (cols) DO UPDATE` of the other mapped columns. |
| `replace` | **Deletes** destination rows matching the conflict columns, then inserts the new ones, in one transaction. If a batch fails it is rolled back and retried row by row, each row in its own transaction, so a failed insert keeps the old row. Every conflict column must be present and non-null. Deletes can still fail or cascade through foreign keys. |
| other value | Plain `INSERT`; duplicates raise errors. |

`ignore` and `update` need a unique constraint on the conflict columns. Rows
load in batches of `--batch-size`; a failed batch is retried row by row, and
rows that still fail count as failed. Each batch commits separately, so there is
no whole-run rollback.

### Chunking and incremental extraction

Rows are read `--chunk-size` at a time. With a `primary_key` the reader uses
keyset pagination (`WHERE key > last`); leave `extract_order_by` unset (it
defaults to the key) or pages can skip rows. Without `primary_key` it uses
`LIMIT/OFFSET`.

```yaml
primary_key: id
extract_order_by: [updated_at]
incremental: {enabled: true, column: updated_at}
```

With `incremental.enabled`, rows are read in order of that column, then the
primary key. The highest non-null value is saved to the state dir only after the
whole table finishes with no load failures. The next run (with or without
`--resume`) reads only rows with `column > saved value`:

- Rows equal to the saved value are not read again, so a row that arrives later
  with the same value is missed.
- Rows where the column is null are read only while no value is saved. Later
  runs skip them.
- Rows rejected by validation do not hold the saved value back, so later runs
  do not retry them. Use `--strict` to stop instead.
- If rows fail to load, the saved value stays the same and the next run reads
  them all again, so use `ignore` or `update`.
- A value saved for a different column is ignored. If you set `extract_columns`,
  include the incremental column or the table fails. A dry run saves nothing.

## Custom transformers

Pass a module with `--transformer-modules` (dotted name or a `.py` path). Every
public function (name not starting with `_`) is registered; later modules
override earlier ones. A one-parameter function receives `value`; one with two or
more is called as `func(value, source_row, mapping, context)`, so declare all four.

```python
def normalize_country(value):
    return str(value).strip().upper()

def slugify(value, source_row, mapping, context):
    return str(value).lower().replace(" ", mapping.get("separator", "-"))
```

Run with `--transformer-modules ./custom_transformers.py`. A module that
cannot be loaded is an error, and nothing is migrated. **Transformer modules run arbitrary
code: load only files you trust.**

## Seeding

Seed files load fixed reference data straight into the destination, with no
source read, schema mapping or validation.

```yaml
destination_table: order_statuses
conflict_strategy: ignore      # ignore | update | replace
conflict_columns: [code]
data:
  - {code: pending, label: Pending}
  - {code: shipped, label: Shipped}
```

Run: `easy-etl-pg --config-dir connections --seed-dir seeds --seed --seed-files order_statuses.yaml`.
All rows should have the same keys as the first. `conflict_strategy` and
`conflict_columns` in the file override `--seed-strategy` and `--seed-columns`.
Without `--seed-files`, every `*.yaml` in the seed dir loads. `replace` deletes
matching rows first (see above). With `--dry-run` seeding only logs file names.

## Resume

Progress is kept in `<state-dir>/migration_state.json`. `--resume` runs every
selected table that is not marked completed, in dependency order. A table with
rows that failed to load is not marked completed; rows rejected by validation
do not prevent completion. An interrupted table restarts from its beginning (or
from its saved incremental value), so use `ignore` or `update`.

A real run without `--resume` first clears the completed marks of the selected
tables, but keeps incremental values and ID mappings. To clear those as well,
delete the state dir or use a new `--state-dir`.

## CLI reference

`easy-etl-pg [options]`, or `python -m easy_etl_pg [options]`.

| Flag | Default | Description |
|---|---|---|
| `-h`, `--help` | | Show help and exit. |
| `--version` | | Print the version and exit. |
| `--tables T [T ...]` | all | Migrate only these **source** table names, in dependency order. |
| `--resume` | off | Skip tables already completed in the state file. |
| `--dry-run` | off | Read, map, validate and resolve, but load nothing and save no state. |
| `--strict` | off | Fail the table at the first chunk containing validation errors. |
| `--stop-on-error` | off | Stop the run after the first chunk with errors. |
| `--batch-size N` | 1000 | Rows per load batch (positive integer). |
| `--chunk-size N` | 10000 | Rows per source read (positive integer). |
| `--validate-config` | off | Load schemas, check order, test both connections, exit. |
| `--seed` | off | Run seed files instead of a migration. |
| `--seed-files F [F ...]` | all | Seed file names inside the seed dir. |
| `--seed-strategy S` | `ignore` | `ignore`, `update` or `replace`; a value in the seed file wins. |
| `--seed-columns C [C ...]` | `id` | Conflict columns; a value in the seed file wins. |
| `--reset-sequences FILE` | | Reset sequences for the tables listed in FILE (one per line, `#` comments). |
| `--config-dir DIR` | `config` | Holds `source.yaml` and `destination.yaml`. |
| `--schema-dir DIR` | `schemas` | Holds schema files. |
| `--log-dir DIR` | `logs` | Log output. |
| `--state-dir DIR` | `state` | Resume state and ID mappings. |
| `--seed-dir DIR` | `seeds` | Holds seed files. |
| `--transformer-modules M [M ...]` | | Extra modules or `.py` files, loaded after the built-ins. |

`--reset-sequences` runs alone and writes to the destination. Combining it with
`--dry-run` is a usage error (exit code 2). For each table it uses the `id` column, or else the single-column
primary key, and finds the sequence only through the PostgreSQL catalog
(`pg_get_serial_sequence`, then the sequence used by the column default), never
by name. It only moves a sequence forward, to the column's maximum plus one. If a
lookup fails or is ambiguous the table is reported as failed and left unchanged
(exit code 1). It prints each table and new value. The table list file is trusted input.

**What `--dry-run` does.** It connects to both databases, reads the source
(including catalog queries for column types), then maps, validates and looks up
relations. It never calls the loader and writes nothing to the destination,
the state file or the ID mappings. It **does** write to the log dir: log files,
rejected-row logs and a summary file.

## Python API

```python
from easy_etl_pg import ConnectionManager, MigrationRunner

conns = ConnectionManager(config_dir="connections")
try:
    conns.connect()                      # opens source and destination pools
    runner = MigrationRunner(
        connection_manager=conns,
        config_dir="connections",
        schema_dir="schemas",
        log_dir="run_logs",
        state_dir="run_state",
        batch_size=500,
        transformer_modules=["easy_etl_pg.transformers.common", "custom_transformers.py"],
    )
    stats = runner.run_migration(tables=["users"], dry_run=True)
    print(stats["total_rows_read"], stats["total_errors"], stats["failed_tables"])
finally:
    conns.close()                        # always dispose both pools
```

Also available: `runner.run_seed(...)`, `runner.validate_configuration()`,
`runner.register_transformer(name, func)`, `runner.register_validator(name, func)`,
and `MigrationRunner(custom_validators={...})` for extra `validation:` rule names
(`func(field, value, rule_config, row, context)`; return an error message, or a
falsy value when valid). Mapping and validation also work offline:

```python
from easy_etl_pg import Mapper, SchemaLoader, Validator

schema = SchemaLoader("schemas").load_all()["users"]
mapped = Mapper(["easy_etl_pg.transformers.common"]).map_batch(rows, schema)
result = Validator().validate_batch(mapped, schema)   # valid_rows / invalid_rows
```

Importing the package opens no connections and creates no files; creating a
`MigrationRunner` creates the log directory and log files immediately.

## Logs, state and exit codes

Log dir: `migration.log` and `errors.log` (rotating), `data_<run>.log`,
`error_details_<run>.log` and `validation_errors_<run>.log` (JSON lines), and
`summary_<run>.json`; `<run>` is `migration_YYYYMMDD_HHMMSS`. Progress and
validator warnings also go to the console. State dir: `migration_state.json`
(completed tables, row counts, incremental values) and `id_mappings.json`
(source key to destination key).

**Treat the log and state dirs as sensitive.** Validator messages quote the
offending value (for example `invalid email format: <value>`), so
`validation_errors_*.log` and the console output can contain row data, and
`error_details_*.log` may hold exception text. State holds key and incremental
values. Do not commit these files or attach them to bug reports unredacted.
Database error text is reduced to the exception class and driver message.

Exit codes: `0` success; `1` an error, a failed table, rows that could not be
loaded, seed failures, a failed `--validate-config`, or failed sequence resets;
`2` command-line usage error; `130` Ctrl+C. Rows rejected by validation do not
make the exit code non-zero unless `--strict` is set.

## Safety and limitations

- **Back up the destination, and run `--dry-run` before every real run.**
- Schema, seed and table-list files are **trusted input**: table names, column
  names, `where_clause`, filter keys and conflict columns go into SQL text
  (only values are bound parameters). Never build them from user input.
- `--transformer-modules` imports and runs Python code with your privileges.
- No cross-table or whole-run transaction; a failure can leave partial data.
  Design for re-runs.
- Unresolved parent keys become NULL silently; check the result.
- PostgreSQL only, through psycopg 3. DDL is never created or altered.
- Most tests use fakes and SQLite; only a few integration tests need a live
  PostgreSQL server. Try your migration on a disposable copy first.

## Development

From a source checkout: `pip install -e ".[dev]"`, then `pytest` and `ruff check .`.
A separate PostgreSQL integration test file is skipped unless `EASY_ETL_PG_TEST_HOST`
is set (it also needs `EASY_ETL_PG_TEST_DB`, `EASY_ETL_PG_TEST_USER` and
`EASY_ETL_PG_TEST_PASSWORD`; `EASY_ETL_PG_TEST_PORT` is optional). Use a
disposable database: the tests create and drop their own schema.

## Authors

- [ItsM0rty](https://github.com/ItsM0rty)
- [Ojash Adhikari](https://github.com/Ojash-Adhikari)

## License

Copyright 2026 ItsM0rty and Ojash Adhikari. Licensed under the
[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0). See the
`LICENSE` and `NOTICE` files.
