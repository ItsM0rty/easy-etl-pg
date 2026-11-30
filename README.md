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
`depends_on` ordering; foreign-key remapping with explicit handling of missing
parents; ignore/update/replace/insert load strategies; keyset and incremental
extraction; table-level resume; dry run; configuration checks before anything
loads; YAML seed data; a sequence-reset helper; a CLI and a Python API.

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
  connect_timeout: 10            # optional, whole seconds, at least 1 (default 10)
```

`${VAR}` must be set, otherwise the run stops with an error naming the
variable. `${VAR:-default}` falls back to the default. Keep passwords out of
the YAML. A literal `username` or `password` that YAML reads as a number or
boolean (`12345`, `0123`, `yes`) stops the run: put it in quotes. Values that
come from `${VAR}` are always text.

`connect_timeout` limits one attempt to open a connection, for each database. It
accepts `${VAR}`; anything but a whole number of at least 1 is an error. A host
with several addresses gets the timeout once per address. Queries are not limited.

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
| `primary_key` | Source key column (default `id`). Used for the ID mapping and for keyset pagination. |
| `destination_primary_key` | Destination key column (default `id`), used for the ID mapping. |
| `depends_on` | A **source table name** or a list of them that load first. Unknown names are ignored with a warning; a cycle is an error. |
| `conflict_strategy`, `conflict_columns` | Load strategy and key columns (see Load strategies). |
| `extract_filters` | `{col: value}` equality filters; a list becomes `IN` (a `None` inside it also matches NULL, an empty list matches nothing), null `IS NULL`. Bound parameters. |
| `where_clause`, `where_params` | Extra source SQL condition; `:name` placeholders come from `where_params`. |
| `extract_columns` | Columns to select (default all). Include the key and any incremental column. |
| `extract_order_by` | Sort columns (default `[primary_key]`). Any other order pages by LIMIT/OFFSET (see Chunking). |
| `incremental` | `{enabled: true, column: updated_at}` (see Chunking). `lookback` is not supported and is rejected. |
| `relations`, `validation`, `cross_validation` | See below. |

### Table and column names

Names with capital letters, reserved words or spaces work with no extra quoting.
The tool looks in the catalog for the lower-case spelling (what PostgreSQL does
with an unquoted name) and for the exact one. If both exist (`userid` and
`UserID`), that is an error and nothing is written: write the one you mean in
double quotes **inside the YAML text**, so YAML keeps the quotes:

```yaml
primary_key: '"UserID"'          # the column UserID, not userid
conflict_columns: ['"UserID"']
```

Two spellings of one column in a row are an error too. Raw SQL (`where_clause`,
`extract_order_by`) is used exactly as written.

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

- `enum`: lookup; unmatched values become `enum_default`, or stay unchanged. A
  boolean matches only a boolean key.
- `condition` (simple): `field` (a **source** column), `op`, `value`, `then`,
  `else`. Ops: `eq ne gt gte lt lte in not_in contains startswith endswith`; a
  comparison that cannot be made (NULL against a number) is false. Branch form:
  `{if: true, branches: [{when: {...}, then: x}], else: y}`, where `when` is a
  simple test or `and`/`or` lists or `not`.
- `format`: numbers only (int, float, Decimal): `currency`, `percent`,
  `decimal_2`, `decimal_4` (gives a string). Other values pass through.
- Built-in transforms: `lowercase uppercase trim normalize_email split_first_name
  split_last_name invert_boolean concat prefix suffix default_empty strip_html
  truncate combine_address to_int_or_null to_float_or_null to_string to_boolean
  to_date to_date_or_null to_timestamp to_timestamp_or_null sanitize_date
  default_current_timestamp`. Some read extra mapping keys (`prefix`, `suffix`,
  `max_length`, `separator`, `concat_fields`); see `transformers/common.py`.
  `invert_boolean` returns NULL for a value it does not recognise.
- An unknown `transform` or `format` name is found before any row is read (see
  Config checks). An exception inside a transformer fails the whole table.
- Date, time and interval columns are read as text (`::text`), so they arrive
  as strings. PostgreSQL `numeric` arrives as `Decimal`, which `type: number`,
  `min`, `max` and `range` accept.
- A dotted `source_field` such as `address.city` reads a nested dict value
  (for example from a JSON column); a column whose real name has a dot wins.
- JSON: dicts, lists, numbers and booleans load into `json`/`jsonb` columns (and
  arrays of them); long decimals keep every digit; a JSON `null` becomes SQL NULL.
  A top-level JSON string read from a JSON column stays a string through transforms
  (unless a transform returns a non-string), loads as a JSON string into a JSON
  column, and as plain text into a text column. An ordinary text value written to a
  JSON column is still taken to be serialised JSON (`"123"` means the number 123).
  The original formatting is not kept. Bytes, NaN and a nested `Decimal` that a
  float cannot hold fail that row. A domain over `json` counts as `json`.

**Dates.** Numeric dates are always day first (`02/01/2020` is 2 January);
`2020-01-02` is year first. `01/13/2020` and two-digit years are invalid, never
guessed. English month names work. Timestamp transformers keep a UTC offset
(`Z`, `+05:30`) and fractional seconds; date transformers return the date as
written. `to_timestamp`, `to_timestamp_or_null` and `sanitize_date` read numbers
as epoch seconds in the **local** time zone of the computer running the tool. On
invalid input:

- `to_date`: None gives `default`; blank or unparseable text shorter than 10
  characters gives NULL; anything else invalid raises an error that fails the
  table.
- `to_timestamp`: unparseable input gives `default`; a boolean, or text that a
  lenient parser would guess at (`01/13/2020`), raises an error.
- `to_date_or_null`, `to_timestamp_or_null`, `sanitize_date`: NULL.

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
    on_missing: reject            # reject (default) | error | "null"
```

Lookups use the source-to-destination key mappings recorded while the parent
loaded (`id_mappings.json` in the state dir). `on_missing` decides what happens
to a row whose parent has no mapping:

- `reject` (default): the row is not loaded. It counts as an error and a failed
  row, keeps the table from being marked completed and makes the exit code 1.
- `error`: the table fails at the first such row.
- `"null"`: the row loads with NULL and counts only as a warning
  (`relation_warnings`). Quote it: an unquoted `null` is rejected.

A NULL source value stays NULL and is never missing. A dry run loads nothing, so
in every mode a missing parent is only a warning.

A table that links to itself (`source_table` is its own source table): a row
whose parent comes later waits in memory until the parent has loaded; rows still
waiting at the end follow `on_missing`. Rows that wait for each other (a cycle)
are rejected by default; in `"null"` mode one row of the cycle gets NULL and the
rest load. A row that is its own parent is rejected, or loads with NULL in
`"null"` mode.

If a parent row is rejected by validation, it has no mapping, so its children
are rejected too, yet the parent table still completes. After fixing the data,
rerun parent and child **without** `--resume` (it skips the completed parent).
An incremental parent may have moved its checkpoint past those rows: use a new
`--state-dir` and reload every parent first. A parent that failed to *load* is not completed, so
`--resume` retries both tables.

**How destination IDs are found.** After each batch the loader reports the
destination key of every row really in the destination; failed rows get none. If
`conflict_columns` is just the destination key, the row's own key is used.
Otherwise the key is read back by the conflict columns after the write, so a row
that `ignore` skipped maps to the existing row. `insert` never reads keys back.

**Keys the database generates** (a mapped row has no destination key, for example
a `serial` column) are read with `INSERT ... RETURNING`, so child links work with
the default `conflict_columns: [id]`. `replace` needs a key and generates none.

- Reruns: `ignore` and `update` recognise a row by the saved mapping, so they add
  no copy (`update` updates it in place). `insert` always adds a row.
- The check locks the existing rows, so the database user needs `UPDATE`
  permission on the table, even with `ignore`. Without it those rows fail and
  nothing is inserted.
- Mappings are written to `id_mappings.json.journal` after every batch and folded
  into `id_mappings.json` when the table finishes. A crash between the database
  commit and that write can repeat at most one batch.
- A state dir belongs to one destination. If the destination is cleared, replaced
  or restored, use a new `--state-dir`: saved mappings may name rows that are gone
  or now belong to something else.
- Limit: a trigger that changes the key of a row that already has one is not seen,
  so child links can be wrong.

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

Rules: `required`; `type` (string int float number bool boolean dict list array
date datetime null any, or a list of them); `format` (email phone url date
datetime time uuid ip ipv4 ipv6 alphanumeric numeric json xml, or a regex);
`length` (int, `{min,max}` or `[min,max]`); `min`; `max`; `range`; `pattern`;
`enum`; `unique`; `custom`. Cross-field types: `one_of all_or_none dependency
conditional custom`.

- Built-in formats match the whole value and are strict (real calendar dates,
  ASCII digits, offsets in range); a regex in `format` or `pattern` is a prefix
  match (`re.match`). `number` accepts int, float and Decimal, never a bool or
  NaN. `min`/`max` compare numbers by value, text and lists by length.
- `unique` is checked in memory, per table, for this run only. A value is
  recorded only once the whole row passes every rule.

`validation: {required: [id, email]}` is a configuration error, not a silent
no-op. Rejected rows are skipped, counted as errors and written to the
validation log. They do not change the exit code unless you pass `--strict`.

### Config checks

Before any row is read, every selected schema is checked (`--validate-config`
runs the same checks). A mistake stops the run with exit code 1, nothing loaded
and the state unchanged. Checked: validation shapes, rule names and settings,
regexes and `cross_validation`; `transform` and `format` names, `enum` keys,
`condition` and option types; `conflict_strategy`, `conflict_columns`,
`relations`, `on_missing` and `depends_on`; two files with the same
`source_table`. Unknown `--tables` names and an empty schema directory also stop
the run first. Seed files are checked before the first seed row is written.

An `enum` that mixes boolean and other keys, or has a null key, is an error
(YAML reads unquoted `yes`/`no` as booleans). An `enum` whose keys are **all**
booleans cannot be told from a mistake, so it fails at run time if it meets
text, after some rows may already have loaded: quote `"yes"`/`"no"` keys for
text columns.

### Load strategies

`conflict_strategy` defaults to `ignore`, `conflict_columns` to `[id]`.

| Strategy | Behaviour |
|---|---|
| `ignore` | `ON CONFLICT (cols) DO NOTHING`. Rows skipped because they already exist are counted separately as skipped, not as inserted. |
| `update` | Upsert: `ON CONFLICT (cols) DO UPDATE` of the other mapped columns. |
| `replace` | **Deletes** destination rows matching the conflict columns, then inserts the new ones, in one transaction. If a batch fails it is rolled back and retried row by row, each row in its own transaction, so a failed insert keeps the old row. Every conflict column must be present and non-null. Deletes can still fail or cascade through foreign keys. |
| `insert` | Plain `INSERT`; duplicates fail those rows. |

`ignore` and `update` need a unique constraint on the conflict columns. Rows
load in batches of `--batch-size`; a failed batch is retried row by row, and
rows that still fail count as failed. Each batch commits separately, so there is
no whole-run rollback. Rows in a batch may have different columns: a column a
row lacks gets the database default, and `update` changes only the columns that
row has.

### Chunking and incremental extraction

Rows are read `--chunk-size` at a time. Keyset pagination (`WHERE key > last`)
is the default, used when the order is the primary key ascending
(`extract_order_by` unset, `[key]` or `[key ASC]`). Any other `extract_order_by`
(or no `primary_key`) uses `LIMIT/OFFSET` with the primary key as a tie-breaker.
These pages are counted by position, so **the source should not change during
the run**: rows inserted or deleted meanwhile can shift later pages. Incremental
reads (below) do not have this problem.

With `incremental.enabled: true` and a column, the run is safe against a changing
source (0.1.0 paged with `OFFSET`, which could skip rows):

- The highest non-null value of the column is read first and fixed as the **upper
  limit** of the run. With a primary key, rows are read by `(column, key)` up to
  that limit, each page starting after the last row of the previous one, so a row
  that changes during the run is never skipped (it can be read twice). Rows above the
  limit wait for the next run. `extract_order_by` is ignored. The key must be in
  `extract_columns` and never NULL.
- Rows where the column is NULL are read after that, by key. The limit becomes the
  checkpoint only after the whole table finishes with no load failures (or rows
  rejected for a missing parent). It never moves backwards.
- The next run reads `column >= saved value`. Rows equal to the saved value are read
  again, and those already handled are recognised by their **saved source keys**
  and left out, so a late row with the same value is still loaded.
- With `update` or `replace` such rows are loaded again, since they may have
  changed, but only when that is safe: the mapped row has its destination key or all
  its conflict columns, or a saved ID mapping says which row it became. Otherwise
  it is skipped with a warning and counts as handled.
- NULL rows are checked on every run: new ones are loaded, known ones are left out
  (`ignore`, `insert`) or loaded again (`update`, `replace`).
- Keys are saved only for rows in the destination, so a row rejected by
  validation at the saved value is tried again.

**Strategies.** Use `update` (or `replace`) when source rows change. `ignore` keeps
the old destination row; a plain `insert` adds a copy or fails, so use it only for
rows that never change.

**Without a primary key** no keys are saved.
Pages never end inside a group of equal values, so one can exceed `--chunk-size`.
Rows at the saved value and NULL rows (read by `OFFSET`) are read on every run and
loaded again only when safe; with `insert` never, so a late row is missed.

**State files.** `migration_state.json` holds, per table, the saved value, the keys
of the rows at that value and of the NULL rows already loaded (that list only
grows). State from 0.1.0 has a value but no keys: rows at the saved value are read
again as above. A new incremental column discards the checkpoint, a new primary
key the saved keys.

**Remaining limits:** a change committed late with a value at or below the limit
after that part was read; a value moved backwards below the checkpoint; a NULL row
that later gets a value below the checkpoint; a row rejected by validation below
the checkpoint (not retried); deleted rows (not removed from the destination); a
changed `extract_filters` or `where_clause` (not noticed). Use a number, text,
date, timestamp or UUID column.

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
conflict_strategy: ignore      # ignore | update | replace | insert
conflict_columns: [code]
data:
  - {code: pending, label: Pending}
  - {code: shipped, label: Shipped}
```

Run: `easy-etl-pg --config-dir connections --seed-dir seeds --seed --seed-files order_statuses.yaml`.
Rows may have different keys; `update` changes only the columns a row has.
`conflict_strategy` and `conflict_columns` in the file override
`--seed-strategy` and `--seed-columns`. Without `--seed-files`, every `*.yaml`
in the seed dir loads; a missing seed dir or no seed files is an error. `replace`
deletes matching rows first (see above). Every file is checked before the first
write, so a bad file cannot leave a half-seeded database. With `--dry-run` the
files are checked and nothing is written. The summary counts newly written rows;
rows that already exist under `ignore` are not counted.

## Resume

Progress is kept in `<state-dir>/migration_state.json`. `--resume` runs every
selected table that is not marked completed, in dependency order. A table with
rows that failed to load is not marked completed; rows rejected by validation
do not prevent completion; rows rejected because their parent is missing do. An
interrupted table restarts from its beginning (or from its saved incremental
value), so use `ignore` or `update`.

A real run without `--resume` first clears the completed marks of the selected
tables, but keeps incremental values and ID mappings. To clear those as well,
delete the state dir or use a new `--state-dir`.

## CLI reference

`easy-etl-pg [options]`, or `python -m easy_etl_pg [options]`.

| Flag | Default | Description |
|---|---|---|
| `-h`, `--help` | | Show help and exit. |
| `--version` | | Print the version and exit. |
| `--tables T [T ...]` | all | Migrate only these **source** table names, in dependency order. A name with no schema is an error. |
| `--resume` | off | Skip tables already completed in the state file. |
| `--dry-run` | off | Read, map, validate and resolve, but load nothing and save no state. |
| `--strict` | off | Fail the table at the first chunk containing validation errors. |
| `--stop-on-error` | off | Stop the run after the first chunk with errors. |
| `--batch-size N` | 1000 | Rows per load batch (positive integer). |
| `--chunk-size N` | 10000 | Rows per source read (positive integer). |
| `--validate-config` | off | Load schemas, check order and every setting under Config checks, test both connections, exit. |
| `--seed` | off | Run seed files instead of a migration. |
| `--seed-files F [F ...]` | all | Seed file names inside the seed dir. Needs `--seed`. |
| `--seed-strategy S` | `ignore` | `ignore`, `update` or `replace`; a value in the seed file wins. |
| `--seed-columns C [C ...]` | `id` | Conflict columns; a value in the seed file wins. |
| `--reset-sequences FILE` | | Reset sequences for the tables listed in FILE (one per line, `#` comments). |
| `--config-dir DIR` | `config` | Holds `source.yaml` and `destination.yaml`. |
| `--schema-dir DIR` | `schemas` | Holds schema files. |
| `--log-dir DIR` | `logs` | Log output. |
| `--state-dir DIR` | `state` | Resume state and ID mappings. |
| `--seed-dir DIR` | `seeds` | Holds seed files. |
| `--transformer-modules M [M ...]` | | Extra modules or `.py` files, loaded after the built-ins. |

`--reset-sequences` runs alone and writes to the destination. These
combinations are usage errors (exit code 2): `--reset-sequences` with
`--dry-run`, `--seed`, `--validate-config` or `--tables`; `--seed` with
`--validate-config` or `--tables`; `--seed-files` without `--seed`. For each
table it uses the `id` column, or else the single-column primary key, and finds the sequence only through the PostgreSQL catalog
(`pg_get_serial_sequence`, then the sequence used by the column default), never
by name. It only moves a sequence forward, to the column's maximum plus one. If a
lookup fails or is ambiguous the table is reported as failed and left unchanged
(exit code 1). It prints each table and new value. The table list file is trusted input.

**What `--dry-run` does.** It connects to both databases, reads the source
(including catalog queries for column types), then maps, validates and looks up
relations. It never calls the loader and writes nothing to the destination,
the state file or the ID mappings, and a missing parent is only a warning. It
**does** write to the log dir: log files, rejected-row logs and a summary file.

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

`Mapper.check_schema(schema)` and `Validator.check_schema(schema)` run the
config checks without data and raise `ValueError`. A second `run_migration` on
the same runner starts clean (unique-value memory, stats, log files). Stats
include `total_rows_skipped` and `total_rows_failed`. Importing the package
opens no connections and creates no files; creating a `MigrationRunner` creates
the log directory and log files immediately.

## Logs, state and exit codes

Log dir: `migration.log` and `errors.log` (rotating), `data_<run>.log`,
`error_details_<run>.log` and `validation_errors_<run>.log` (JSON lines), and
`summary_<run>.json`; `<run>` is `migration_YYYYMMDD_HHMMSS`, with a `_2`
suffix (then `_3`) when two runs in one log dir start in the same second.
Progress and validator warnings also go to the console. State dir: `migration_state.json`
(completed tables, row counts, incremental values) and `id_mappings.json`
(source key to destination key, plus an `id_mappings.json.journal` while a
table with database-generated keys is loading).

**Treat the log and state dirs as sensitive.** Validator messages quote the
offending value (for example `invalid email format: <value>`), so
`validation_errors_*.log` and the console output can contain row data, and
`error_details_*.log` may hold exception text. State holds key and incremental
values. Do not commit these files or attach them to bug reports unredacted.
Database error text is reduced to the exception class and driver message.

Exit codes: `0` success; `1` an error, a failed table, rows that could not be
loaded, seed failures, a failed `--validate-config`, or failed sequence resets;
`2` command-line usage error; `130` Ctrl+C. "Rows that could not be loaded"
includes rows rejected because their parent is missing. Rows rejected by
validation do not make the exit code non-zero unless `--strict` is set.

State and ID mapping files are written atomically. A damaged file (unreadable,
not valid JSON, wrong structure) stops the run before anything is written and
is never changed: restore a backup, or move it away to start over.

## Safety and limitations

- **Back up the destination, and run `--dry-run` before every real run.**
- Schema, seed and table-list files are **trusted input**: table names, column
  names, `where_clause`, filter keys and conflict columns go into SQL text
  (only values are bound parameters). Never build them from user input.
- `--transformer-modules` imports and runs Python code with your privileges.
- No cross-table or whole-run transaction; a failure can leave partial data.
  Design for re-runs.
- Rows with a missing parent are rejected by default; `on_missing: "null"`
  loads NULL instead. Check the counts either way.
- A lost connection stops the whole run (exit code 1) instead of failing row
  after row. An unreachable host fails after `connect_timeout` (default 10 seconds)
  for each address it has.
- PostgreSQL only, through psycopg 3. DDL is never created or altered.
- Most tests use fakes and SQLite; only a few integration tests need a live
  PostgreSQL server. Try your migration on a disposable copy first.

## Development

From a source checkout: `pip install -e ".[dev]"`, then `pytest` and `ruff check .`.
The PostgreSQL tests (`tests/test_postgres_*.py`) are skipped unless
`EASY_ETL_PG_TEST_HOST` is set (they also need `EASY_ETL_PG_TEST_DB`, `EASY_ETL_PG_TEST_USER` and
`EASY_ETL_PG_TEST_PASSWORD`; `EASY_ETL_PG_TEST_PORT` is optional). Use a
disposable database: the tests create and drop their own schema.

## Authors

- [ItsM0rty](https://github.com/ItsM0rty)
- [Ojash Adhikari](https://github.com/Ojash-Adhikari)

## License

Copyright 2026 ItsM0rty and Ojash Adhikari. Licensed under the
[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0). See the
`LICENSE` and `NOTICE` files.
