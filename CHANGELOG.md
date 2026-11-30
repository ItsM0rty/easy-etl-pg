# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.0] - 2026-11-30

This version fixes bugs that could leave wrong or missing data in the destination.
Read **Upgrading from 0.1.0** first.

### Upgrading from 0.1.0

**1. Check data that 0.1.0 already migrated**, even if the run reported success.

**Look for missing data.** Compare the rows and values in the source and destination:
- **incremental loads could skip rows for good** (the most serious bug). 0.1.0 paged
  with `OFFSET`, so if rows changed while a run was going, later pages shifted and
  rows were skipped, and the saved checkpoint then moved past them, so no later run
  read them. Compare every table that uses `incremental`;
- a custom `extract_order_by` could skip rows, and so could a date or time primary key;
- a list in `extract_filters` that included null skipped the rows where the column is null;
- `type: number` rejected valid `numeric` values, and those rows were not loaded, but
  the exit code was still 0 unless `--strict` was set;
- rows with different columns in one batch (possible with `include_null: false`)
  could lose values;
- foreign keys with no saved parent mapping were set to NULL.

**Look for wrong links.** 0.1.0 could also save wrong ID mappings
(source key to destination key) in `id_mappings.json`:
- when some rows of a batch failed to load, the mappings were taken from the first
  rows of the batch, not from the rows that loaded;
- with `conflict_strategy: ignore` and `conflict_columns` other than the destination
  key, a skipped row was mapped to its own key, not to the existing row that
  caused the skip.

Installing 0.2.0 does not repair mappings that are already saved, or child rows that
were loaded with them. Check the parent links (foreign keys) in the migrated data.
For new migrations:
- back up the destination first;
- use a new `--state-dir`, so the old mappings are not reused, and reload every
  parent table before its children;
- note that a new state dir also resets progress and incremental checkpoints, so
  everything is read again (this is also how to recover rows that an incremental
  load skipped). Use `ignore` or `update` with `conflict_columns` that
  match real unique columns, or the reload will create duplicates;
- `ignore` skips rows that already exist, so it does **not** correct a wrong link in
  an existing row. Use `update`, or repair those rows by hand.

**2. Configurations that may now stop with an error.** Except where noted, these are
checked before any row is read or loaded, and the error says what to fix.

| What | How to fix it |
|---|---|
| `conflict_strategy` that is not `ignore`, `update`, `replace` or `insert` (0.1.0 treated it as a plain insert) | Use one of the four names; `insert` is the plain insert. |
| `validation` that is not a mapping of field to a mapping of rules, such as `required: [id, email]` (0.1.0 validated nothing) | Write one entry per field: `id: {required: true}`. |
| An unknown validation rule name (0.1.0 only logged a warning), a bad regex, an unknown `type` or `format` name, or an invalid rule setting | Correct the name or setting. For other formats use `pattern` or a regex in `format`. |
| An unknown `transform` or `format` name in a mapping, or a wrongly typed option such as `max_length` | Correct the name; custom transformers must be loaded with `--transformer-modules`. |
| `enum` keys that mix booleans with other keys, or a null key | Quote the keys: `"yes": ...`. An enum whose keys are all booleans still starts, and fails at run time if it meets text, after some rows may have loaded: quote `"yes"`/`"no"` for text columns. |
| `condition` with a misspelled key, an unknown operator, or `in`/`not_in` without a list | Fix the condition. |
| `relations` with a missing or unknown key, or an `on_missing` that is not `reject`, `error` or `"null"` | Fix the entry; write `"null"` in quotes. |
| `depends_on` that is neither a table name nor a list of names | Use a name or a list. |
| Two schema files with the same `source_table` | Keep one file per source table. |
| `--tables` with a name that has no schema, or a schema directory with no schemas | Fix the name or the directory. |
| A seed file that is not valid, a missing seed directory, or no seed files | Fix the file; every file is checked before the first write. |
| A non-text `username` or `password` in a connection file (`12345`, `0123`, `yes`) | Put the value in quotes. |
| `incremental.lookback` (0.1.0 ignored it without a word; it is not supported) | Remove it. |
| A `connect_timeout` in a connection file that is not a whole number of at least 1 | Use whole seconds, 1 or more. |
| A table or column name that matches two real names (`userid` and `UserID`), or two spellings of one column in a row (found when the table is first used, before it writes) | Quote the one you mean inside the YAML text: `'"UserID"'`; use one spelling. |
| A damaged `migration_state.json` or `id_mappings.json` (0.1.0 started again from empty) | Restore a backup, or move the file away to start over. It is never changed. |
| A `--batch-size` or `--chunk-size` below 1 in the Python API; combining `--validate-config` with `--seed` or `--reset-sequences`, `--seed` with `--reset-sequences`, `--seed-files` without `--seed`, or `--tables` with `--seed` or `--reset-sequences` | Pass a positive size; drop the conflicting flag (exit code 2). |

**3. Behaviour changes.**
- **Rows with a missing parent are rejected.** In 0.1.0 a foreign key without a saved
  parent mapping silently became NULL. Now the default `on_missing: reject` does not
  load the row, counts it as an error and a failed row, leaves the table not
  completed and makes the exit code 1. To keep the old result set
  `on_missing: "null"` on the relation (counted as a warning). A NULL source value
  stays NULL either way.
- **Dates are day first.** `02/01/2020` is now 2 January (0.1.0 read it as 1 February
  in the timestamp transformers). `01/13/2020` and two-digit years are now invalid.
  `to_timestamp` keeps a UTC offset and fractional seconds; 0.1.0 dropped them. The
  `*_or_null` transformers return NULL for invalid input; `to_date` and
  `to_timestamp` now raise an error for text that is not a valid date (see the README).
  Epoch numbers are read in the computer's local time zone, as before.
- **Counts and exit codes.** With `ignore`, rows skipped because they already exist
  are counted as skipped (`total_rows_skipped`), no longer as inserted. Rows rejected
  for a missing parent make the exit code 1 and stop a table from being marked
  completed (so `--resume` runs it again, and an incremental checkpoint does not move).
  Rows rejected by validation still do not.
- **Seeding.** `--dry-run` now reads and checks the seed files instead of only
  listing them, and seed rows skipped by `ignore` are no longer counted as inserted.
- **Incremental loads** read by `(column, key)` up to an upper limit fixed at the start
  of the run, and read `column >= saved value` (0.1.0: `>`). Rows at the saved value
  are recognised by saved source keys, and NULL rows are checked on every run (0.1.0
  read them only while no value was saved). `extract_order_by` no longer affects them.
  Use `update` or `replace` when source rows change: `ignore` keeps the old
  destination row, and a plain `insert` fails or adds a copy for a changed row.
  State from 0.1.0 keeps working (see the README, Chunking and incremental extraction).
- **Custom `extract_order_by`** (without `incremental`) now pages with `LIMIT/OFFSET`
  and the primary key as a tie-breaker (keyset paging is used only for the primary
  key in ascending order). The source should not change during such a run.
- **Generated destination IDs.** On a rerun, `ignore` and `update` look up existing
  rows by the saved mapping and lock them, so the database user now needs `UPDATE`
  permission on the table, even with `ignore`. Without it those rows fail and
  nothing is inserted. Use a new `--state-dir` when the destination is cleared,
  replaced or restored.
- **Connection timeout.** Opening a connection now stops after `connect_timeout`
  (default 10 seconds; 0.1.0 had no limit) for each address of a host.
- **`invert_boolean`** returns NULL for a value it does not recognise.
- **Stricter formats.** Built-in `format` rules (`email`, `phone`, `url`, `uuid`, and
  the others) must match the whole value, where 0.1.0 accepted a matching prefix.
  Dates and times must be real, with offsets in range, and digits must be ASCII.

### Fixed

- **Incremental loads skipped rows** that changed during a run (`OFFSET` paging), and
  the checkpoint moved past them. Pages are now read by `(column, key)` up to an upper
  limit fixed at the start. Rows equal to the saved value and rows with a NULL value
  that arrive later are loaded, once (they were missed). Without a primary key, pages
  never split a group of equal values. Remaining limits are listed in the README: a
  change committed late below the limit, a value moved backwards, a NULL row that
  later gets a value below the checkpoint, and rows rejected below the checkpoint.
- Keys that the database generates were not found with the default `conflict_columns`,
  so child rows were rejected (or got NULL). They are now read with
  `INSERT ... RETURNING`; reruns of `ignore` and `update` use the saved mapping and add
  no copies, and mappings are saved after every batch (a crash can repeat at most one
  batch). A trigger that changes the key of a row that already has one is not seen.
- Table and column names with capital letters, reserved words or spaces failed or were
  misread. Both the lower-case and the exact spelling are now tried, and a name that
  matches two real ones is an error.
- Wrong ID mappings after failed rows, and after `ignore` with conflict columns other
  than the destination key (see above). The loader now reports the destination key
  of each row, and only rows that are really in the destination are mapped.
- Foreign keys whose parent was missing became NULL without an error (now handled by
  `on_missing`).
- Custom `extract_order_by` with keyset paging could skip or repeat rows.
- Paging by a date or time key could skip rows, for example when the clocks change.
- `extract_filters` could return the wrong rows: null inside a list never matched, an
  empty list was an SQL error, and some parameter names could overwrite each other.
- Column types were not found for a `source_table` that includes its schema, such as
  `public.users`.
- If a parent's rows failed to load, its child table could still be marked completed,
  so `--resume` never repaired the links.
- A damaged state or ID mapping file was silently replaced by an empty one, and the
  ID mapping file was not written atomically. Both are now written atomically and a
  damaged file stops the run untouched.
- A second `run_migration` on the same `MigrationRunner` reused the first run's
  unique-value memory (valid rows could be rejected as duplicates), statistics and
  closed log files.
- `dict` values could not be written to `json`/`jsonb` columns, and lists were sent
  as PostgreSQL arrays. A JSON `null` now
  loads as SQL NULL, long decimals keep all their digits, and a top-level JSON string
  stays a string through transforms and loads as plain text into a text column
  (`"123"` is no longer turned into the number 123). An ordinary string written to a
  JSON column is still read as serialised JSON, and the original formatting is not kept.
- A batch used the columns of its first row for every row. Rows with different
  columns now keep their own values, and a column a row lacks gets the database default.
- A lost connection made the loader retry every remaining row one by one. It now
  stops the whole run (migration or seeding) at once.
- `unique` recorded a value even when the row failed another rule, so a rejected row
  could block a valid later row.
- `type: number`, `min`, `max` and `range` rejected or skipped `Decimal` values from
  `numeric` columns.
- A dotted `source_field` such as `address.city` always gave the default, never the
  nested value. It now reads nested dicts.
- `invert_boolean` treated any non-empty text, such as `"false"`, as true.
- `to_date` let any text of 10 or more characters through unchanged.
- `--tables` with an unknown name ran nothing for it without an error.
- The source pool stayed open when the destination could not connect.
- The summary file showed 0 rows read and transformed, and no start times.
- `concat` wrote the word `None` for empty values, and comparing an empty value in a
  `condition` failed the whole table.
- An error while saving state could hide the original error.
- `get_count` returned 0 when the query failed. It now raises the error.

### Added

- `connect_timeout` in the source and destination files (optional, whole seconds,
  default 10, minimum 1, `${VAR}` allowed; once per address when a host has several).
- Saved source keys for incremental loads (in `migration_state.json`) and an
  `id_mappings.json.journal` file while generated keys are loaded.
- `relations[].on_missing`: `reject` (default), `error` or `"null"`, with tables that
  link to themselves (rows wait for their parent; cycles are broken by `on_missing`)
  and a `relation_warnings` count per table.
- Configuration checks before any data is read, also in `--validate-config`, plus
  `Mapper.check_schema` and `Validator.check_schema`.
- The `insert` load strategy by name, and the `skipped` count in loader and run results.
- `Loader.load_batch` returns `destination_ids` (one per row, `None` where unknown).
- JSON values for `json`/`jsonb` columns and arrays of them.
- A single string for `depends_on`.
- `None` inside an `extract_filters` list matches NULL; an empty list matches nothing.
- Log files get a `_2` suffix when two runs in one log directory start in the same second.

### Changed

- Incremental reads are keyset reads with a fixed upper limit (see Fixed).
- Keyset paging reads date and time keys exactly.
- Date and timestamp parsing is shared by all date transformers and accepts English
  month names.
