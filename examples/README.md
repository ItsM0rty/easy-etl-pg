# easy-etl-pg examples

A small users/orders migration: `users` loads into `customers`, and `orders`
(which depends on `users` through a foreign key) loads into `orders`.

| Path | What it shows |
|---|---|
| `connections/source.yaml`, `connections/destination.yaml` | Connections from environment variables only, with an optional `connect_timeout`. |
| `schemas/users.yaml` | Mappings, built-in and custom transforms, constant, default, upsert, validation. |
| `schemas/orders.yaml` | `depends_on`, `relations` with `on_missing`, enum, condition, filters, validation. |
| `seeds/order_statuses.yaml` | Reference data for `--seed`. |
| `custom_transformers.py` | Two custom transformers (one- and four-argument forms). |

The folders are deliberately not called `config` or `logs`.

## Run it

These files describe tables that must already exist. Back up the destination
database first, and use throwaway databases for a first try. Set the
`SOURCE_DB_NAME`, `SOURCE_DB_USER`, `SOURCE_DB_PASSWORD`, `DEST_DB_NAME`,
`DEST_DB_USER` and `DEST_DB_PASSWORD` environment variables (optional:
`*_HOST`, `*_PORT`, `*_CONNECT_TIMEOUT` in seconds), then run from the directory that contains `examples`:

```bash
easy-etl-pg --config-dir examples/connections --schema-dir examples/schemas --seed-dir examples/seeds --log-dir run_logs --state-dir run_state --transformer-modules examples/custom_transformers.py --dry-run
```

Drop `--dry-run` for the real run. To load the seed data instead:

```bash
easy-etl-pg --config-dir examples/connections --seed-dir examples/seeds --log-dir run_logs --state-dir run_state --seed
```

Source tables expected: `users(user_id, email_address, full_name, country_code,
is_banned)` and `orders(order_id, user_id, status_code, total, created_at,
is_deleted)`. Destination tables: `customers(id, email, name, country,
is_active, account_type)`, `orders(id, customer_id, status, total_amount,
is_large_order, created_at)` and `order_statuses(code, label)`, with a unique
key on each conflict column.

`run_logs` and `run_state` can contain row values: keep them out of version control.
