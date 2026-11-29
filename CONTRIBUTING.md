# Contributing

## Development setup

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
```

## Tests and lint

```bash
pytest
ruff check .
```

## Never commit sensitive material

Client data, credentials, connection strings, logs, and run state must never be committed
or included in tests, examples, issues, or pull requests. Keep them in the git-ignored
`private/`, `env/`, `logs/`, `state/` and `config/*.yaml` locations (or `.env` files).
Use synthetic data in tests and examples.
