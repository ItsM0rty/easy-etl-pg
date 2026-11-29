# Releasing easy-etl-pg

Maintainer notes. Uploaded versions can never be re-uploaded or replaced on PyPI/TestPyPI;
a mistake means a new version number.

## One-time setup

On both https://pypi.org and https://test.pypi.org, add a **pending Trusted Publisher**
(Account settings > Publishing):

| Field | Value |
|---|---|
| PyPI project name | `easy-etl-pg` |
| Owner / repository | `ItsM0rty` / `easy-etl-pg` |
| Workflow name | `publish.yml` |
| Environment name | `pypi` (PyPI) / `testpypi` (TestPyPI) |

In the GitHub repository settings, create the environments `pypi` and `testpypi`
(consider required reviewers on `pypi`). No tokens are stored anywhere.

## Cut a release

1. Set `__version__` in `src/easy_etl_pg/__init__.py` (the only place the version lives).
2. Move the `CHANGELOG.md` entries under a dated `## [X.Y.Z] - YYYY-MM-DD` heading.
3. Commit and merge to `main` with CI green.

## Check locally

```bash
pip install -e ".[dev]"
rm -rf dist
python -m build
twine check --strict dist/*
python scripts/check_dist.py dist
```

Also inspect the contents by eye; nothing from `private/`, `env/`, logs, or config may appear:

```bash
tar tzf dist/*.tar.gz
python -m zipfile -l dist/*.whl
```

## TestPyPI

GitHub > Actions > Publish > Run workflow (manual dispatch). This publishes to TestPyPI only.

## Production

Create a GitHub Release with tag `vX.Y.Z` (matching `__version__`) and publish it. The
workflow refuses to continue if the tag differs from `v<package version>`.

## Manual fallback (no Trusted Publishing)

Build and check as above, then:

```bash
twine upload dist/*
```

Use username `__token__` and paste an API token at the prompt. Never save the token in the
repository, a `.pypirc` inside it, or shell history.
