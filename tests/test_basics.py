"""Import safety, CLI, configuration and credential handling."""

import logging
import os
import re
import subprocess
import sys

import pytest
import yaml
from conftest import FakeConnections, SqliteDB
from sqlalchemy import exc as sa_exc

import easy_etl_pg
from easy_etl_pg import cli
from easy_etl_pg.database.base import describe_error
from easy_etl_pg.database.connection_manager import (
    ConfigError,
    ConnectionManager,
    expand_env,
)
from easy_etl_pg.database.postgres import PostgresDatabase, build_url

PUBLIC = [
    "MigrationRunner", "ConnectionManager", "PostgresDatabase", "SchemaLoader",
    "Extractor", "Mapper", "Validator", "RelationResolver", "Loader", "Seeder",
    "SequenceResetter", "MigrationLogger", "IDMapper", "MigrationState",
]


def test_import_has_no_side_effects(tmp_path):
    code = (
        "import os, socket\n"
        "def boom(*a, **k): raise AssertionError('network used at import')\n"
        "socket.socket.connect = boom\n"
        "import easy_etl_pg, easy_etl_pg.cli, easy_etl_pg.__main__\n"
        "print(sorted(os.listdir('.')))\n"
    )
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(p for p in sys.path if p))
    out = subprocess.run(
        [sys.executable, "-c", code], cwd=tmp_path, env=env,
        capture_output=True, text=True, check=True,
    )
    assert out.stdout.strip() == "[]"
    assert not list(tmp_path.iterdir())


def test_public_api_and_version():
    assert re.fullmatch(r"\d+\.\d+\.\d+", easy_etl_pg.__version__)
    for name in PUBLIC:
        assert name in easy_etl_pg.__all__
        assert getattr(easy_etl_pg, name) is not None


def test_cli_help_and_version_do_not_connect(monkeypatch, capsys):
    def boom(*a, **k):
        raise AssertionError("must not connect")

    monkeypatch.setattr(cli.ConnectionManager, "connect", boom)
    assert cli.main(["--version"]) == 0
    assert easy_etl_pg.__version__ in capsys.readouterr().out
    assert cli.main(["--help"]) == 0
    out = capsys.readouterr().out
    for flag in ("--tables", "--resume", "--dry-run", "--strict", "--stop-on-error",
                 "--batch-size", "--chunk-size", "--validate-config", "--seed",
                 "--seed-files", "--seed-strategy", "--seed-columns",
                 "--reset-sequences", "--schema-dir", "--config-dir", "--log-dir",
                 "--state-dir", "--version"):
        assert flag in out
    assert "--update-" not in out and "--csv" not in out and "--preview" not in out


def test_cli_bad_usage_returns_nonzero(capsys):
    assert cli.main(["--batch-size", "0"]) != 0
    assert cli.main(["--seed-strategy", "bogus"]) != 0


def test_cli_failure_exit_code_and_no_password_leak(tmp_path, capsys, monkeypatch):
    cfg = tmp_path / "cfg"
    cfg.mkdir()
    db = {"database": {"host": "h", "port": 1, "name": "n", "username": "u",
                       "password": "${TEST_PW_MISSING}"}}
    for f in ("source.yaml", "destination.yaml"):
        (cfg / f).write_text(yaml.safe_dump(db))
    monkeypatch.delenv("TEST_PW_MISSING", raising=False)
    code = cli.main(["--config-dir", str(cfg)])
    err = capsys.readouterr().err
    assert code == 1
    assert "TEST_PW_MISSING" in err and "Error" in err

    assert cli.main(["--config-dir", str(tmp_path / "nope")]) == 1
    assert "Error" in capsys.readouterr().err


def test_cli_connection_failure_hides_secret(tmp_path, capsys):
    secret = "S3cr3t!pw"
    cfg = tmp_path / "cfg"
    cfg.mkdir()
    db = {"database": {"host": "127.0.0.1", "port": 1, "name": "n", "username": "u",
                       "password": secret}}
    for f in ("source.yaml", "destination.yaml"):
        (cfg / f).write_text(yaml.safe_dump(db))
    # Engines are lazy; validate-config performs the first real query and fails.
    code = cli.main(["--config-dir", str(cfg), "--validate-config",
                     "--schema-dir", str(tmp_path / "s"), "--log-dir", str(tmp_path / "l"),
                     "--state-dir", str(tmp_path / "st")])
    captured = capsys.readouterr()
    assert code == 1
    assert secret not in captured.out + captured.err


def test_cli_return_code_follows_runner(tmp_path, monkeypatch, make_db, capsys):
    src, dst = make_db("src"), make_db("dst")
    src.execute("CREATE TABLE users (user_id INTEGER PRIMARY KEY, name TEXT)")
    src.execute("INSERT INTO users VALUES (1, 'a')")
    dst.execute("CREATE TABLE app_users (id INTEGER PRIMARY KEY, name TEXT)")
    schemas = tmp_path / "schemas"
    schemas.mkdir()
    (schemas / "users.yaml").write_text(yaml.safe_dump({
        "source_table": "users", "destination_table": "app_users", "primary_key": "user_id",
        "mappings": [{"source_field": "user_id", "destination_field": "id"},
                     {"source_field": "name", "destination_field": "name"}],
    }))

    class CM(FakeConnections):
        def __init__(self, config_dir="config"):
            super().__init__(src, dst)

    monkeypatch.setattr(cli, "ConnectionManager", CM)
    args = ["--schema-dir", str(schemas), "--log-dir", str(tmp_path / "logs"),
            "--state-dir", str(tmp_path / "state")]
    assert cli.main(args + ["--dry-run"]) == 0
    assert dst.count("app_users") == 0
    assert cli.main(args) == 0
    assert dst.count("app_users") == 1
    assert "Total rows inserted: 1" in capsys.readouterr().out

    # a table whose destination does not exist fails the run
    dst.execute("DROP TABLE app_users")
    assert cli.main(args + ["--state-dir", str(tmp_path / "st2")]) == 1


# ---- configuration ------------------------------------------------------

def test_expand_env(monkeypatch):
    monkeypatch.setenv("T_HOST", "db.local")
    monkeypatch.delenv("T_NOPE", raising=False)
    assert expand_env("${T_HOST}") == "db.local"
    assert expand_env("x-${T_HOST}:${T_NOPE:-5432}") == "x-db.local:5432"
    assert expand_env("${T_NOPE:-}") == ""
    assert expand_env({"a": ["${T_HOST}", 3, None]}) == {"a": ["db.local", 3, None]}
    assert expand_env("no vars $here") == "no vars $here"


def test_expand_env_missing_names_variable_not_value(monkeypatch):
    monkeypatch.delenv("T_MISSING_VAR", raising=False)
    with pytest.raises(ConfigError) as exc:
        expand_env({"password": "${T_MISSING_VAR}"}, source="src.yaml")
    assert "T_MISSING_VAR" in str(exc.value)
    assert "src.yaml" in str(exc.value)


def test_load_yaml_interpolates_and_validates(tmp_path, monkeypatch):
    monkeypatch.setenv("T_PW", "p@ss")
    p = tmp_path / "c.yaml"
    p.write_text("database:\n  host: h\n  password: ${T_PW}\n")
    assert ConnectionManager().load_yaml(p)["database"]["password"] == "p@ss"
    bad = tmp_path / "bad.yaml"
    bad.write_text("- just\n- a list\n")
    with pytest.raises(ConfigError):
        ConnectionManager().load_yaml(bad)


def test_unsafe_yaml_is_rejected(tmp_path):
    p = tmp_path / "evil.yaml"
    p.write_text("database: !!python/object/apply:os.system ['echo hi']\n")
    with pytest.raises(yaml.YAMLError):
        ConnectionManager().load_yaml(p)


def test_connect_uses_config_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("T_USER", "me")
    for f in ("source.yaml", "destination.yaml"):
        (tmp_path / f).write_text(
            "database:\n  host: localhost\n  port: '5432'\n  name: d\n"
            "  username: ${T_USER}\n  password: pw\n")
    cm = ConnectionManager(config_dir=str(tmp_path))
    cm.connect()  # lazy engines: no server needed
    assert cm.source.engine.url.username == "me"
    assert cm.destination.engine.url.port == 5432
    cm.close()
    assert cm.source.engine is None


# ---- credentials --------------------------------------------------------

NASTY = "p@ss:w/o rd#?%&=+"


def test_url_with_special_characters_roundtrips():
    url = build_url({"host": "h", "port": 5432, "name": "d", "username": "us@er", "password": NASTY})
    assert url.password == NASTY and url.username == "us@er"
    assert NASTY not in url.render_as_string(hide_password=True)
    # the rendered full URL parses back to the same credentials
    from sqlalchemy.engine import make_url
    assert make_url(url.render_as_string(hide_password=False)).password == NASTY


def test_missing_config_key_is_reported():
    with pytest.raises(ValueError, match="password"):
        build_url({"host": "h", "name": "d", "username": "u"})


def test_password_not_logged_on_connect(caplog):
    db = PostgresDatabase({"host": "h", "port": 5432, "name": "d", "username": "u", "password": NASTY})
    with caplog.at_level(logging.DEBUG):
        db.connect()
    db.close()
    assert "Connecting to" in caplog.text
    assert NASTY not in caplog.text
    assert "p%40ss" not in caplog.text


def test_failed_bulk_insert_does_not_log_row_values(caplog, tmp_path):
    db = SqliteDB(tmp_path / "x.db")
    with caplog.at_level(logging.DEBUG), pytest.raises(sa_exc.DBAPIError):
        db.bulk_insert("missing_table", [{"id": 1, "note": "ROWSECRET-123"}])
    assert "ROWSECRET-123" not in caplog.text
    assert "Bulk insert into missing_table failed" in caplog.text


def test_describe_error_hides_driver_detail():
    class Diag:
        message_primary = "duplicate key value violates unique constraint"

    class Orig(Exception):
        diag = Diag()

    class Wrapper(Exception):
        orig = Orig("DETAIL: Key (email)=(secret@example.com) already exists.")

    text = describe_error(Wrapper("x"))
    assert "secret@example.com" not in text
    assert "duplicate key" in text


def test_real_engine_hides_statement_parameters():
    real = PostgresDatabase({"host": "h", "name": "d", "username": "u", "password": "p"})
    real.connect()
    try:
        assert real.engine.hide_parameters is True
    finally:
        real.close()
