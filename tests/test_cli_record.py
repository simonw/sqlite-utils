import os
import pathlib
import shutil
import sys
import textwrap

import pytest
from click.testing import CliRunner

from sqlite_utils import Database, cli
from sqlite_utils.db import DescIndex
from sqlite_utils.migrations import _schema_snapshot
from sqlite_utils.recording import Call, UnrecordableValue, render_value


@pytest.fixture
def runner():
    return CliRunner()


@pytest.fixture
def fixture_db(tmp_path):
    path = tmp_path / "fixture.db"
    db = Database(path)
    db.table("authors").insert_all([{"id": 1, "name": "Ann"}], pk="id")
    db.table("creatures").insert_all(
        [
            {"id": 1, "name": "Cleo", "species": "dog", "age": 5},
            {"id": 2, "name": "Pancakes", "species": "cat", "age": 3},
        ],
        pk="id",
    )
    db.close()
    return path


def _snapshot(path):
    db = Database(path)
    try:
        rows = {
            table: sorted(db.execute(f'select * from "{table}"').fetchall(), key=repr)
            for table in db.table_names()
            if not table.startswith(("sqlite_", "_sqlite_migrations"))
        }
        return _schema_snapshot(db), rows
    finally:
        db.close()


EQUIVALENCE_CASES = [
    ["create-table", "{db}", "dogs", "id", "integer", "name", "text", "--pk", "id"],
    [
        "create-table",
        "{db}",
        "books",
        "id",
        "integer",
        "title",
        "text",
        "author_id",
        "integer",
        "score",
        "float",
        "--pk",
        "id",
        "--not-null",
        "title",
        "--default",
        "score",
        "1.5",
        "--fk",
        "author_id",
        "authors",
        "id",
        "--strict",
    ],
    [
        "create-table",
        "{db}",
        "pairs",
        "a",
        "text",
        "b",
        "text",
        "--pk",
        "a",
        "--pk",
        "b",
    ],
    ["create-table", "{db}", "creatures", "id", "integer", "--ignore"],
    ["create-table", "{db}", "creatures", "id", "integer", "x", "text", "--replace"],
    [
        "create-table",
        "{db}",
        "creatures",
        "id",
        "integer",
        "name",
        "text",
        "--transform",
    ],
    ["add-column", "{db}", "creatures", "weight", "float"],
    ["add-column", "{db}", "creatures", "untyped"],
    ["add-column", "{db}", "creatures", "author_id", "integer", "--fk", "authors"],
    [
        "add-column",
        "{db}",
        "creatures",
        "author_ref",
        "integer",
        "--fk",
        "authors",
        "--fk-col",
        "id",
    ],
    [
        "add-column",
        "{db}",
        "creatures",
        "status",
        "text",
        "--not-null-default",
        "alive",
    ],
    ["add-column", "{db}", "creatures", "name", "text", "--ignore"],
    # Column names are case-insensitive
    ["add-column", "{db}", "creatures", "Name", "text", "--ignore"],
    ["add-column", "{db}", "creatures", "nickname", "text", "--ignore"],
    ["transform", "{db}", "creatures", "--drop", "species", "--drop", "age"],
    [
        "transform",
        "{db}",
        "creatures",
        "--rename",
        "name",
        "title",
        "--type",
        "age",
        "text",
        "--not-null",
        "species",
        "--default",
        "species",
        "unknown",
        "--column-order",
        "species",
    ],
    ["transform", "{db}", "creatures", "--pk", "name"],
    ["transform", "{db}", "creatures", "--pk", "name", "--pk", "species"],
    ["transform", "{db}", "creatures", "--pk-none"],
    ["transform", "{db}", "creatures", "--strict"],
    [
        "transform",
        "{db}",
        "creatures",
        "--add-foreign-key",
        "age",
        "authors",
        "id",
    ],
    ["create-index", "{db}", "creatures", "name"],
    [
        "create-index",
        "{db}",
        "creatures",
        "name",
        "species",
        "--unique",
        "--name",
        "my_index",
        "--analyze",
    ],
    ["create-index", "{db}", "creatures", "--if-not-exists", "--", "-age", "name"],
    ["drop-table", "{db}", "authors"],
    ["drop-table", "{db}", "missing", "--ignore"],
]


def _record_args(args, db_path, record_path):
    args = [str(db_path) if a == "{db}" else a for a in args]
    if "--" in args:
        i = args.index("--")
        return args[:i] + ["--record-to", str(record_path)] + args[i:]
    return args + ["--record-to", str(record_path)]


@pytest.mark.parametrize(
    "args", EQUIVALENCE_CASES, ids=[" ".join(a[:1] + a[2:]) for a in EQUIVALENCE_CASES]
)
def test_record_is_equivalent_to_running(runner, fixture_db, tmp_path, args):
    # create-table --strict is ignored on older SQLite, but transform raises
    if args[0] == "transform" and "--strict" in args:
        if not Database(memory=True).supports_strict:
            pytest.skip("SQLite version does not support strict tables")
    direct = tmp_path / "direct.db"
    recorded = tmp_path / "recorded.db"
    shutil.copy(fixture_db, direct)
    shutil.copy(fixture_db, recorded)
    migrations_py = tmp_path / "migrations.py"

    result = runner.invoke(
        cli.cli,
        [str(direct) if a == "{db}" else a for a in args],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    before = recorded.read_bytes()
    result = runner.invoke(
        cli.cli, _record_args(args, recorded, migrations_py), catch_exceptions=False
    )
    assert result.exit_code == 0, result.output
    assert "@migrations(" in result.output
    # Recording never modifies the database
    assert recorded.read_bytes() == before

    result = runner.invoke(
        cli.cli, ["migrate", str(recorded), str(migrations_py)], catch_exceptions=False
    )
    assert result.exit_code == 0, result.output
    assert _snapshot(recorded) == _snapshot(direct)


def test_record_output_and_file(runner, tmp_path):
    db_path = tmp_path / "data.db"
    migrations_py = tmp_path / "project" / "migrations.py"
    migrations_py.parent.mkdir()
    result = runner.invoke(
        cli.cli,
        [
            "create-table",
            str(db_path),
            "creatures",
            "id",
            "integer",
            "name",
            "text",
            "--pk",
            "id",
            "--record-to",
            str(migrations_py),
        ],
    )
    assert result.exit_code == 0, result.output
    assert result.output == (
        f'Created migration set "project" in {migrations_py}\n'
        "\n"
        "    @migrations()\n"
        "    def create_table_creatures(db):\n"
        '        db.table("creatures").create({"id": "INTEGER", "name": "TEXT"}, pk="id")\n'
        "\n"
        f"{db_path} not found - validated against an empty database\n"
    )
    # Validation against a missing database does not create it
    assert not db_path.exists()

    result = runner.invoke(
        cli.cli,
        [
            "add-column",
            str(db_path),
            "creatures",
            "weight",
            "float",
            "--record-to",
            str(migrations_py),
        ],
    )
    assert result.exit_code == 0, result.output
    assert (
        f"{db_path} not found - validated against an empty database\n" in result.output
    )
    assert migrations_py.read_text() == textwrap.dedent("""\
        from sqlite_utils import Migrations

        migrations = Migrations("project")


        @migrations()
        def create_table_creatures(db):
            db.table("creatures").create({"id": "INTEGER", "name": "TEXT"}, pk="id")


        @migrations()
        def add_column_creatures_weight(db):
            db.table("creatures").add_column("weight", "float")
        """)
    assert not db_path.exists()


def _migrations_file(tmp_path, body=""):
    path = tmp_path / "migrations.py"
    path.write_text(
        'from sqlite_utils import Migrations\n\nmigrations = Migrations("test")\n'
        + body
    )
    return path


def test_record_failed_validation_leaves_file_untouched(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(tmp_path)
    original = migrations_py.read_text()
    before = fixture_db.read_bytes()
    result = runner.invoke(
        cli.cli,
        [
            "add-column",
            str(fixture_db),
            "missing_table",
            "weight",
            "float",
            "--record-to",
            str(migrations_py),
        ],
    )
    assert result.exit_code == 1
    assert (
        f"Error: Validation against {fixture_db} failed, {migrations_py} was not "
        "changed\nMigration 'add_column_missing_table_weight' failed"
    ) in result.output
    assert migrations_py.read_text() == original
    assert fixture_db.read_bytes() == before


def test_record_failed_validation_missing_database(runner, tmp_path):
    migrations_py = _migrations_file(tmp_path)
    db_path = tmp_path / "missing.db"
    result = runner.invoke(
        cli.cli,
        ["drop-table", str(db_path), "authors", "--record-to", str(migrations_py)],
    )
    assert result.exit_code == 1
    assert (
        f"Error: {db_path} not found - validation against an empty database "
        f"failed, {migrations_py} was not changed\n"
    ) in result.output
    assert not db_path.exists()


def test_record_validation_runs_pending_migrations_first(runner, fixture_db, tmp_path):
    # The new step depends on a pending migration that creates the table
    migrations_py = _migrations_file(
        tmp_path,
        '\n\n@migrations()\ndef create_dogs(db):\n    db.table("dogs").insert({"id": 1})\n',
    )
    result = runner.invoke(
        cli.cli,
        [
            "add-column",
            str(fixture_db),
            "dogs",
            "name",
            "--record-to",
            str(migrations_py),
        ],
    )
    # Succeeds only because create_dogs ran first in the dry run
    assert result.exit_code == 0, result.output
    assert f"Validated against {fixture_db}\n" in result.output
    assert "dogs" not in Database(fixture_db).table_names()


def test_record_no_validate_does_not_open_database(runner, tmp_path):
    migrations_py = _migrations_file(tmp_path)
    result = runner.invoke(
        cli.cli,
        [
            "add-column",
            str(tmp_path / "missing" / "dir" / "data.db"),
            "creatures",
            "weight",
            "--record-to",
            str(migrations_py),
            "--no-validate",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Validated" not in result.output
    assert "def add_column_creatures_weight(db):" in migrations_py.read_text()


def test_record_skips_non_transactional(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(
        tmp_path,
        '\n\n@migrations(transactional=False)\ndef compact(db):\n    db.execute("VACUUM")\n',
    )
    result = runner.invoke(
        cli.cli,
        ["drop-table", str(fixture_db), "authors", "--record-to", str(migrations_py)],
    )
    assert result.exit_code == 0, result.output
    assert "Skipped (non-transactional): compact" in result.output


@pytest.mark.parametrize(
    "extra,error",
    [
        (
            ["--migration-name", "x"],
            "--migration-name can only be used with --record or --record-to",
        ),
        (["--append"], "--append can only be used with --record or --record-to"),
        (
            ["--migration-set", "x"],
            "--migration-set can only be used with --record or --record-to",
        ),
        (
            ["--no-validate"],
            "--no-validate can only be used with --record or --record-to",
        ),
    ],
)
def test_record_options_require_record(runner, fixture_db, extra, error):
    result = runner.invoke(cli.cli, ["drop-table", str(fixture_db), "authors"] + extra)
    assert result.exit_code == 2
    assert error in result.output


@pytest.mark.parametrize("option", ["--record", "-R"])
def test_record_finds_migrations_file_in_subdirectory(
    runner, fixture_db, tmp_path, monkeypatch, option
):
    subdir = tmp_path / "app"
    subdir.mkdir()
    migrations_py = _migrations_file(subdir)
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli.cli, ["drop-table", str(fixture_db), "authors", option])
    assert result.exit_code == 0, result.output
    # The file is not in the current directory, so say where it is
    expected = os.path.join("app", "migrations.py")
    assert result.output.startswith(f"Added to {expected}\n\n    @migrations()\n")
    assert "def drop_table_authors(db):" in migrations_py.read_text()
    assert "authors" in Database(fixture_db).table_names()


def test_record_does_not_name_migrations_file_in_current_directory(
    runner, fixture_db, tmp_path, monkeypatch
):
    _migrations_file(tmp_path)
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli.cli, ["drop-table", str(fixture_db), "authors", "-R"])
    assert result.exit_code == 0, result.output
    assert result.output.startswith("    @migrations()\n")


def test_record_output_uses_newlines_for_crlf_file(runner, fixture_db, tmp_path):
    # Files written with write_text() on Windows use \r\n
    migrations_py = tmp_path / "migrations.py"
    migrations_py.write_bytes(
        b'from sqlite_utils import Migrations\r\n\r\nmigrations = Migrations("t")\r\n'
    )
    result = runner.invoke(
        cli.cli,
        ["drop-table", str(fixture_db), "authors", "--record-to", str(migrations_py)],
    )
    assert result.exit_code == 0, result.output
    assert "\r" not in result.output
    assert result.output.startswith(
        '    @migrations()\n    def drop_table_authors(db):\n        db.table("authors")'
    )
    # The file itself keeps its line endings
    assert migrations_py.read_bytes().endswith(
        b'@migrations()\r\ndef drop_table_authors(db):\r\n    db.table("authors").drop()\r\n'
    )


def test_record_creates_migrations_file_if_none_found(
    runner, fixture_db, tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli.cli, ["drop-table", str(fixture_db), "authors", "-R"])
    assert result.exit_code == 0, result.output
    migrations_py = tmp_path / "migrations.py"
    assert f'Created migration set "{tmp_path.name}" in migrations.py' in (
        result.output
    )
    assert "def drop_table_authors(db):" in migrations_py.read_text()


def test_record_errors_if_more_than_one_migrations_file(
    runner, fixture_db, tmp_path, monkeypatch
):
    for name in ("one", "two"):
        (tmp_path / name).mkdir()
        _migrations_file(tmp_path / name)
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli.cli, ["drop-table", str(fixture_db), "authors", "-R"])
    assert result.exit_code == 1
    assert result.output == (
        "Error: Found more than one migrations.py file - use --record-to to choose "
        "one:\n  {}\n  {}\n".format(
            os.path.join("one", "migrations.py"), os.path.join("two", "migrations.py")
        )
    )
    for name in ("one", "two"):
        assert "drop_table" not in (tmp_path / name / "migrations.py").read_text()
    assert "authors" in Database(fixture_db).table_names()


def test_record_to_skips_discovery(runner, fixture_db, tmp_path, monkeypatch):
    # Two discoverable files would be an error for -R, but --record-to picks one
    for name in ("one", "two"):
        (tmp_path / name).mkdir()
        _migrations_file(tmp_path / name)
    monkeypatch.chdir(tmp_path)
    args = ["drop-table", str(fixture_db), "authors"]
    target = os.path.join("two", "migrations.py")
    result = runner.invoke(cli.cli, args + ["--record-to", target])
    assert result.exit_code == 0, result.output
    # The file was named explicitly, so the output doesn't repeat it
    assert "Added to" not in result.output
    assert "drop_table" not in (tmp_path / "one" / "migrations.py").read_text()
    assert "drop_table_authors" in (tmp_path / "two" / "migrations.py").read_text()
    # --record and --record-to are alternatives
    result = runner.invoke(cli.cli, args + ["-R", "--record-to", target])
    assert result.exit_code == 2
    assert "--record and --record-to cannot be used together" in result.output


def test_record_to_missing_directory(runner, fixture_db, tmp_path):
    migrations_py = tmp_path / "missing" / "migrations.py"
    result = runner.invoke(
        cli.cli,
        ["drop-table", str(fixture_db), "authors", "--record-to", str(migrations_py)],
    )
    assert result.exit_code == 1
    assert result.output == f"Error: Directory {migrations_py.parent} does not exist\n"


def test_record_empty_migration_name(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(tmp_path)
    original = migrations_py.read_text()
    args = ["drop-table", str(fixture_db), "authors", "--migration-name", ""]
    result = runner.invoke(cli.cli, args + ["--record-to", str(migrations_py)])
    assert result.exit_code == 2
    assert "--migration-name cannot be empty" in result.output
    assert migrations_py.read_text() == original
    # Still counts as used without --record
    result = runner.invoke(cli.cli, args)
    assert result.exit_code == 2
    assert "--migration-name can only be used with --record" in result.output


def test_record_rejects_load_extension(runner, fixture_db, tmp_path):
    result = runner.invoke(
        cli.cli,
        [
            "drop-table",
            str(fixture_db),
            "authors",
            "--load-extension",
            "spatialite",
            "--record-to",
            str(tmp_path / "migrations.py"),
        ],
    )
    assert result.exit_code == 2
    assert "--load-extension cannot be used with --record" in result.output


def test_record_rejects_transform_sql(runner, fixture_db, tmp_path):
    result = runner.invoke(
        cli.cli,
        [
            "transform",
            str(fixture_db),
            "creatures",
            "--drop",
            "age",
            "--sql",
            "--record-to",
            str(tmp_path / "migrations.py"),
        ],
    )
    assert result.exit_code == 2
    assert "--sql cannot be used with --record" in result.output


@pytest.mark.parametrize("command", ["add-column", "create-index"])
def test_missing_database_without_record(runner, tmp_path, command):
    # The exists=True check moved into the command body
    result = runner.invoke(cli.cli, [command, str(tmp_path / "nope.db"), "t", "c"])
    assert result.exit_code == 2
    assert "does not exist" in result.output
    assert not (tmp_path / "nope.db").exists()


def test_record_append(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(tmp_path)
    runner.invoke(
        cli.cli,
        ["create-migration", "setup", "-f", str(migrations_py)],
        catch_exceptions=False,
    )
    for column in ("weight", "height"):
        result = runner.invoke(
            cli.cli,
            [
                "add-column",
                str(fixture_db),
                "creatures",
                column,
                "float",
                "--record-to",
                str(migrations_py),
                "--append",
                "--migration-name",
                "setup",
            ],
        )
        assert result.exit_code == 0, result.output
    assert migrations_py.read_text().endswith(
        "@migrations()\ndef setup(db):\n"
        '    db.table("creatures").add_column("weight", "float")\n'
        '    db.table("creatures").add_column("height", "float")\n'
    )
    # --migration-name with --append is an assertion
    result = runner.invoke(
        cli.cli,
        [
            "drop-table",
            str(fixture_db),
            "authors",
            "--record-to",
            str(migrations_py),
            "--append",
            "--migration-name",
            "other",
        ],
    )
    assert result.exit_code == 1
    assert "The last migration in set 'test' is 'setup', not 'other'" in result.output


def test_record_append_to_applied_migration_warns(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(
        tmp_path, "\n\n@migrations()\ndef setup(db):\n    pass\n"
    )
    runner.invoke(
        cli.cli,
        ["migrate", str(fixture_db), str(migrations_py)],
        catch_exceptions=False,
    )
    result = runner.invoke(
        cli.cli,
        [
            "add-column",
            str(fixture_db),
            "creatures",
            "weight",
            "--record-to",
            str(migrations_py),
            "--append",
        ],
        color=True,
    )
    assert result.exit_code == 0, result.output
    # Report is dimmed on a terminal, with the warning in yellow
    assert "\x1b[2m    @migrations()" in result.output
    assert f"\x1b[2mValidated against {fixture_db}" in result.output
    assert (
        f"\x1b[33mWarning: migration 'setup' is already applied to {fixture_db}, "
        "so this step won't run there"
    ) in result.output
    # The new step is still validated
    result = runner.invoke(
        cli.cli,
        [
            "add-column",
            str(fixture_db),
            "missing",
            "weight",
            "--record-to",
            str(migrations_py),
            "--append",
        ],
    )
    assert result.exit_code == 1
    assert "no such table: missing" in result.output


def test_record_name_already_applied_is_error(runner, fixture_db, tmp_path):
    # A migration that was applied, then deleted from the file
    migrations_py = _migrations_file(
        tmp_path, "\n\n@migrations()\ndef drop_table_authors(db):\n    pass\n"
    )
    runner.invoke(
        cli.cli,
        ["migrate", str(fixture_db), str(migrations_py)],
        catch_exceptions=False,
    )
    _migrations_file(tmp_path)
    result = runner.invoke(
        cli.cli,
        [
            "drop-table",
            str(fixture_db),
            "authors",
            "--record-to",
            str(migrations_py),
            "--migration-name",
            "drop_table_authors",
        ],
    )
    assert result.exit_code == 1
    assert result.output == (
        f"Error: Migration 'drop_table_authors' is already applied to {fixture_db} "
        "- use --migration-name to pick another name\n"
    )


def test_record_explicit_name_already_registered(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(
        tmp_path, "\n\n@migrations()\ndef setup(db):\n    pass\n"
    )
    result = runner.invoke(
        cli.cli,
        [
            "drop-table",
            str(fixture_db),
            "authors",
            "--record-to",
            str(migrations_py),
            "--migration-name",
            "setup",
        ],
    )
    assert result.exit_code == 1
    assert "Migration 'setup' is already registered in set 'test'" in result.output


def test_record_default_name_deduplicated(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(tmp_path)
    for _ in range(2):
        result = runner.invoke(
            cli.cli,
            [
                "create-index",
                str(fixture_db),
                "creatures",
                "--if-not-exists",
                "--record-to",
                str(migrations_py),
                "--",
                "-name",
            ],
        )
        assert result.exit_code == 0, result.output
    content = migrations_py.read_text()
    assert "from sqlite_utils.db import DescIndex" in content
    assert "def create_index_creatures_name(db):" in content
    assert "def create_index_creatures_name_2(db):" in content


def test_record_migration_set(runner, fixture_db, tmp_path):
    migrations_py = tmp_path / "migrations.py"
    migrations_py.write_text(
        "from sqlite_utils import Migrations\n\n"
        'a = Migrations("a")\nb = Migrations("b")\n'
    )
    args = ["drop-table", str(fixture_db), "authors", "--record-to", str(migrations_py)]
    result = runner.invoke(cli.cli, args)
    assert result.exit_code == 1
    assert "contains more than one migration set (a, b)" in result.output
    result = runner.invoke(cli.cli, args + ["--migration-set", "b"])
    assert result.exit_code == 0, result.output
    assert "@b()\ndef drop_table_authors(db):" in migrations_py.read_text()


# create-migration


def test_create_migration_scaffold(runner, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(
        cli.cli, ["create-migration", "add_weight", "--migration-set", "creatures"]
    )
    assert result.exit_code == 0, result.output
    assert result.output == (
        'Created migration set "creatures" in migrations.py\n'
        "\n"
        "    @migrations()\n"
        "    def add_weight(db):\n"
        "        pass\n"
    )
    result = runner.invoke(
        cli.cli, ["create-migration", "compact", "--no-transactional"]
    )
    assert result.exit_code == 0, result.output
    assert pathlib.Path("migrations.py").read_text() == textwrap.dedent("""\
        from sqlite_utils import Migrations

        migrations = Migrations("creatures")


        @migrations()
        def add_weight(db):
            pass


        @migrations(transactional=False)
        def compact(db):
            pass
        """)
    result = runner.invoke(cli.cli, ["create-migration", "add_weight"])
    assert result.exit_code == 1
    assert "Migration 'add_weight' is already registered" in result.output


def test_create_migration_finds_migrations_file_in_subdirectory(
    runner, tmp_path, monkeypatch
):
    (tmp_path / "app").mkdir()
    migrations_py = _migrations_file(tmp_path / "app")
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli.cli, ["create-migration", "add_weight"])
    assert result.exit_code == 0, result.output
    assert result.output == (
        f"Added to {os.path.join('app', 'migrations.py')}\n"
        "\n"
        "    @migrations()\n"
        "    def add_weight(db):\n"
        "        pass\n"
    )
    assert "def add_weight(db):" in migrations_py.read_text()
    assert not (tmp_path / "migrations.py").exists()


def test_create_migration_errors_if_more_than_one_migrations_file(
    runner, tmp_path, monkeypatch
):
    for name in ("one", "two"):
        (tmp_path / name).mkdir()
        _migrations_file(tmp_path / name)
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli.cli, ["create-migration", "add_weight"])
    assert result.exit_code == 1
    assert result.output == (
        "Error: Found more than one migrations.py file - use -f/--file to choose "
        "one:\n  {}\n  {}\n".format(
            os.path.join("one", "migrations.py"), os.path.join("two", "migrations.py")
        )
    )
    # -f picks one explicitly
    result = runner.invoke(
        cli.cli,
        ["create-migration", "add_weight", "-f", os.path.join("two", "migrations.py")],
    )
    assert result.exit_code == 0, result.output
    assert "Added to" not in result.output
    assert "add_weight" not in (tmp_path / "one" / "migrations.py").read_text()
    assert "def add_weight(db):" in (tmp_path / "two" / "migrations.py").read_text()


def test_create_migration_missing_directory(runner, tmp_path):
    migrations_py = tmp_path / "missing" / "migrations.py"
    result = runner.invoke(cli.cli, ["create-migration", "x", "-f", str(migrations_py)])
    assert result.exit_code == 1
    assert result.output == f"Error: Directory {migrations_py.parent} does not exist\n"


def test_create_migration_empty_name(runner, tmp_path):
    migrations_py = tmp_path / "migrations.py"
    result = runner.invoke(cli.cli, ["create-migration", "", "-f", str(migrations_py)])
    assert result.exit_code == 1
    assert result.output == "Error: Migration name cannot be empty\n"
    assert not migrations_py.exists()


def test_create_migration_no_validate_requires_from_schema(runner, tmp_path):
    result = runner.invoke(
        cli.cli,
        ["create-migration", "x", "-f", str(tmp_path / "m.py"), "--no-validate"],
    )
    assert result.exit_code == 2
    assert "--no-validate can only be used with --from-schema" in result.output


def test_create_migration_from_schema(runner, fixture_db, tmp_path):
    db = Database(fixture_db)
    db.table("creatures").create_index(["name"])
    db.create_view("dogs", "select * from creatures where species = 'dog'")
    db.table("creatures").enable_fts(["name"], create_triggers=True)
    db.close()
    migrations_py = tmp_path / "migrations.py"
    before = fixture_db.read_bytes()
    result = runner.invoke(
        cli.cli,
        [
            "create-migration",
            "initial",
            "--from-schema",
            str(fixture_db),
            "-f",
            str(migrations_py),
            "--migration-set",
            "creatures",
        ],
    )
    assert result.exit_code == 0, result.output
    # The code comes first, then the validation result
    assert result.output.endswith(
        f"\n\nValidated against {fixture_db} and an empty database\n"
    )
    assert fixture_db.read_bytes() == before
    content = migrations_py.read_text()
    assert 'CREATE TABLE IF NOT EXISTS "creatures"' in content
    assert "creatures_fts_data" not in content

    # Applying to the source is a no-op, applying to a new database recreates it
    source_schema = _snapshot(fixture_db)[0]
    for path in (fixture_db, tmp_path / "new.db"):
        result = runner.invoke(
            cli.cli, ["migrate", str(path), str(migrations_py)], catch_exceptions=False
        )
        assert result.exit_code == 0, result.output
        assert _snapshot(path)[0] == source_schema


def test_create_migration_from_empty_schema(runner, tmp_path):
    Database(tmp_path / "empty.db").vacuum()
    result = runner.invoke(
        cli.cli,
        [
            "create-migration",
            "initial",
            "--from-schema",
            str(tmp_path / "empty.db"),
            "-f",
            str(tmp_path / "migrations.py"),
        ],
    )
    assert result.exit_code == 1
    assert "has no schema to recreate" in result.output
    assert not (tmp_path / "migrations.py").exists()


# migrate --dry-run


def test_migrate_dry_run(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(
        tmp_path,
        textwrap.dedent("""


            @migrations()
            def add_weight(db):
                db.table("creatures").add_column("weight", float)


            @migrations(transactional=False)
            def compact(db):
                db.execute("VACUUM")
            """),
    )
    before = fixture_db.read_bytes()
    result = runner.invoke(
        cli.cli, ["migrate", str(fixture_db), str(migrations_py), "--dry-run"]
    )
    assert result.exit_code == 0, result.output
    assert result.output == (
        "Would apply:\n"
        "  test: add_weight\n"
        "Skipped (non-transactional):\n"
        "  test: compact\n"
        f"Dry run complete - no changes were made to {fixture_db}\n"
    )
    assert fixture_db.read_bytes() == before

    result = runner.invoke(
        cli.cli, ["migrate", str(fixture_db), str(migrations_py), "--dry-run", "-v"]
    )
    assert result.exit_code == 0, result.output
    assert "Dry run migrating" in result.output
    assert '"weight"' in result.output.split("Schema diff:")[1]
    assert fixture_db.read_bytes() == before

    result = runner.invoke(
        cli.cli,
        [
            "migrate",
            str(fixture_db),
            str(migrations_py),
            "--dry-run",
            "--stop-before",
            "add_weight",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "No pending migrations to apply" in result.output


def test_migrate_dry_run_missing_database(runner, tmp_path):
    migrations_py = _migrations_file(
        tmp_path,
        '\n\n@migrations()\ndef one(db):\n    db.table("t").insert({"id": 1})\n',
    )
    db_path = tmp_path / "new.db"
    result = runner.invoke(
        cli.cli, ["migrate", str(db_path), str(migrations_py), "--dry-run"]
    )
    assert result.exit_code == 0, result.output
    assert "  test: one" in result.output
    assert not db_path.exists()


def test_migrate_dry_run_failure(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(
        tmp_path, '\n\n@migrations()\ndef commits(db):\n    db.execute("COMMIT")\n'
    )
    result = runner.invoke(
        cli.cli, ["migrate", str(fixture_db), str(migrations_py), "--dry-run"]
    )
    assert result.exit_code == 1
    assert result.output == (
        "Error: Dry run failed: Migration 'commits' tried to COMMIT - register it "
        "with transactional=False\n"
    )


def test_migrate_dry_run_and_list(runner, fixture_db, tmp_path):
    migrations_py = _migrations_file(tmp_path)
    result = runner.invoke(
        cli.cli, ["migrate", str(fixture_db), str(migrations_py), "--dry-run", "--list"]
    )
    assert result.exit_code == 2
    assert "--list and --dry-run cannot be used together" in result.output


# Rendering


@pytest.mark.parametrize(
    "value,expected",
    [
        ("hello", '"hello"'),
        ('say "hi"', "'say \"hi\"'"),
        ("it's", '"it\'s"'),
        ("both ' and \"", "'both \\' and \"'"),
        ("new\nline", '"new\\nline"'),
        (1, "1"),
        (1.5, "1.5"),
        (True, "True"),
        (None, "None"),
        (b"\x00", "b'\\x00'"),
        (["a", 1], '["a", 1]'),
        (("a",), '("a",)'),
        (("a", "b"), '("a", "b")'),
        ({"a": [1, 2]}, '{"a": [1, 2]}'),
        ({"b", "a"}, '{"a", "b"}'),
        (set(), "set()"),
        (DescIndex("name"), 'DescIndex("name")'),
    ],
)
def test_render_value(value, expected):
    assert render_value(value) == expected
    assert eval(expected, {"DescIndex": DescIndex}) == value


@pytest.mark.parametrize("value", [float("nan"), object(), {1: object()}])
def test_render_value_unrecordable(value):
    with pytest.raises(UnrecordableValue):
        render_value(value)


def test_call_render_drops_defaults_and_wraps():
    call = Call(
        "db.table",
        ("creatures",),
        "create_index",
        (["name"],),
        {"index_name": None, "unique": False, "if_not_exists": True},
    )
    assert call.render() == (
        'db.table("creatures").create_index(["name"], if_not_exists=True)'
    )
    long_call = Call(
        "db.table",
        ("creatures",),
        "create",
        ({"id": "INTEGER", "name": "TEXT", "species": "TEXT", "weight": "FLOAT"},),
        {"pk": "id", "not_null": ["name"]},
    )
    assert long_call.render() == (
        'db.table("creatures").create(\n'
        '    {"id": "INTEGER", "name": "TEXT", "species": "TEXT", "weight": "FLOAT"},\n'
        '    pk="id",\n'
        '    not_null=["name"],\n'
        ")"
    )
    assert call.required_imports() == frozenset()
    desc = Call("db.table", ("t",), "create_index", ([DescIndex("a")],))
    assert desc.required_imports() == {"from sqlite_utils.db import DescIndex"}


@pytest.mark.skipif(sys.platform == "win32", reason="No Unix file modes on Windows")
def test_record_file_mode(runner, fixture_db, tmp_path):
    migrations_py = tmp_path / "migrations.py"
    umask = os.umask(0o022)
    try:
        result = runner.invoke(
            cli.cli,
            [
                "drop-table",
                str(fixture_db),
                "authors",
                "--record-to",
                str(migrations_py),
                "--migration-set",
                "x",
            ],
        )
    finally:
        os.umask(umask)
    assert result.exit_code == 0, result.output
    assert migrations_py.stat().st_mode & 0o777 == 0o644


def test_record_ignores_migrations_py_in_virtualenv(
    runner, fixture_db, tmp_path, monkeypatch
):
    migrations_py = _migrations_file(tmp_path)
    venv_package = tmp_path / ".venv" / "lib" / "pkg"
    venv_package.mkdir(parents=True)
    (venv_package / "migrations.py").write_text("")
    monkeypatch.chdir(tmp_path)
    result = runner.invoke(cli.cli, ["drop-table", str(fixture_db), "authors", "-R"])
    assert result.exit_code == 0, result.output
    assert "def drop_table_authors(db):" in migrations_py.read_text()
