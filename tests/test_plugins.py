import importlib
import sys

import click
import pytest
from click.testing import CliRunner

from sqlite_utils import Database, cli, hookimpl, plugins
from sqlite_utils.utils import sqlite3


def _supports_pragma_function_list():
    db = Database(memory=True)
    try:
        db.execute("select * from pragma_function_list()")
        return True
    except sqlite3.DatabaseError:
        return False
    finally:
        db.close()


def test_get_plugins_loads_setuptools_entrypoints_once(monkeypatch):
    calls = []
    monkeypatch.delattr(sys, "_called_from_test", raising=False)
    monkeypatch.setattr(plugins, "_plugins_loaded", False)
    monkeypatch.setattr(
        plugins.pm,
        "load_setuptools_entrypoints",
        lambda group: calls.append(group) or 0,
    )

    plugins.get_plugins()
    plugins.get_plugins()

    assert calls == ["sqlite_utils"]


def test_get_plugins_does_not_load_setuptools_entrypoints_in_tests(monkeypatch):
    calls = []
    monkeypatch.setattr(sys, "_called_from_test", True, raising=False)
    monkeypatch.setattr(plugins, "_plugins_loaded", False)
    monkeypatch.setattr(
        plugins.pm,
        "load_setuptools_entrypoints",
        lambda group: calls.append(group) or 0,
    )

    assert plugins.get_plugins() == []
    assert calls == []


def test_register_commands():
    importlib.reload(cli)
    assert plugins.get_plugins() == []

    class HelloWorldPlugin:
        __name__ = "HelloWorldPlugin"

        @hookimpl
        def register_commands(self, cli):
            @cli.command(name="hello-world")
            def hello_world():
                "Print hello world"
                click.echo("Hello world!")

    try:
        plugins.pm.register(HelloWorldPlugin(), name="HelloWorldPlugin")
        importlib.reload(cli)

        assert plugins.get_plugins() == [
            {"name": "HelloWorldPlugin", "hooks": ["register_commands"]}
        ]

        runner = CliRunner()
        result = runner.invoke(cli.cli, ["hello-world"])
        assert result.exit_code == 0
        assert result.output == "Hello world!\n"

    finally:
        plugins.pm.unregister(name="HelloWorldPlugin")
        importlib.reload(cli)
        assert plugins.get_plugins() == []


@pytest.mark.skipif(
    not _supports_pragma_function_list(),
    reason="Needs SQLite version that supports pragma_function_list()",
)
def test_prepare_connection():
    importlib.reload(cli)
    assert plugins.get_plugins() == []

    class HelloFunctionPlugin:
        __name__ = "HelloFunctionPlugin"

        @hookimpl
        def prepare_connection(self, conn):
            conn.create_function("hello", 1, lambda name: f"Hello, {name}!")

    db = Database(memory=True)

    def _functions(db):
        return [
            row[0]
            for row in db.execute(
                "select distinct name from pragma_function_list() order by 1"
            ).fetchall()
        ]

    assert "hello" not in _functions(db)

    try:
        plugins.pm.register(HelloFunctionPlugin(), name="HelloFunctionPlugin")

        assert plugins.get_plugins() == [
            {"name": "HelloFunctionPlugin", "hooks": ["prepare_connection"]}
        ]

        db = Database(memory=True)
        assert "hello" in _functions(db)
        result = db.execute('select hello("world")').fetchone()[0]
        assert result == "Hello, world!"

        # Test execute_plugins=False
        db2 = Database(memory=True, execute_plugins=False)
        assert "hello" not in _functions(db2)

    finally:
        plugins.pm.unregister(name="HelloFunctionPlugin")
        assert plugins.get_plugins() == []


@pytest.fixture
def output_plugin():
    class OutputPlugin:
        @hookimpl
        def register_output_formats(self):
            return {
                "test-rows": self.render_rows,
                "test-first-row": self.render_first_row,
            }

        def render_rows(self, columns, rows):
            yield repr(columns) + "\n"
            for row in rows:
                yield repr(tuple(row)) + "\n"

        def render_first_row(self, columns, rows):
            yield repr(next(iter(rows))) + "\n"

    plugin = OutputPlugin()
    plugins.pm.register(plugin)
    try:
        yield plugin
    finally:
        plugins.pm.unregister(plugin)


@pytest.mark.parametrize("command", [[], ["query"]])
def test_query_plugin_format(output_plugin, command):
    result = CliRunner().invoke(
        cli.cli,
        command
        + [
            ":memory:",
            "select :value as b, x'FF' as a, null as b",
            "-p",
            "value",
            "hello",
            "--format",
            "test-rows",
        ],
    )
    assert result.exit_code == 0, result.output
    assert result.stdout == "['b', 'a', 'b']\n('hello', b'\\xff', None)\n"


@pytest.mark.parametrize(
    "sql,expected",
    [
        ("select 1 as a, 2 as b where 0", "['a', 'b']\n"),
        ("insert into Gosh (c1) values ('one')", "['rows_affected']\n(1,)\n"),
    ],
)
def test_query_plugin_format_empty_and_write_results(
    output_plugin, db_path, sql, expected
):
    result = CliRunner().invoke(
        cli.cli, ["query", db_path, sql, "--format", "test-rows"]
    )
    assert result.exit_code == 0, result.output
    assert result.stdout == expected


@pytest.mark.skipif(
    sqlite3.sqlite_version_info < (3, 35), reason="SQLite does not support RETURNING"
)
def test_query_plugin_format_can_stop_reading_returning_rows(output_plugin, db_path):
    result = CliRunner().invoke(
        cli.cli,
        [
            "query",
            db_path,
            "insert into Gosh (c1) values ('one'), ('two') returning c1",
            "--format",
            "test-first-row",
        ],
    )
    assert result.exit_code == 0, result.exception
    assert result.stdout == "('one',)\n"
    assert Database(db_path).execute("select c1 from Gosh order by c1").fetchall() == [
        ("one",),
        ("two",),
    ]


@pytest.mark.parametrize(
    "options,error",
    [
        (["--format", "missing"], "Unknown output format 'missing'"),
        *[
            (["--format", "test-rows", *flags], "--format cannot be combined")
            for flags in (
                ["--nl"],
                ["--arrays"],
                ["--csv"],
                ["--tsv"],
                ["--no-headers"],
                ["--table"],
                ["--fmt", "plain"],
                ["--json-cols"],
                ["--ascii"],
                ["--raw"],
                ["--raw-lines"],
            )
        ],
    ],
)
def test_query_rejects_invalid_plugin_format_options(
    output_plugin, tmp_path, options, error
):
    db = tmp_path / "new.db"
    result = CliRunner().invoke(
        cli.cli, ["query", str(db), "create table side_effect (id)", *options]
    )
    assert result.exit_code == 2
    assert error in result.stderr
    assert not db.exists()


def test_query_rejects_ambiguous_plugin_format(output_plugin, tmp_path):
    second_plugin = type(output_plugin)()
    plugins.pm.register(second_plugin)
    try:
        db = tmp_path / "new.db"
        result = CliRunner().invoke(
            cli.cli,
            [
                "query",
                str(db),
                "create table side_effect (id)",
                "--format",
                "test-rows",
            ],
        )
        assert result.exit_code == 2
        assert "Multiple plugins registered output format 'test-rows'" in result.stderr
        assert not db.exists()
    finally:
        plugins.pm.unregister(second_plugin)
