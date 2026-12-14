"""Output redirected to a file or pipe is UTF-8, and CSV rows end in a single CRLF.

On Windows, Python writes redirected stdout in the locale encoding (usually cp1252)
and translates "\n" to "\r\n". These tests swap in a stream that behaves the same
way, so they exercise the Windows behaviour on every platform.
"""

import io
import sys
from typing import cast

import click
import pytest

from sqlite_utils import Database, cli

CLI = cast(click.Group, cli.cli)


def run_redirected(args, encoding="cp1252"):
    """Run the CLI with stdout replaced by a Windows-like redirected stream.

    stdout is swapped inside the test body because pytest's capture replaces it
    between fixture setup and the test call.
    """
    buffer = io.BytesIO()
    stream = io.TextIOWrapper(buffer, encoding=encoding, newline="\r\n")
    original = sys.stdout
    sys.stdout = stream
    try:
        CLI.main(args, standalone_mode=False)
        sys.stdout.flush()
        return buffer.getvalue()
    finally:
        sys.stdout = original


@pytest.fixture(autouse=True)
def no_pythonioencoding(monkeypatch):
    monkeypatch.delenv("PYTHONIOENCODING", raising=False)


@pytest.fixture
def db_with_non_ascii(tmpdir):
    path = str(tmpdir / "test.db")
    with Database(path) as db:
        db.table("places").insert_all(
            [{"name": "José", "city": "Zürich"}, {"name": "प्रिया", "city": "मुंबई"}]
        )
    return path


@pytest.mark.parametrize(
    "args,expected",
    (
        (["--csv"], "name,city\r\nJosé,Zürich\r\nप्रिया,मुंबई\r\n"),
        (["--tsv"], "name\tcity\r\nJosé\tZürich\r\nप्रिया\tमुंबई\r\n"),
        (
            ["--nl"],
            '{"name": "José", "city": "Zürich"}\r\n'
            '{"name": "प्रिया", "city": "मुंबई"}\r\n',
        ),
    ),
)
def test_query_output_is_utf8(db_with_non_ascii, args, expected):
    output = run_redirected([db_with_non_ascii, "select name, city from places"] + args)
    assert output == expected.encode("utf-8")


def test_rows_csv_is_utf8(db_with_non_ascii):
    output = run_redirected(["rows", db_with_non_ascii, "places", "--csv"])
    assert output == "name,city\r\nJosé,Zürich\r\nप्रिया,मुंबई\r\n".encode("utf-8")


def test_tables_csv_has_single_crlf_line_endings(db_with_non_ascii):
    output = run_redirected(["tables", db_with_non_ascii, "--csv", "--columns"])
    # The newline inside the quoted columns cell is kept, rows end in one CRLF.
    assert output == b'table,columns\r\nplaces,"name\ncity"\r\n'


def test_table_output_does_not_crash(db_with_non_ascii):
    output = run_redirected(
        [db_with_non_ascii, "select name, city from places", "--table"]
    )
    assert "मुंबई".encode("utf-8") in output


def test_exported_csv_can_be_inserted_again(db_with_non_ascii, tmpdir):
    output = run_redirected(
        [db_with_non_ascii, "select name, city from places", "--csv"]
    )
    exported = tmpdir / "exported.csv"
    exported.write_binary(output)
    copy_path = str(tmpdir / "copy.db")
    CLI.main(
        ["insert", copy_path, "places", str(exported), "--csv"], standalone_mode=False
    )
    with Database(copy_path) as db:
        assert list(db["places"].rows) == [
            {"name": "José", "city": "Zürich"},
            {"name": "प्रिया", "city": "मुंबई"},
        ]


def test_explicit_pythonioencoding_is_respected(monkeypatch, db_with_non_ascii):
    monkeypatch.setenv("PYTHONIOENCODING", "cp1252")
    output = run_redirected(
        [db_with_non_ascii, "select name from places where name = 'José'", "--csv"]
    )
    # Encoding is left as requested; CSV rows still end in a single CRLF.
    assert output == "name\r\nJosé\r\n".encode("cp1252")
