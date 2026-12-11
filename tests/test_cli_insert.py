import json
import subprocess
import sys
import time

import pytest
from click.testing import CliRunner

from sqlite_utils import Database, cli


def test_insert_simple(tmpdir):
    json_path = str(tmpdir / "dog.json")
    db_path = str(tmpdir / "dogs.db")
    with open(json_path, "w") as fp:
        fp.write(json.dumps({"name": "Cleo", "age": 4}))
    result = CliRunner().invoke(cli.cli, ["insert", db_path, "dogs", json_path])
    assert result.exit_code == 0
    assert [{"age": 4, "name": "Cleo"}] == list(
        Database(db_path).query("select * from dogs")
    )
    db = Database(db_path)
    assert ["dogs"] == db.table_names()
    assert [] == db.table("dogs").indexes


def test_insert_from_stdin(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "dogs", "-"],
        input=json.dumps({"name": "Cleo", "age": 4}),
    )
    assert result.exit_code == 0
    assert [{"age": 4, "name": "Cleo"}] == list(
        Database(db_path).query("select * from dogs")
    )


def test_insert_invalid_json_error(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "dogs", "-"],
        input="name,age\nCleo,4",
    )
    assert result.exit_code == 1
    assert result.output == (
        "Error: Invalid JSON - use --csv for CSV or --tsv for TSV files\n\n"
        "JSON error: Expecting value: line 1 column 1 (char 0)\n"
    )


def test_insert_json_flatten(tmpdir):
    db_path = str(tmpdir / "flat.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "items", "-", "--flatten"],
        input=json.dumps({"nested": {"data": 4}}),
    )
    assert result.exit_code == 0
    assert list(Database(db_path).query("select * from items")) == [{"nested_data": 4}]


def test_insert_json_flatten_nl(tmpdir):
    db_path = str(tmpdir / "flat.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "items", "-", "--flatten", "--nl"],
        input="\n".join(
            json.dumps(item)
            for item in [{"nested": {"data": 4}}, {"nested": {"other": 3}}]
        ),
    )
    assert result.exit_code == 0
    assert list(Database(db_path).query("select * from items")) == [
        {"nested_data": 4, "nested_other": None},
        {"nested_data": None, "nested_other": 3},
    ]


@pytest.mark.parametrize(
    "args,expected_pks",
    (
        (["--pk", "id"], ["id"]),
        (["--pk", "id", "--pk", "name"], ["id", "name"]),
    ),
)
def test_insert_with_primary_keys(db_path, tmpdir, args, expected_pks):
    json_path = str(tmpdir / "dog.json")
    with open(json_path, "w") as fp:
        fp.write(json.dumps({"id": 1, "name": "Cleo", "age": 4}))
    result = CliRunner().invoke(cli.cli, ["insert", db_path, "dogs", json_path] + args)
    assert result.exit_code == 0
    assert [{"id": 1, "age": 4, "name": "Cleo"}] == list(
        Database(db_path).query("select * from dogs")
    )
    db = Database(db_path)
    assert db.table("dogs").pks == expected_pks


def test_insert_multiple_with_primary_key(db_path, tmpdir):
    json_path = str(tmpdir / "dogs.json")
    dogs = [{"id": i, "name": f"Cleo {i}", "age": i + 3} for i in range(1, 21)]
    with open(json_path, "w") as fp:
        fp.write(json.dumps(dogs))
    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "dogs", json_path, "--pk", "id"]
    )
    assert result.exit_code == 0
    db = Database(db_path)
    assert dogs == list(db.query("select * from dogs order by id"))
    assert ["id"] == db.table("dogs").pks


def test_insert_multiple_with_compound_primary_key(db_path, tmpdir):
    json_path = str(tmpdir / "dogs.json")
    dogs = [
        {"breed": "mixed", "id": i, "name": f"Cleo {i}", "age": i + 3}
        for i in range(1, 21)
    ]
    with open(json_path, "w") as fp:
        fp.write(json.dumps(dogs))
    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "dogs", json_path, "--pk", "id", "--pk", "breed"]
    )
    assert result.exit_code == 0
    db = Database(db_path)
    assert dogs == list(db.query("select * from dogs order by breed, id"))
    assert {"breed", "id"} == set(db.table("dogs").pks)
    assert (
        'CREATE TABLE "dogs" (\n'
        '   "breed" TEXT,\n'
        '   "id" INTEGER,\n'
        '   "name" TEXT,\n'
        '   "age" INTEGER,\n'
        '   PRIMARY KEY ("id", "breed")\n'
        ")"
    ) == db.table("dogs").schema


def test_insert_not_null_default(db_path, tmpdir):
    json_path = str(tmpdir / "dogs.json")
    dogs = [
        {"id": i, "name": f"Cleo {i}", "age": i + 3, "score": 10} for i in range(1, 21)
    ]
    with open(json_path, "w") as fp:
        fp.write(json.dumps(dogs))
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "dogs", json_path, "--pk", "id"]
        + ["--not-null", "name", "--not-null", "age"]
        + ["--default", "score", "5", "--default", "age", "1"],
    )
    assert result.exit_code == 0
    db = Database(db_path)
    assert (
        'CREATE TABLE "dogs" (\n'
        '   "id" INTEGER PRIMARY KEY,\n'
        '   "name" TEXT NOT NULL,\n'
        "   \"age\" INTEGER NOT NULL DEFAULT '1',\n"
        "   \"score\" INTEGER DEFAULT '5'\n)"
    ) == db.table("dogs").schema


def test_insert_binary_base64(db_path):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "files", "-"],
        input=r'{"content": {"$base64": true, "encoded": "aGVsbG8="}}',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    actual = list(db.query("select content from files"))
    assert actual == [{"content": b"hello"}]


def test_insert_newline_delimited(db_path):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "from_json_nl", "-", "--nl"],
        input='{"foo": "bar", "n": 1}\n\n{"foo": "baz", "n": 2}',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert [
        {"foo": "bar", "n": 1},
        {"foo": "baz", "n": 2},
    ] == list(db.query("select foo, n from from_json_nl"))


def test_insert_ignore(db_path, tmpdir):
    db = Database(db_path)
    db.table("dogs").insert({"id": 1, "name": "Cleo"}, pk="id")
    json_path = str(tmpdir / "dogs.json")
    with open(json_path, "w") as fp:
        fp.write(json.dumps([{"id": 1, "name": "Bailey"}]))
    # Should raise error without --ignore
    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "dogs", json_path, "--pk", "id"]
    )
    assert result.exit_code != 0, result.output
    # If we use --ignore it should run OK
    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "dogs", json_path, "--pk", "id", "--ignore"]
    )
    assert result.exit_code == 0, result.output
    # ... but it should actually have no effect
    assert [{"id": 1, "name": "Cleo"}] == list(db.query("select * from dogs"))


@pytest.mark.parametrize(
    "content,options",
    [
        ("foo\tbar\tbaz\n1\t2\tcat,dog", ["--tsv"]),
        ('foo,bar,baz\n1,2,"cat,dog"', ["--csv"]),
        ('foo;bar;baz\n1;2;"cat,dog"', ["--csv", "--delimiter", ";"]),
        # --delimiter implies --csv:
        ('foo;bar;baz\n1;2;"cat,dog"', ["--delimiter", ";"]),
        ("foo,bar,baz\n1,2,|cat,dog|", ["--csv", "--quotechar", "|"]),
        ("foo,bar,baz\n1,2,|cat,dog|", ["--quotechar", "|"]),
    ],
)
def test_insert_csv_tsv(content, options, db_path, tmpdir):
    db = Database(db_path)
    file_path = str(tmpdir / "insert.csv-tsv")
    with open(file_path, "w") as fp:
        fp.write(content)
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "data", file_path] + options + ["--no-detect-types"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0
    assert [{"foo": "1", "bar": "2", "baz": "cat,dog"}] == list(db.table("data").rows)


@pytest.mark.parametrize("fmt_opt", (["--csv"], ["--tsv"]))
def test_insert_csv_tsv_preserves_carriage_returns_in_quoted_fields(fmt_opt, db_path):
    delimiter = "\t" if "--tsv" in fmt_opt else ","
    content = f'id{delimiter}v\r\n1{delimiter}"line1\r\nline2"\r\n'
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "data", "-"] + fmt_opt + ["--no-detect-types"],
        catch_exceptions=False,
        input=content.encode("utf-8"),
    )
    assert result.exit_code == 0
    db = Database(db_path)
    assert list(db.table("data").rows) == [{"id": "1", "v": "line1\r\nline2"}]


@pytest.mark.parametrize("empty_null", (True, False))
def test_insert_csv_empty_null(db_path, empty_null):
    options = ["--csv", "--no-detect-types"]
    if empty_null:
        options.append("--empty-null")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "data", "-"] + options,
        catch_exceptions=False,
        input="foo,bar,baz\n1,,cat,dog",
    )
    assert result.exit_code == 0
    db = Database(db_path)
    assert [r for r in db.table("data").rows] == [
        {"foo": "1", "bar": None if empty_null else "", "baz": "cat"}
    ]


@pytest.mark.parametrize(
    "input,args",
    (
        (
            json.dumps(
                [{"name": "One"}, {"name": "Two"}, {"name": "Three"}, {"name": "Four"}]
            ),
            [],
        ),
        ("name\nOne\nTwo\nThree\nFour\n", ["--csv"]),
    ),
)
def test_insert_stop_after(tmpdir, input, args):
    db_path = str(tmpdir / "data.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "rows", "-", "--stop-after", "2"] + args,
        input=input,
    )
    assert result.exit_code == 0
    assert [{"name": "One"}, {"name": "Two"}] == list(
        Database(db_path).query("select * from rows")
    )


@pytest.mark.parametrize("command", ["insert", "upsert"])
def test_insert_stop_after_zero(tmpdir, command):
    # An explicit --stop-after 0 means "insert nothing", not "no limit"
    # (omitting the flag already means unlimited).
    db_path = str(tmpdir / "data.db")
    result = CliRunner().invoke(
        cli.cli,
        [command, db_path, "rows", "-", "--stop-after", "0", "--pk", "id"],
        input=json.dumps(
            [
                {"id": 1, "name": "One"},
                {"id": 2, "name": "Two"},
                {"id": 3, "name": "Three"},
            ]
        ),
    )
    assert result.exit_code == 0
    db = Database(db_path)
    assert not db["rows"].exists() or db["rows"].count == 0


def test_insert_stop_after_zero_text_convert(tmpdir):
    # --text --convert with --stop-after 0 inserts nothing (the convert
    # function is not called) instead of crashing on the empty stream.
    db_path = str(tmpdir / "data.db")
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "text",
            "-",
            "--text",
            "--convert",
            '{"text": text.upper()}',
            "--stop-after",
            "0",
        ],
        input="hello",
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert not db["text"].exists() or db["text"].count == 0


@pytest.mark.parametrize(
    "options",
    (
        ["--tsv", "--nl"],
        ["--tsv", "--csv"],
        ["--csv", "--nl"],
        ["--csv", "--nl", "--tsv"],
    ),
)
def test_only_allow_one_of_nl_tsv_csv(options, db_path, tmpdir):
    file_path = str(tmpdir / "insert.csv-tsv")
    with open(file_path, "w") as fp:
        fp.write("foo")
    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "data", file_path] + options
    )
    assert result.exit_code != 0
    assert "Error: Use just one of --nl, --csv or --tsv" == result.output.strip()


def test_insert_replace(db_path, tmpdir):
    test_insert_multiple_with_primary_key(db_path, tmpdir)
    json_path = str(tmpdir / "insert-replace.json")
    db = Database(db_path)
    assert db.table("dogs").count == 20
    insert_replace_dogs = [
        {"id": 1, "name": "Insert replaced 1", "age": 4},
        {"id": 2, "name": "Insert replaced 2", "age": 4},
        {"id": 21, "name": "Fresh insert 21", "age": 6},
    ]
    with open(json_path, "w") as fp:
        fp.write(json.dumps(insert_replace_dogs))
    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "dogs", json_path, "--pk", "id", "--replace"]
    )
    assert result.exit_code == 0, result.output
    assert db.table("dogs").count == 21
    assert (
        list(db.query("select * from dogs where id in (1, 2, 21) order by id"))
        == insert_replace_dogs
    )


def test_insert_truncate(db_path):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "from_json_nl", "-", "--nl", "--batch-size=1"],
        input='{"foo": "bar", "n": 1}\n{"foo": "baz", "n": 2}',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert [
        {"foo": "bar", "n": 1},
        {"foo": "baz", "n": 2},
    ] == list(db.query("select foo, n from from_json_nl"))
    # Truncate and insert new rows
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "from_json_nl",
            "-",
            "--nl",
            "--truncate",
            "--batch-size=1",
        ],
        input='{"foo": "bam", "n": 3}\n{"foo": "bat", "n": 4}',
    )
    assert result.exit_code == 0, result.output
    assert [
        {"foo": "bam", "n": 3},
        {"foo": "bat", "n": 4},
    ] == list(db.query("select foo, n from from_json_nl"))


@pytest.mark.parametrize(
    "input, options",
    (("[]", []), ("id,name\n", ["--csv"]), ("id\tname\n", ["--tsv"]), ("", ["--nl"])),
)
def test_insert_truncate_empty(tmp_path, input, options):
    db_path = str(tmp_path / "items.db")
    db = Database(db_path)
    table = db.table("items").insert({"id": 1, "name": "old"}, pk="id")
    table.create_index(["name"])
    schema, indexes = table.schema, table.indexes
    db.close()

    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "items", "-", "--truncate"] + options, input=input
    )
    assert result.exit_code == 0, result.output
    with Database(db_path) as reopened:
        assert list(reopened.table("items").rows) == []
        assert reopened.table("items").schema == schema
        assert reopened.table("items").indexes == indexes


@pytest.mark.parametrize(
    "payload,options",
    (
        ('""', []),
        ('""', ["--flatten"]),
        ('"not a row"', []),
        ("null", []),
        ("false", []),
        ("42", []),
    ),
)
def test_insert_truncate_rejects_scalar_json(db_path, payload, options):
    with Database(db_path) as db:
        table = db.table("items").insert({"id": 1, "name": "old"}, pk="id")
        table.create_index(["name"])
        schema, indexes = table.schema, table.indexes
    args = ["insert", db_path, "items", "-", "--truncate"] + options
    runner = CliRunner()
    result = runner.invoke(cli.cli, args, input=payload)
    assert result.exit_code == 1, result.output
    assert result.output == "Error: JSON input must be an object or an array\n"
    with Database(db_path) as db:
        table = db.table("items")
        assert list(table.rows) == [{"id": 1, "name": "old"}]
        assert (table.schema, table.indexes) == (schema, indexes)

    result = runner.invoke(cli.cli, args, input='[{"id": 2, "name": "fresh"}]')
    assert result.exit_code == 0, result.output
    with Database(db_path) as db:
        assert list(db.table("items").rows) == [{"id": 2, "name": "fresh"}]


def test_insert_array_of_scalars_with_convert(db_path):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "items", "-", "--convert", '{"value": row}'],
        input="[1, 2]",
    )
    assert result.exit_code == 0, result.output
    with Database(db_path) as db:
        assert list(db.table("items").rows) == [{"value": 1}, {"value": 2}]


def test_insert_alter(db_path, tmpdir):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "from_json_nl", "-", "--nl"],
        input='{"foo": "bar", "n": 1}\n{"foo": "baz", "n": 2}',
    )
    assert result.exit_code == 0, result.output
    # Should get an error with incorrect shaped additional data
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "from_json_nl", "-", "--nl"],
        input='{"foo": "bar", "baz": 5}',
    )
    assert result.exit_code != 0, result.output
    # If we run it again with --alter it should work correctly
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "from_json_nl", "-", "--nl", "--alter"],
        input='{"foo": "bar", "baz": 5}',
    )
    assert result.exit_code == 0, result.output
    # Soundness check the database itself
    db = Database(db_path)
    assert {"foo": str, "n": int, "baz": int} == db.table("from_json_nl").columns_dict
    assert [
        {"foo": "bar", "n": 1, "baz": None},
        {"foo": "baz", "n": 2, "baz": None},
        {"foo": "bar", "baz": 5, "n": None},
    ] == list(db.query("select foo, n, baz from from_json_nl"))


def test_insert_analyze(db_path):
    db = Database(db_path)
    db.table("rows").insert({"foo": "x", "n": 3})
    db.table("rows").create_index(["n"])
    assert "sqlite_stat1" not in db.table_names()
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "rows", "-", "--nl", "--analyze"],
        input='{"foo": "bar", "n": 1}\n{"foo": "baz", "n": 2}',
    )
    assert result.exit_code == 0, result.output
    assert "sqlite_stat1" in db.table_names()


def test_insert_lines(db_path):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "from_lines", "-", "--lines"],
        input='First line\nSecond line\n{"foo": "baz"}',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert [
        {"line": "First line"},
        {"line": "Second line"},
        {"line": '{"foo": "baz"}'},
    ] == list(db.query("select line from from_lines"))


def test_insert_text(db_path):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "from_text", "-", "--text"],
        input='First line\nSecond line\n{"foo": "baz"}',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert [{"text": 'First line\nSecond line\n{"foo": "baz"}'}] == list(
        db.query("select text from from_text")
    )


@pytest.mark.parametrize(
    "options,input",
    (
        ([], '[{"id": "1", "name": "Bob"}, {"id": "2", "name": "Cat"}]'),
        (["--csv", "--no-detect-types"], "id,name\n1,Bob\n2,Cat"),
        (["--nl"], '{"id": "1", "name": "Bob"}\n{"id": "2", "name": "Cat"}'),
    ),
)
def test_insert_convert_json_csv_jsonnl(db_path, options, input):
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "rows", "-", "--convert", '{**row, **{"extra": 1}}']
        + options,
        input=input,
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    rows = list(db.query("select id, name, extra from rows"))
    assert rows == [
        {"id": "1", "name": "Bob", "extra": 1},
        {"id": "2", "name": "Cat", "extra": 1},
    ]


def test_insert_convert_text(db_path):
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "text",
            "-",
            "--text",
            "--convert",
            '{"text": text.upper()}',
        ],
        input="This is text\nwill be upper now",
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    rows = list(db.query('select "text" from "text"'))
    assert rows == [{"text": "THIS IS TEXT\nWILL BE UPPER NOW"}]


def test_insert_convert_text_returning_iterator(db_path):
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "text",
            "-",
            "--text",
            "--convert",
            '({"word": w} for w in text.split())',
        ],
        input="A bunch of words",
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    rows = list(db.query('select "word" from "text"'))
    assert rows == [{"word": "A"}, {"word": "bunch"}, {"word": "of"}, {"word": "words"}]


def test_insert_convert_lines(db_path):
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "all",
            "-",
            "--lines",
            "--convert",
            '{"line": line.upper()}',
        ],
        input="This is text\nwill be upper now",
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    rows = list(db.query('select "line" from "all"'))
    assert rows == [{"line": "THIS IS TEXT"}, {"line": "WILL BE UPPER NOW"}]


def test_insert_convert_row_modifying_in_place(db_path):
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "rows",
            "-",
            "--convert",
            'row["is_chicken"] = True',
        ],
        input='{"name": "Azi"}',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    rows = list(db.query("select name, is_chicken from rows"))
    assert rows == [{"name": "Azi", "is_chicken": 1}]


@pytest.mark.parametrize(
    "convert,expected_value",
    (
        ("0", "0"),
        ('""', "''"),
        ("[]", "[]"),
        ("False", "False"),
    ),
)
def test_insert_convert_falsy_result_is_rejected(db_path, convert, expected_value):
    # A --convert expression that is a statement returns None and is
    # documented to modify row in place. Every other falsy value used to
    # be treated the same way, so the row was inserted unconverted.
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "rows", "-", "--convert", convert],
        input='{"name": "Azi"}',
    )
    assert result.exit_code == 1
    assert result.output == (
        f"Error: Rows must all be dictionaries, got: {expected_value}\n"
    )


def test_insert_convert_returning_none_still_inserts_the_row(db_path):
    # None stays the in-place signal: a --convert that is a bare
    # statement returns it, and the row is inserted as it arrived.
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "rows", "-", "--convert", "None"],
        input='{"name": "Azi"}',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert list(db.query("select * from rows")) == [{"name": "Azi"}]


def test_insert_convert_returning_empty_dict_does_not_insert_the_original(db_path):
    # {} is a dict, so it is accepted - but it used to be discarded as
    # falsy and the unconverted row inserted in its place.
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "rows", "-", "--convert", 'row if row["id"] else {}'],
        input='[{"id": 1, "name": "Azi"}, {"id": 0, "name": "Not me"}]',
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    # no ORDER BY: the empty row sorts first under "order by id"
    assert list(db.query("select * from rows")) == [
        {"id": 1, "name": "Azi"},
        {"id": None, "name": None},
    ]


@pytest.mark.parametrize("convert", ("0", "{}"))
def test_lines_and_json_convert_reject_the_same_falsy_result(db_path, convert):
    # The two input formats run different expressions, so the same
    # --convert code has to behave the same way in both
    for options in ([], ["--lines"]):
        result = CliRunner().invoke(
            cli.cli,
            ["insert", db_path, "rows", "-", *options, "--convert", convert],
            input='{"name": "Azi"}',
        )
        assert result.exit_code == 1, (options, convert, result.output)


@pytest.mark.parametrize(
    "options,expected_error",
    (
        (
            ["--text", "--convert", "1"],
            "Error: --convert must return dict or iterator\n",
        ),
        (["--convert", "1"], "Error: Rows must all be dictionaries, got: 1\n"),
    ),
)
def test_insert_convert_error_messages(db_path, options, expected_error):
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "rows",
            "-",
        ]
        + options,
        input='{"name": "Azi"}',
    )
    assert result.exit_code == 1
    assert result.output == expected_error


def test_insert_streaming_batch_size_1(db_path):
    # https://github.com/simonw/sqlite-utils/issues/364
    # Streaming with --batch-size 1 should commit on each record
    # Can't use CliRunner().invoke() here bacuse we need to
    # run assertions in between writing to process stdin
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "sqlite_utils",
            "insert",
            db_path,
            "rows",
            "-",
            "--nl",
            "--batch-size",
            "1",
        ],
        stdin=subprocess.PIPE,
        stdout=sys.stdout,
    )
    assert proc.stdin is not None
    proc.stdin.write(b'{"name": "Azi"}\n')
    proc.stdin.flush()

    def try_until(expected, timeout=10):
        deadline = time.monotonic() + timeout
        while True:
            rows = list(Database(db_path).table("rows").rows)
            if rows == expected:
                return
            if time.monotonic() > deadline:
                assert False, f"Expected {expected}, got {rows}"
            time.sleep(0.01)

    try_until([{"name": "Azi"}])
    proc.stdin.write(b'{"name": "Suna"}\n')
    proc.stdin.flush()
    try_until([{"name": "Azi"}, {"name": "Suna"}])
    proc.stdin.close()
    proc.wait()
    assert proc.returncode == 0


def test_insert_csv_headers_only(tmpdir):
    """Test that CSV with only header row (no data) works with --detect-types (issue #702)"""
    db_path = str(tmpdir / "test.db")
    csv_path = str(tmpdir / "headers_only.csv")
    with open(csv_path, "w") as fp:
        fp.write("id,name,age\n")
    # Should not crash with --detect-types (which is now the default)
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "data", csv_path, "--csv"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0
    # Table should not exist since there were no data rows
    db = Database(db_path)
    assert not db.table("data").exists()


def test_insert_into_view_errors(tmpdir):
    db_path = str(tmpdir / "test.db")
    db = Database(db_path)
    db.table("t").insert({"id": 1})
    db.create_view("v", "select * from t")
    db.close()
    result = CliRunner().invoke(
        cli.cli, ["insert", db_path, "v", "-"], input='{"id": 2}'
    )
    assert result.exit_code == 1
    assert result.output.strip() == "Error: Table v is actually a view"


def test_insert_csv_detect_types_leaves_existing_table_alone(db_path):
    # Type detection is the default for CSV/TSV inserts, but it must only
    # apply to tables created by this command - transforming a pre-existing
    # table would rewrite its column types and corrupt data such as
    # TEXT zip codes with leading zeros
    db = Database(db_path)
    db.table("places").insert({"name": "Boston", "zip": "01234"})
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "places", "-", "--csv"],
        catch_exceptions=False,
        input="name,zip\nSF,94107",
    )
    assert result.exit_code == 0, result.output
    assert db.table("places").columns_dict["zip"] is str
    assert list(db.table("places").rows) == [
        {"name": "Boston", "zip": "01234"},
        {"name": "SF", "zip": "94107"},
    ]


def test_insert_csv_detect_types_new_table(db_path):
    # A table created by the insert still gets detected types
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "data", "-", "--csv"],
        catch_exceptions=False,
        input="name,age,weight\nCleo,5,12.5",
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert db.table("data").columns_dict == {"name": str, "age": int, "weight": float}


@pytest.mark.parametrize(
    "command,extra_args,input_text,expected_row",
    (
        (
            "insert",
            [],
            "zipcode,score\n01234,9.5\n",
            {"zipcode": "01234", "score": 9.5},
        ),
        (
            "upsert",
            ["--pk", "id"],
            "id,zipcode,score\n1,01234,9.5\n",
            {"id": 1, "zipcode": "01234", "score": 9.5},
        ),
    ),
)
def test_insert_upsert_csv_type_overrides_detected_types(
    db_path, command, extra_args, input_text, expected_row
):
    result = CliRunner().invoke(
        cli.cli,
        [
            command,
            db_path,
            "places",
            "-",
            "--csv",
        ]
        + extra_args
        + [
            "--type",
            "zipcode",
            "text",
        ],
        catch_exceptions=False,
        input=input_text,
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    expected_columns = {"zipcode": str, "score": float}
    if command == "upsert":
        expected_columns = {"id": int, **expected_columns}
    assert db.table("places").columns_dict == expected_columns
    assert list(db.table("places").rows) == [expected_row]


def test_upsert_csv_detect_types_leaves_existing_table_alone(db_path):
    db = Database(db_path)
    db.table("places").insert({"id": 1, "name": "Boston", "zip": "01234"}, pk="id")
    result = CliRunner().invoke(
        cli.cli,
        ["upsert", db_path, "places", "-", "--csv", "--pk", "id"],
        catch_exceptions=False,
        input="id,name,zip\n2,SF,94107",
    )
    assert result.exit_code == 0, result.output
    assert db.table("places").columns_dict["zip"] is str
    assert db.table("places").get(1)["zip"] == "01234"


def test_insert_invalid_pk_clean_error(db_path):
    # An invalid --pk against an existing table should be a clean CLI
    # error, not a raw InvalidColumns traceback
    db = Database(db_path)
    db.table("t").insert({"a": 1})
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "t", "-", "--pk", "badcol"],
        input='{"a": 2}',
    )
    assert result.exit_code == 1
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert result.output.startswith("Error: Invalid primary key column")


# --code tests, see https://github.com/simonw/sqlite-utils/issues/684
CODE_ROWS_FUNCTION = """
def rows():
    yield {"id": 1, "name": "Cleo"}
    yield {"id": 2, "name": "Suna"}
"""

CODE_ROWS_ITERABLE = """
rows = [
    {"id": 1, "name": "Cleo"},
    {"id": 2, "name": "Suna"},
]
"""


@pytest.mark.parametrize("code", (CODE_ROWS_FUNCTION, CODE_ROWS_ITERABLE))
def test_insert_code(tmpdir, code):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "--code", code, "--pk", "id"],
    )
    assert result.exit_code == 0, result.output
    db = Database(db_path)
    assert db.table("creatures").pks == ["id"]
    assert list(db.table("creatures").rows) == [
        {"id": 1, "name": "Cleo"},
        {"id": 2, "name": "Suna"},
    ]


def test_insert_code_from_file(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    code_path = str(tmpdir / "gen.py")
    with open(code_path, "w") as fp:
        fp.write(CODE_ROWS_FUNCTION)
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "--code", code_path],
    )
    assert result.exit_code == 0, result.output
    assert list(Database(db_path).table("creatures").rows) == [
        {"id": 1, "name": "Cleo"},
        {"id": 2, "name": "Suna"},
    ]


def test_upsert_code(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    db = Database(db_path)
    db.table("creatures").insert_all(
        [{"id": 1, "name": "old"}, {"id": 2, "name": "Suna"}], pk="id"
    )
    result = CliRunner().invoke(
        cli.cli,
        ["upsert", db_path, "creatures", "--code", CODE_ROWS_FUNCTION, "--pk", "id"],
    )
    assert result.exit_code == 0, result.output
    assert list(db.table("creatures").rows) == [
        {"id": 1, "name": "Cleo"},
        {"id": 2, "name": "Suna"},
    ]


def test_insert_code_requires_file_or_code(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(cli.cli, ["insert", db_path, "creatures"])
    assert result.exit_code == 1
    assert "Provide either a FILE argument or --code" in result.output


def test_insert_code_mutually_exclusive_with_file(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "-", "--code", CODE_ROWS_FUNCTION],
        input="{}",
    )
    assert result.exit_code == 1
    assert "--code cannot be used with a FILE argument" in result.output


def test_insert_code_rejects_input_format_options(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "--code", CODE_ROWS_FUNCTION, "--csv"],
    )
    assert result.exit_code == 1
    assert "--code cannot be used with input format options" in result.output


def test_insert_code_missing_rows(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "--code", "x = 1"],
    )
    assert result.exit_code == 1
    assert "must define a 'rows' function or iterable" in result.output


def test_insert_code_single_dict(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        [
            "insert",
            db_path,
            "creatures",
            "--code",
            'rows = {"id": 1, "name": "Cleo"}',
            "--pk",
            "id",
        ],
    )
    assert result.exit_code == 0, result.output
    assert list(Database(db_path).table("creatures").rows) == [
        {"id": 1, "name": "Cleo"}
    ]


def test_insert_code_not_iterable(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "--code", "rows = 5"],
    )
    assert result.exit_code == 1
    assert "must define a 'rows' function or iterable" in result.output


def test_insert_code_syntax_error(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "--code", "def rows(:"],
    )
    assert result.exit_code == 1
    assert "Error in --code" in result.output


def test_insert_code_file_not_found(tmpdir):
    db_path = str(tmpdir / "dogs.db")
    result = CliRunner().invoke(
        cli.cli,
        ["insert", db_path, "creatures", "--code", "missing.py"],
    )
    assert result.exit_code == 1
    assert "File not found: missing.py" in result.output
