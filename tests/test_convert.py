import functools

import pytest

from sqlite_utils.db import BadMultiValues


@pytest.mark.parametrize(
    "columns,fn,expected",
    (
        (
            "title",
            lambda value: value.upper(),
            {"title": "MIXED CASE", "abstract": "Abstract"},
        ),
        (
            ["title", "abstract"],
            lambda value: value.upper(),
            {"title": "MIXED CASE", "abstract": "ABSTRACT"},
        ),
        (
            "title",
            lambda value: {"upper": value.upper(), "lower": value.lower()},
            {
                "title": '{"upper": "MIXED CASE", "lower": "mixed case"}',
                "abstract": "Abstract",
            },
        ),
    ),
)
def test_convert(fresh_db, columns, fn, expected):
    table = fresh_db.table("table")
    table.insert({"title": "Mixed Case", "abstract": "Abstract"})
    table.convert(columns, fn)
    assert list(table.rows) == [expected]


@pytest.mark.parametrize(
    "where,where_args", (("id > 1", None), ("id > :id", {"id": 1}), ("id > ?", [1]))
)
def test_convert_where(fresh_db, where, where_args):
    table = fresh_db.table("table")
    table.insert_all(
        [
            {"id": 1, "title": "One"},
            {"id": 2, "title": "Two"},
        ],
        pk="id",
    )
    table.convert(
        "title", lambda value: value.upper(), where=where, where_args=where_args
    )
    assert list(table.rows) == [{"id": 1, "title": "One"}, {"id": 2, "title": "TWO"}]


def test_convert_handles_falsey_values(fresh_db):
    # Falsey values like 0 should be converted (issue #527)
    table = fresh_db.table("table")
    table.insert_all([{"x": 0}, {"x": 1}])
    assert table.get(1)["x"] == 0
    assert table.get(2)["x"] == 1
    table.convert("x", lambda x: x + 1)
    assert table.get(1)["x"] == 1
    assert table.get(2)["x"] == 2


@pytest.mark.parametrize(
    "drop,expected",
    (
        (False, {"title": "Mixed Case", "other": "MIXED CASE"}),
        (True, {"other": "MIXED CASE"}),
    ),
)
def test_convert_output(fresh_db, drop, expected):
    table = fresh_db.table("table")
    table.insert({"title": "Mixed Case"})
    table.convert("title", lambda v: v.upper(), output="other", drop=drop)
    assert list(table.rows) == [expected]


def test_convert_output_multiple_column_error(fresh_db):
    table = fresh_db.table("table")
    with pytest.raises(ValueError) as excinfo:
        table.convert(["title", "other"], lambda v: v, output="out")
        assert "output= can only be used with a single column" in str(excinfo.value)


@pytest.mark.parametrize(
    "type,expected",
    (
        (int, {"other": 123}),
        (float, {"other": 123.0}),
    ),
)
def test_convert_output_type(fresh_db, type, expected):
    table = fresh_db.table("table")
    table.insert({"number": "123"})
    table.convert("number", lambda v: v, output="other", output_type=type, drop=True)
    assert list(table.rows) == [expected]


def test_convert_multi(fresh_db):
    table = fresh_db.table("table")
    table.insert({"title": "Mixed Case"})
    table.convert(
        "title",
        lambda v: {
            "upper": v.upper(),
            "lower": v.lower(),
            "both": {
                "upper": v.upper(),
                "lower": v.lower(),
            },
        },
        multi=True,
    )
    assert list(table.rows) == [
        {
            "title": "Mixed Case",
            "upper": "MIXED CASE",
            "lower": "mixed case",
            "both": '{"upper": "MIXED CASE", "lower": "mixed case"}',
        }
    ]


def test_convert_multi_where(fresh_db):
    table = fresh_db.table("table")
    table.insert_all(
        [
            {"id": 1, "title": "One"},
            {"id": 2, "title": "Two"},
        ],
        pk="id",
    )
    table.convert(
        "title",
        lambda v: {"upper": v.upper(), "lower": v.lower()},
        multi=True,
        where="id > ?",
        where_args=[1],
    )
    assert list(table.rows) == [
        {"id": 1, "lower": None, "title": "One", "upper": None},
        {"id": 2, "lower": "two", "title": "Two", "upper": "TWO"},
    ]


def test_convert_multi_exception(fresh_db):
    table = fresh_db.table("table")
    table.insert({"title": "Mixed Case"})
    with pytest.raises(BadMultiValues):
        table.convert("title", lambda v: v.upper(), multi=True)


def test_convert_repeated(fresh_db):
    table = fresh_db.table("table")
    col = "num"
    table.insert({col: 1})
    table.convert(col, lambda x: x * 2)
    table.convert(col, lambda _x: 0)
    assert table.get(1) == {col: 0}


def test_convert_repeated_callables_with_same_name(fresh_db):
    # Different callables can share a name: bound methods such as dict.get,
    # or functools.partial objects, which have no __name__ at all
    table = fresh_db.table("places")
    table.insert({"id": 1, "state": "CA", "country": "US"}, pk="id")
    table.convert("state", {"CA": "California"}.get)
    table.convert("country", {"US": "United States"}.get)
    assert table.get(1) == {"id": 1, "state": "California", "country": "United States"}
    table.convert("state", functools.partial("{}!".format))
    table.convert("country", functools.partial("{}?".format))
    assert table.get(1) == {
        "id": 1,
        "state": "California!",
        "country": "United States?",
    }


def test_convert_failure_rolls_back_new_output_column(fresh_db):
    table = fresh_db.table("items")
    table.insert_all([{"id": 1, "number": "12"}, {"id": 2, "number": "invalid"}], pk="id")

    with pytest.raises(Exception):
        table.convert("number", int, output="converted", output_type=int, drop=True)

    assert "converted" not in table.columns_dict
    assert list(table.rows) == [
        {"id": 1, "number": "12"},
        {"id": 2, "number": "invalid"},
    ]


def test_convert_failure_rolls_back_new_output_column_in_outer_transaction(fresh_db):
    table = fresh_db.table("items")
    table.insert_all([{"id": 1, "number": "12"}, {"id": 2, "number": "invalid"}], pk="id")

    with fresh_db.atomic():
        table.insert({"id": 3, "number": "99"})
        with pytest.raises(Exception):
            table.convert("number", int, output="converted", output_type=int, drop=True)

    assert "converted" not in table.columns_dict
    assert list(table.rows) == [
        {"id": 1, "number": "12"},
        {"id": 2, "number": "invalid"},
        {"id": 3, "number": "99"},
    ]

def test_convert_output_where_references_new_column(fresh_db):
    table = fresh_db["measurements"]
    table.insert_all([{"id": 1, "raw": "12"}, {"id": 2, "raw": "23"}], pk="id")

    table.convert("raw", int, output="parsed", output_type=int, where="parsed IS NULL")
    assert list(table.rows) == [
        {"id": 1, "raw": "12", "parsed": 12},
        {"id": 2, "raw": "23", "parsed": 23},
    ]

    table.insert({"id": 3, "raw": "45", "parsed": None})
    table.update(1, {"raw": "999"})
    table.convert("raw", int, output="parsed", output_type=int, where="parsed IS NULL")
    assert list(table.rows) == [
        {"id": 1, "raw": "999", "parsed": 12},
        {"id": 2, "raw": "23", "parsed": 23},
        {"id": 3, "raw": "45", "parsed": 45},
    ]
