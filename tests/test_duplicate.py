import datetime

import pytest

from sqlite_utils.db import NoTable


def test_duplicate(fresh_db):
    # Create table using native Sqlite statement:
    fresh_db.execute("""CREATE TABLE "table1" (
    "text_col" TEXT,
    "real_col" REAL,
    "int_col" INTEGER,
    "bool_col" INTEGER,
    "datetime_col" TEXT)""")
    # Insert one row of mock data:
    dt = datetime.datetime.now(datetime.timezone.utc)
    data = {
        "text_col": "Cleo",
        "real_col": 3.14,
        "int_col": -255,
        "bool_col": True,
        "datetime_col": str(dt),
    }
    table1 = fresh_db.table("table1")
    row_id = table1.insert(data).last_rowid
    # Duplicate table:
    table2 = table1.duplicate("table2")
    # Ensure data integrity:
    assert data == table2.get(row_id)
    # Ensure schema integrity:
    assert [
        {"name": "text_col", "type": "TEXT"},
        {"name": "real_col", "type": "REAL"},
        {"name": "int_col", "type": "INTEGER"},
        {"name": "bool_col", "type": "INTEGER"},
        {"name": "datetime_col", "type": "TEXT"},
    ] == [{"name": col.name, "type": col.type} for col in table2.columns]


def test_duplicate_fails_if_table_does_not_exist(fresh_db):
    with pytest.raises(NoTable):
        fresh_db.table("not_a_table").duplicate("duplicated")


def test_duplicate_preserves_schema_and_indexes(fresh_db):
    fresh_db.execute("""
        CREATE TABLE pets (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            age INTEGER CHECK (age >= 0) DEFAULT 1
        )
        """)
    fresh_db.execute("CREATE INDEX idx_pets_age ON pets(age)")
    fresh_db.execute(
        "CREATE INDEX idx_pets_name_lower ON pets(lower(name)) WHERE age > 0"
    )
    fresh_db["pets"].insert({"id": 5, "name": "Cleo", "age": 3})

    copy = fresh_db["pets"].duplicate("pets_copy")

    assert copy.pks == ["id"]
    assert fresh_db.execute("PRAGMA table_info(pets)").fetchall() == (
        fresh_db.execute("PRAGMA table_info(pets_copy)").fetchall()
    )
    assert copy.checks == fresh_db["pets"].checks
    assert sorted(
        (index.unique, index.origin, index.partial, tuple(index.columns))
        for index in copy.indexes
    ) == sorted(
        (index.unique, index.origin, index.partial, tuple(index.columns))
        for index in fresh_db["pets"].indexes
    )
    assert copy.count == 1
    assert copy.get(5) == {"id": 5, "name": "Cleo", "age": 3}


def test_duplicate_preserves_strict_and_without_rowid(fresh_db):
    fresh_db.execute(
        "CREATE TABLE strict_table (id INTEGER PRIMARY KEY, name TEXT) STRICT"
    )
    fresh_db.execute(
        "CREATE TABLE without_rowid (id TEXT PRIMARY KEY, value INTEGER) WITHOUT ROWID"
    )
    fresh_db["strict_table"].insert({"id": 1, "name": "Cleo"})
    fresh_db["without_rowid"].insert({"id": "a", "value": 2})

    strict_copy = fresh_db["strict_table"].duplicate("strict_copy")
    without_rowid_copy = fresh_db["without_rowid"].duplicate("without_rowid_copy")

    assert strict_copy.strict is True
    assert strict_copy.pks == ["id"]
    assert list(strict_copy.rows) == [{"id": 1, "name": "Cleo"}]
    assert "WITHOUT ROWID" in " ".join(without_rowid_copy.schema.upper().split())
    assert without_rowid_copy.pks == ["id"]
    assert list(without_rowid_copy.rows) == [{"id": "a", "value": 2}]


def test_duplicate_preserves_foreign_keys(fresh_db):
    fresh_db.execute("CREATE TABLE authors (id INTEGER PRIMARY KEY, name TEXT)")
    fresh_db.execute(
        "CREATE TABLE books (id INTEGER PRIMARY KEY, author_id INTEGER "
        "REFERENCES authors(id) ON DELETE CASCADE)"
    )
    fresh_db["authors"].insert({"id": 1, "name": "Ursula"})
    fresh_db["books"].insert({"id": 2, "author_id": 1})

    copy = fresh_db["books"].duplicate("books_copy")

    assert [
        (fk.columns, fk.other_table, fk.other_columns, fk.on_delete)
        for fk in copy.foreign_keys
    ] == [(("author_id",), "authors", ("id",), "CASCADE")]
    assert list(copy.rows) == [{"id": 2, "author_id": 1}]


def test_duplicate_preserves_rowid_values(fresh_db):
    fresh_db.execute("CREATE TABLE items (value TEXT)")
    fresh_db.execute(
        "INSERT INTO items(rowid, value) VALUES (10, 'first'), (20, 'second')"
    )

    copy = fresh_db["items"].duplicate("items_copy")

    assert fresh_db.execute(
        "SELECT rowid, value FROM items_copy ORDER BY rowid"
    ).fetchall() == [(10, "first"), (20, "second")]
    assert copy.pks == ["rowid"]
