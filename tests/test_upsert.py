import sqlite3

import pytest

from sqlite_utils import Database
from sqlite_utils.db import PrimaryKeyRequired


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert(use_old_upsert):
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("table")
    table.insert_all([{"id": 1, "name": "Cleo"}], pk="id", replace=True)
    table.upsert({"id": 1, "age": 5}, pk="id", alter=True)
    assert list(table.rows) == [{"id": 1, "name": "Cleo", "age": 5}]
    assert table.last_pk == 1


def test_upsert_all(fresh_db):
    table = fresh_db.table("table")
    table.upsert_all([{"id": 1, "name": "Cleo"}, {"id": 2, "name": "Nixie"}], pk="id")
    table.upsert_all([{"id": 1, "age": 5}, {"id": 2, "age": 5}], pk="id", alter=True)
    assert list(table.rows) == [
        {"id": 1, "name": "Cleo", "age": 5},
        {"id": 2, "name": "Nixie", "age": 5},
    ]
    assert table.last_pk is None


def test_upsert_all_single_column(fresh_db):
    table = fresh_db.table("table")
    table.upsert_all([{"name": "Cleo"}], pk="name")
    assert list(table.rows) == [{"name": "Cleo"}]
    assert table.pks == ["name"]


def test_upsert_all_not_null(fresh_db):
    # https://github.com/simonw/sqlite-utils/issues/538
    fresh_db.table("comments").upsert_all(
        [{"id": 1, "name": "Cleo"}],
        pk="id",
        not_null=["name"],
    )
    assert list(fresh_db.table("comments").rows) == [{"id": 1, "name": "Cleo"}]


def test_upsert_error_if_no_pk(fresh_db):
    table = fresh_db.table("table")
    with pytest.raises(PrimaryKeyRequired):
        table.upsert_all([{"id": 1, "name": "Cleo"}])
    with pytest.raises(PrimaryKeyRequired):
        table.upsert({"id": 1, "name": "Cleo"})


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_empty_record_errors(use_old_upsert):
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("table")
    table.insert({"id": 1, "name": "Cleo"}, pk="id")
    with pytest.raises(PrimaryKeyRequired):
        table.upsert({}, pk="id")
    with pytest.raises(PrimaryKeyRequired):
        table.upsert_all([{}, {}], pk="id")
    # No rows can have been inserted
    assert table.count == 1


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_missing_pk_value_errors(use_old_upsert):
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("table")
    table.insert({"id": 1, "name": "Cleo"}, pk="id")
    # Records that omit the pk column entirely
    with pytest.raises(PrimaryKeyRequired):
        table.upsert_all([{"name": "Pancakes"}, {"name": "Marnie"}], pk="id")
    # A record with an explicit None pk value can never conflict
    with pytest.raises(PrimaryKeyRequired):
        table.upsert({"id": None, "name": "Pancakes"}, pk="id")
    assert list(table.rows) == [{"id": 1, "name": "Cleo"}]


def test_upsert_missing_compound_pk_value_errors(fresh_db):
    table = fresh_db.table("table")
    table.insert({"a": "x", "b": "y", "v": 1}, pk=("a", "b"))
    # Missing one component of the detected compound primary key
    with pytest.raises(PrimaryKeyRequired):
        table.upsert({"a": "x", "v": 2})
    assert list(table.rows) == [{"a": "x", "b": "y", "v": 1}]


def test_upsert_error_if_existing_table_has_no_pk(fresh_db):
    table = fresh_db.create_table("table", {"id": int, "name": str})
    with pytest.raises(PrimaryKeyRequired):
        table.upsert({"id": 1, "name": "Cleo"})


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_uses_compound_pk_from_existing_table(use_old_upsert):
    # https://github.com/simonw/sqlite-utils/issues/629
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    db.execute("""
        create table summary (
            Source text,
            Object text,
            Category text,
            Count integer,
            primary key (Source, Object, Category)
        )
        """)
    table = db.table("summary")
    table.upsert(
        {
            "Source": "Client A",
            "Object": "Accounts",
            "Category": "All",
            "Count": 3,
        }
    )
    assert table.last_pk == ("Client A", "Accounts", "All")
    table.upsert(
        {
            "Source": "Client A",
            "Object": "Accounts",
            "Category": "All",
            "Count": 4,
        }
    )
    assert list(table.rows) == [
        {
            "Source": "Client A",
            "Object": "Accounts",
            "Category": "All",
            "Count": 4,
        }
    ]


def test_upsert_with_hash_id(fresh_db):
    table = fresh_db.table("table")
    table.upsert({"foo": "bar"}, hash_id="pk")
    assert [{"pk": "a5e744d0164540d33b1d7ea616c28f2fa97e754a", "foo": "bar"}] == list(
        table.rows
    )
    assert "a5e744d0164540d33b1d7ea616c28f2fa97e754a" == table.last_pk


@pytest.mark.parametrize("hash_id", (None, "custom_id"))
def test_upsert_with_hash_id_columns(fresh_db, hash_id):
    table = fresh_db.table("table")
    table.upsert({"a": 1, "b": 2, "c": 3}, hash_id=hash_id, hash_id_columns=("a", "b"))
    assert list(table.rows) == [
        {
            hash_id or "id": "4acc71e0547112eb432f0a36fb1924c4a738cb49",
            "a": 1,
            "b": 2,
            "c": 3,
        }
    ]
    assert table.last_pk == "4acc71e0547112eb432f0a36fb1924c4a738cb49"
    table.upsert({"a": 1, "b": 2, "c": 4}, hash_id=hash_id, hash_id_columns=("a", "b"))
    assert list(table.rows) == [
        {
            hash_id or "id": "4acc71e0547112eb432f0a36fb1924c4a738cb49",
            "a": 1,
            "b": 2,
            "c": 4,
        }
    ]


def test_upsert_compound_primary_key(fresh_db):
    table = fresh_db.table("table")
    table.upsert_all(
        [
            {"species": "dog", "id": 1, "name": "Cleo", "age": 4},
            {"species": "cat", "id": 1, "name": "Catbag"},
        ],
        pk=("species", "id"),
    )
    assert table.last_pk is None
    table.upsert({"species": "dog", "id": 1, "age": 5}, pk=("species", "id"))
    assert ("dog", 1) == table.last_pk
    assert [
        {"species": "dog", "id": 1, "name": "Cleo", "age": 5},
        {"species": "cat", "id": 1, "name": "Catbag", "age": None},
    ] == list(table.rows)
    # .upsert_all() with a single item should set .last_pk
    table.upsert_all([{"species": "cat", "id": 1, "age": 5}], pk=("species", "id"))
    assert ("cat", 1) == table.last_pk


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_all_mixed_columns_leaves_omitted_columns_unchanged(use_old_upsert):
    # https://github.com/simonw/sqlite-utils/issues/873
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("dogs")
    table.insert_all(
        [{"id": 1, "name": "Cleo", "age": 5}, {"id": 2, "name": "Nixie", "age": 6}],
        pk="id",
    )
    table.upsert_all(
        [
            {"id": 1, "age": 7},
            {"id": 2, "name": "Nixie II"},
            # A brand new row gets NULL for the columns it omits
            {"id": 3, "name": "Pancakes"},
        ],
        pk="id",
    )
    assert list(table.rows_where(order_by="id")) == [
        {"id": 1, "name": "Cleo", "age": 7},
        {"id": 2, "name": "Nixie II", "age": 6},
        {"id": 3, "name": "Pancakes", "age": None},
    ]


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_existing_row_omitting_not_null_column(use_old_upsert):
    # https://github.com/simonw/sqlite-utils/issues/878
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    dogs = db.table("dogs")
    dogs.insert({"id": 1, "name": "Cleo", "color": "brown"}, pk="id", not_null={"name"})
    dogs.upsert({"id": 1, "color": "black"})
    assert dogs.get(1) == {"id": 1, "name": "Cleo", "color": "black"}
    assert dogs.last_pk == 1


def test_supports_on_conflict_matches_sqlite_version(fresh_db):
    # Upsert arrived in SQLite 3.24.0, but versions before 3.35.0 require an
    # explicit conflict target - the probe must still detect support there
    # https://github.com/simonw/sqlite-utils/issues/976
    version = tuple(int(part) for part in sqlite3.sqlite_version.split("."))
    assert fresh_db.supports_on_conflict == (version >= (3, 24, 0))


def test_upsert_new_row_omitting_not_null_column_errors(fresh_db):
    # A partial upsert that would create a new row must not invent a value
    # for a NOT NULL column - it should fail the constraint
    if not fresh_db.supports_on_conflict:
        pytest.skip("Legacy upsert silently ignores the failed INSERT")
    dogs = fresh_db.table("dogs")
    dogs.insert({"id": 1, "name": "Cleo", "color": "brown"}, pk="id", not_null={"name"})
    with pytest.raises(sqlite3.IntegrityError):
        dogs.upsert({"id": 2, "color": "black"})
    with pytest.raises(sqlite3.IntegrityError):
        dogs.upsert_all([{"id": 1, "color": "black"}, {"id": 2, "color": "black"}])
    # Nothing should have been written by the failed upserts
    assert list(dogs.rows) == [{"id": 1, "name": "Cleo", "color": "brown"}]


def test_upsert_omitting_not_null_column_with_default(fresh_db):
    fresh_db.execute(
        "create table dogs (id integer primary key, "
        "name text not null default 'Unknown', color text)"
    )
    dogs = fresh_db.table("dogs")
    dogs.insert({"id": 1, "name": "Cleo", "color": "brown"})
    dogs.upsert_all([{"id": 1, "color": "black"}, {"id": 2, "color": "white"}])
    assert list(dogs.rows) == [
        {"id": 1, "name": "Cleo", "color": "black"},
        {"id": 2, "name": "Unknown", "color": "white"},
    ]


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_compound_pk_omitting_not_null_column(use_old_upsert):
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    pets = db.table("pets")
    pets.insert_all(
        [
            {"species": "dog", "id": 1, "name": "Cleo", "age": 4},
            {"species": "cat", "id": 1, "name": "Catbag", "age": 2},
        ],
        pk=("species", "id"),
        not_null={"name"},
    )
    pets.upsert({"species": "dog", "id": 1, "age": 5}, pk=("species", "id"))
    assert pets.last_pk == ("dog", 1)
    assert list(pets.rows) == [
        {"species": "dog", "id": 1, "name": "Cleo", "age": 5},
        {"species": "cat", "id": 1, "name": "Catbag", "age": 2},
    ]


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_all_mixed_columns_same_pk_twice(use_old_upsert):
    # Records are applied in order, even when the same pk appears twice
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("dogs")
    table.insert({"id": 1, "name": "Cleo", "age": 5}, pk="id")
    table.upsert_all(
        [
            {"id": 1, "name": "First"},
            {"id": 1, "age": 6},
            {"id": 1, "name": "Second"},
        ],
        pk="id",
    )
    assert list(table.rows) == [{"id": 1, "name": "Second", "age": 6}]


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_all_mixed_columns_across_chunks(use_old_upsert):
    # Columns seen in an earlier chunk must not be nulled out in a later one
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("dogs")
    table.insert_all(
        [{"id": 1, "name": "Cleo", "age": 5}, {"id": 2, "name": "Nixie", "age": 6}],
        pk="id",
    )
    table.upsert_all(
        [{"id": 1, "age": 7}, {"id": 2, "name": "Nixie II"}], pk="id", batch_size=1
    )
    assert list(table.rows_where(order_by="id")) == [
        {"id": 1, "name": "Cleo", "age": 7},
        {"id": 2, "name": "Nixie II", "age": 6},
    ]


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_all_mixed_columns_with_conversions(use_old_upsert):
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("dogs")
    table.insert_all(
        [{"id": 1, "name": "Cleo", "age": 5}, {"id": 2, "name": "Nixie", "age": 6}],
        pk="id",
    )
    table.upsert_all(
        [{"id": 1, "age": 7}, {"id": 2, "name": "nixie ii"}],
        pk="id",
        conversions={"name": "upper(?)"},
    )
    assert list(table.rows_where(order_by="id")) == [
        {"id": 1, "name": "Cleo", "age": 7},
        {"id": 2, "name": "NIXIE II", "age": 6},
    ]


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_all_mixed_columns_with_hash_id(use_old_upsert):
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    table = db.table("dogs")
    table.insert_all(
        [{"name": "Cleo", "age": 5}, {"name": "Nixie", "age": 6}],
        hash_id="pk",
        hash_id_columns=["name"],
    )
    table.upsert_all(
        [{"name": "Cleo", "age": 7}, {"name": "Nixie"}],
        hash_id="pk",
        hash_id_columns=["name"],
    )
    assert [(r["name"], r["age"]) for r in table.rows_where(order_by="name")] == [
        ("Cleo", 7),
        ("Nixie", 6),
    ]


def test_upsert_all_homogeneous_batch_is_single_query(fresh_db):
    if not fresh_db.supports_on_conflict:
        pytest.skip("Needs SQLite 3.24+ for INSERT ... ON CONFLICT")
    table = fresh_db.table("dogs")
    table.insert({"id": 1, "name": "Cleo"}, pk="id")
    queries = table.build_insert_queries_and_params(
        extracts=None,
        chunk=[{"id": 1, "name": "A"}, {"id": 2, "name": "B"}],
        all_columns=["id", "name"],
        hash_id=None,
        hash_id_columns=None,
        upsert=True,
        pk="id",
        not_null=None,
        conversions={},
        num_records_processed=2,
        replace=False,
        ignore=False,
    )
    assert queries == [
        (
            'INSERT INTO "dogs" ("id", "name") VALUES (?, ?), (?, ?) '
            'ON CONFLICT("id") DO UPDATE SET "name" = excluded."name"',
            [1, "A", 2, "B"],
        )
    ]


@pytest.mark.parametrize("use_old_upsert", (False, True))
def test_upsert_all_omitting_not_null_column(use_old_upsert):
    db = Database(memory=True, use_old_upsert=use_old_upsert)
    dogs = db.table("dogs")
    dogs.insert_all(
        [{"id": i, "name": f"Dog {i}", "age": 1} for i in range(1, 251)],
        pk="id",
        not_null={"name"},
    )
    # Different casing for the pk and a conversion on a non-pk column
    dogs.upsert_all(
        [{"ID": i, "age": i, "color": "brown"} for i in range(1, 251)],
        pk="id",
        batch_size=100,
        conversions={"color": "upper(?)"},
        alter=True,
    )
    rows = list(dogs.rows)
    assert len(rows) == 250
    assert rows[0] == {"id": 1, "name": "Dog 1", "age": 1, "color": "BROWN"}
    assert rows[-1] == {"id": 250, "name": "Dog 250", "age": 250, "color": "BROWN"}


def test_upsert_omitting_not_null_column_sql(fresh_db):
    # The subquery is only added when an omitted column is NOT NULL without
    # a default - otherwise the SQL is unchanged
    if not fresh_db.supports_on_conflict:
        pytest.skip("Needs SQLite with ON CONFLICT support")
    dogs = fresh_db.table("dogs")
    dogs.insert({"id": 1, "name": "Cleo", "color": "brown"}, pk="id", not_null={"name"})
    common_args = (None, None, True, "id", None, {}, 1, False, False)
    sql, params = dogs.build_insert_queries_and_params(
        {}, [{"id": 1, "name": "Pancakes"}], ["id", "name"], *common_args
    )[0]
    assert sql == (
        'INSERT INTO "dogs" ("id", "name") VALUES (?, ?) '
        'ON CONFLICT("id") DO UPDATE SET "name" = excluded."name"'
    )
    assert params == [1, "Pancakes"]
    sql, params = dogs.build_insert_queries_and_params(
        {},
        [{"id": 1, "color": "black"}, {"id": 2, "color": "white"}],
        ["id", "color"],
        *common_args,
    )[0]
    assert sql == (
        'INSERT INTO "dogs" ("id", "color", "name") VALUES '
        '(?, ?, (SELECT "name" FROM "dogs" WHERE "id" = ?)), '
        '(?, ?, (SELECT "name" FROM "dogs" WHERE "id" = ?)) '
        'ON CONFLICT("id") DO UPDATE SET "color" = excluded."color"'
    )
    assert params == [1, "black", 1, 2, "white", 2]


def test_upsert_all_mixed_columns_omitting_not_null_column():
    # A record that omits a NOT NULL column other records in the batch supply
    db = Database(memory=True)
    dogs = db.table("dogs")
    dogs.insert_all(
        [
            {"id": 1, "name": "Cleo", "color": "brown"},
            {"id": 2, "name": "Pancakes", "color": "black"},
        ],
        pk="id",
        not_null={"name"},
    )
    dogs.upsert_all(
        [{"id": 1, "color": "white"}, {"id": 2, "name": "Pancakes II"}],
    )
    assert list(dogs.rows_where(order_by="id")) == [
        {"id": 1, "name": "Cleo", "color": "white"},
        {"id": 2, "name": "Pancakes II", "color": "black"},
    ]


def test_upsert_all_looks_up_not_null_columns_once():
    # The schema lookup for #878 should happen once per call, not per chunk
    queries = []
    db = Database(memory=True, tracer=lambda sql, params: queries.append(sql))
    if not db.supports_on_conflict:
        pytest.skip("Needs SQLite 3.24+ for INSERT ... ON CONFLICT")
    dogs = db.table("dogs")
    dogs.insert({"id": 0, "name": "Cleo"}, pk="id", not_null={"name"})

    def table_info_count(batch_size):
        queries.clear()
        dogs.upsert_all(
            [{"id": i, "name": "Dog {}".format(i)} for i in range(50)],
            pk="id",
            batch_size=batch_size,
        )
        return len([q for q in queries if "table_info" in q])

    assert table_info_count(batch_size=5) == table_info_count(batch_size=50)
