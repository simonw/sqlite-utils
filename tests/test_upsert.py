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
