from datetime import datetime
from decimal import Decimal
from uuid import UUID

import pytest

from sqlite_utils.db import Index


def test_lookup_new_table(fresh_db):
    species = fresh_db.table("species")
    palm_id = species.lookup({"name": "Palm"})
    oak_id = species.lookup({"name": "Oak"})
    cherry_id = species.lookup({"name": "Cherry"})
    assert palm_id == species.lookup({"name": "Palm"})
    assert oak_id == species.lookup({"name": "Oak"})
    assert cherry_id == species.lookup({"name": "Cherry"})
    assert palm_id != oak_id != cherry_id
    # Ensure the correct indexes were created
    assert [
        Index(
            seq=0,
            name="idx_species_name",
            unique=1,
            origin="c",
            partial=0,
            columns=["name"],
        )
    ] == species.indexes


def test_lookup_new_table_compound_key(fresh_db):
    species = fresh_db.table("species")
    palm_id = species.lookup({"name": "Palm", "type": "Tree"})
    oak_id = species.lookup({"name": "Oak", "type": "Tree"})
    assert palm_id == species.lookup({"name": "Palm", "type": "Tree"})
    assert oak_id == species.lookup({"name": "Oak", "type": "Tree"})
    assert [
        Index(
            seq=0,
            name="idx_species_name_type",
            unique=1,
            origin="c",
            partial=0,
            columns=["name", "type"],
        )
    ] == species.indexes


def test_lookup_adds_unique_constraint_to_existing_table(fresh_db):
    species = fresh_db.table("species", pk="id")
    palm_id = species.insert({"name": "Palm"}).last_pk
    species.insert({"name": "Oak"})
    assert [] == species.indexes
    assert palm_id == species.lookup({"name": "Palm"})
    assert [
        Index(
            seq=0,
            name="idx_species_name",
            unique=1,
            origin="c",
            partial=0,
            columns=["name"],
        )
    ] == species.indexes


def test_lookup_fails_if_constraint_cannot_be_added(fresh_db):
    species = fresh_db.table("species", pk="id")
    species.insert_all([{"id": 1, "name": "Palm"}, {"id": 2, "name": "Palm"}])
    # This will fail because the name column is not unique
    with pytest.raises(Exception, match="UNIQUE constraint failed"):
        species.lookup({"name": "Palm"})


def test_lookup_with_extra_values(fresh_db):
    species = fresh_db.table("species")
    id = species.lookup({"name": "Palm", "type": "Tree"}, {"first_seen": "2020-01-01"})
    assert species.get(id) == {
        "id": 1,
        "name": "Palm",
        "type": "Tree",
        "first_seen": "2020-01-01",
    }
    # A subsequent lookup() should ignore the second dictionary
    id2 = species.lookup({"name": "Palm", "type": "Tree"}, {"first_seen": "2021-02-02"})
    assert id2 == id
    assert species.get(id2) == {
        "id": 1,
        "name": "Palm",
        "type": "Tree",
        "first_seen": "2020-01-01",
    }


def test_lookup_with_extra_insert_parameters(fresh_db):
    other_table = fresh_db.table("other_table")
    other_table.insert({"id": 1, "name": "Name"}, pk="id")
    species = fresh_db.table("species")
    id = species.lookup(
        {"name": "Palm", "type": "Tree"},
        {
            "first_seen": "2020-01-01",
            "make_not_null": 1,
            "fk_to_other": 1,
            "default_is_dog": "cat",
            "extract_this": "This is extracted",
            "convert_to_upper": "upper",
            "make_this_integer": "2",
            "this_at_front": 1,
        },
        pk="renamed_id",
        foreign_keys=(("fk_to_other", "other_table", "id"),),
        column_order=("this_at_front",),
        not_null={"make_not_null"},
        defaults={"default_is_dog": "dog"},
        extracts=["extract_this"],
        conversions={"convert_to_upper": "upper(?)"},
        columns={"make_this_integer": int},
    )
    assert species.schema == (
        'CREATE TABLE "species" (\n'
        '   "renamed_id" INTEGER PRIMARY KEY,\n'
        '   "this_at_front" INTEGER,\n'
        '   "name" TEXT,\n'
        '   "type" TEXT,\n'
        '   "first_seen" TEXT,\n'
        '   "make_not_null" INTEGER NOT NULL,\n'
        '   "fk_to_other" INTEGER REFERENCES "other_table"("id"),\n'
        "   \"default_is_dog\" TEXT DEFAULT 'dog',\n"
        '   "extract_this" INTEGER REFERENCES "extract_this"("id"),\n'
        '   "convert_to_upper" TEXT,\n'
        '   "make_this_integer" INTEGER\n'
        ")"
    )
    assert species.get(id) == {
        "renamed_id": id,
        "this_at_front": 1,
        "name": "Palm",
        "type": "Tree",
        "first_seen": "2020-01-01",
        "make_not_null": 1,
        "fk_to_other": 1,
        "default_is_dog": "cat",
        "extract_this": 1,
        "convert_to_upper": "UPPER",
        "make_this_integer": 2,
    }
    assert species.indexes == [
        Index(
            seq=0,
            name="idx_species_name_type",
            unique=1,
            origin="c",
            partial=0,
            columns=["name", "type"],
        )
    ]


@pytest.mark.parametrize("strict", (False, True))
def test_lookup_new_table_strict(fresh_db, strict):
    fresh_db.table("species").lookup({"name": "Palm"}, strict=strict)
    assert fresh_db.table("species").strict == strict or not fresh_db.supports_strict


def test_lookup_null_value_idempotent(fresh_db):
    # https://github.com/simonw/sqlite-utils/issues/186
    # Repeated lookups of a null value should return the same row,
    # not insert a duplicate row each time
    species = fresh_db.table("species")
    first_id = species.lookup({"name": None})
    second_id = species.lookup({"name": None})
    assert first_id == second_id
    assert list(species.rows) == [{"id": first_id, "name": None}]


@pytest.mark.parametrize(
    "key",
    [
        {"value": UUID(int=42)},
        {"value": Decimal("1.25")},
        {"value": {"name": "Palm"}},
        {"value": datetime(2026, 1, 1, 9, 30)},
        {"value": datetime(2026, 1, 1, 9, 30), "scope": None},
    ],
    ids=["uuid", "decimal", "dict", "datetime", "datetime-with-null"],
)
def test_lookup_converted_values(fresh_db, key):
    # https://github.com/simonw/sqlite-utils/issues/1044
    table = fresh_db.table("things")
    first_id = table.lookup(key)
    assert table.lookup(key) == first_id
    assert table.count == 1


def test_lookup_numpy_scalars(fresh_db):
    np = pytest.importorskip("numpy")
    table = fresh_db.table("things")
    key = {"enabled": np.bool_(True), "number": np.int64(42)}
    first_id = table.lookup(key)
    assert table.lookup(key) == first_id
    assert table.count == 1


def test_lookup_numpy_nan(fresh_db):
    np = pytest.importorskip("numpy")
    table = fresh_db.table("things")
    first_id = table.lookup({"value": np.float32("nan")})
    assert table.lookup({"value": np.float32("nan")}) == first_id


def test_lookup_prefers_current_numpy_storage(fresh_db):
    np = pytest.importorskip("numpy")
    table = fresh_db.table("flags").create({"id": int, "enabled": bool}, pk="id")
    table.insert_all([{"id": 7, "enabled": b"\x01"}, {"id": 8, "enabled": 1}])
    fresh_db.execute("create unique index by_enabled on flags(enabled desc)")
    assert table.lookup({"enabled": np.bool_(True)}) == 8


@pytest.mark.parametrize("number_as_blob", [True, False])
def test_lookup_numpy_legacy_blobs(fresh_db, number_as_blob):
    np = pytest.importorskip("numpy")
    table = fresh_db.table("things").create(
        {"id": int, "enabled": bool, "n": int}, pk="id"
    )
    number = np.int64(42)
    # NumPy numbers were converted to native types before booleans were.
    table.insert(
        {"id": 7, "enabled": b"\x01", "n": number.tobytes() if number_as_blob else 42}
    )
    assert table.lookup({"enabled": np.bool_(True), "n": number}) == 7
    assert table.count == 1


def test_lookup_numpy_legacy_uint64(fresh_db):
    np = pytest.importorskip("numpy")
    number = np.uint64(2**63)
    table = fresh_db.table("things").create({"id": int, "n": int}, pk="id")
    table.insert({"id": 7, "n": number.tobytes()})
    assert table.lookup({"n": number}) == 7


def test_lookup_compound_key_with_null_idempotent(fresh_db):
    species = fresh_db.table("species")
    palm_id = species.lookup({"name": "Palm", "type": None})
    oak_id = species.lookup({"name": "Oak", "type": "Tree"})
    assert palm_id == species.lookup({"name": "Palm", "type": None})
    assert oak_id == species.lookup({"name": "Oak", "type": "Tree"})
    assert palm_id != oak_id
    assert list(species.rows) == [
        {"id": palm_id, "name": "Palm", "type": None},
        {"id": oak_id, "name": "Oak", "type": "Tree"},
    ]
