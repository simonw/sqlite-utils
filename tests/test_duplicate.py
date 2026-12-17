import datetime
import sqlite3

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


def test_duplicate_copies_create_table_statement(fresh_db):
    fresh_db.execute("CREATE TABLE owners (id INTEGER PRIMARY KEY)")
    fresh_db.execute("""
        CREATE TABLE pets (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            age INTEGER CHECK (age >= 0) DEFAULT 1,
            owner_id INTEGER REFERENCES owners(id)
        )
    """)
    fresh_db.table("owners").insert({"id": 1})
    fresh_db.table("pets").insert({"id": 5, "name": "Cleo", "age": 3, "owner_id": 1})

    copy = fresh_db.table("pets").duplicate("pets_copy")

    assert copy.schema == fresh_db.table("pets").schema.replace(
        "TABLE pets", "TABLE pets_copy"
    )
    assert copy.pks == ["id"]
    assert [(fk.column, fk.other_table) for fk in copy.foreign_keys] == [
        ("owner_id", "owners")
    ]
    assert list(copy.rows) == [{"id": 5, "name": "Cleo", "age": 3, "owner_id": 1}]
    copy.insert({"id": 6, "name": "Pancakes"})
    assert copy.get(6)["age"] == 1
    for bad_row in (
        {"id": 7, "name": "Cleo"},
        {"id": 8, "name": None},
        {"id": 9, "name": "Rex", "age": -1},
    ):
        with pytest.raises(sqlite3.IntegrityError):
            copy.insert(bad_row)


def test_duplicate_preserves_rowids(fresh_db):
    table = fresh_db.table("plain")
    table.insert_all([{"v": "a"}, {"v": "b"}, {"v": "c"}])
    fresh_db.execute("DELETE FROM plain WHERE v = 'a'")

    table.duplicate("plain_copy")

    assert fresh_db.execute("SELECT rowid, v FROM plain_copy").fetchall() == [
        (2, "b"),
        (3, "c"),
    ]


@pytest.mark.parametrize(
    "columns",
    ("rowid TEXT", "rowid TEXT, _rowid_ TEXT", '"ROWID" TEXT, "_Rowid_" TEXT'),
)
def test_duplicate_preserves_rowids_when_aliases_are_shadowed(fresh_db, columns):
    fresh_db.execute(f"CREATE TABLE t ({columns}, v TEXT)")
    fresh_db.execute("INSERT INTO t (oid, v) VALUES (10, 'a'), (30, 'b')")

    fresh_db.table("t").duplicate("t_copy")

    assert fresh_db.execute("SELECT oid, v FROM t_copy").fetchall() == [
        (10, "a"),
        (30, "b"),
    ]


@pytest.mark.skipif(
    sqlite3.sqlite_version_info < (3, 31, 0),
    reason="Generated columns need SQLite 3.31",
)
@pytest.mark.parametrize("kind", ("VIRTUAL", "STORED"))
def test_duplicate_generated_column_named_rowid(fresh_db, kind):
    fresh_db.execute(f"CREATE TABLE t (v INTEGER, rowid AS (v * 2) {kind})")
    fresh_db.execute("INSERT INTO t (_rowid_, v) VALUES (10, 1), (30, 2)")

    fresh_db.table("t").duplicate("t_copy")

    assert fresh_db.execute("SELECT _rowid_, v, rowid FROM t_copy").fetchall() == [
        (10, 1, 2),
        (30, 2, 4),
    ]


def test_duplicate_without_rowid(fresh_db):
    fresh_db.execute("CREATE TABLE tags (k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID")
    fresh_db.table("tags").insert({"k": "a", "v": "one"})

    copy = fresh_db.table("tags").duplicate("tags_copy")

    assert copy.schema.endswith("WITHOUT ROWID")
    assert list(copy.rows) == [{"k": "a", "v": "one"}]


def test_duplicate_strict(fresh_db):
    if not fresh_db.supports_strict:
        pytest.skip("SQLite version does not support strict tables")
    fresh_db.table("t").create({"id": int}, strict=True)

    assert fresh_db.table("t").duplicate("t_copy").strict


@pytest.mark.skipif(
    sqlite3.sqlite_version_info < (3, 31, 0),
    reason="Generated columns need SQLite 3.31",
)
def test_duplicate_generated_columns(fresh_db):
    fresh_db.execute("CREATE TABLE t (a INTEGER, b INTEGER AS (a + 1))")
    fresh_db.table("t").insert({"a": 1})

    fresh_db.table("t").duplicate("t_copy")

    assert fresh_db.execute("SELECT a, b FROM t_copy").fetchall() == [(1, 2)]


def test_duplicate_recreates_indexes_with_new_names(fresh_db):
    fresh_db.execute("CREATE TABLE pets (id INTEGER PRIMARY KEY, name TEXT, age INT)")
    fresh_db.execute("CREATE UNIQUE INDEX idx_pets_name ON pets (name)")
    fresh_db.execute("CREATE INDEX young ON pets (age) WHERE age < 2")
    fresh_db.table("pets").insert({"id": 1, "name": "Cleo", "age": 1})

    copy = fresh_db.table("pets").duplicate("pets_copy")

    assert {index.name for index in fresh_db.table("pets").indexes} == {
        "idx_pets_name",
        "young",
    }
    assert {(index.name, index.unique) for index in copy.indexes} == {
        ("idx_pets_copy_name", 1),
        ("pets_copy_young", 0),
    }
    assert fresh_db.execute(
        "SELECT sql FROM sqlite_master WHERE name = 'pets_copy_young'"
    ).fetchone() == ("CREATE INDEX pets_copy_young ON pets_copy (age) WHERE age < 2",)
    with pytest.raises(sqlite3.IntegrityError):
        copy.insert({"id": 2, "name": "Cleo"})


def test_duplicate_index_name_avoids_existing_names(fresh_db):
    fresh_db.execute("CREATE TABLE pets (id INTEGER PRIMARY KEY, name TEXT)")
    fresh_db.execute("CREATE INDEX idx_pets_name ON pets (name)")
    fresh_db.execute("CREATE TABLE other (name TEXT)")
    fresh_db.execute("CREATE INDEX idx_copy_name ON other (name)")

    copy = fresh_db.table("pets").duplicate("copy")

    assert [index.name for index in copy.indexes] == ["idx_copy_name_2"]


@pytest.mark.parametrize(
    "table,new_name,index_name,expected",
    (
        # Only the idx_{table}_ prefix that create_index() uses is rewritten
        ("users", "users_copy", "idx_users_email", "idx_users_copy_email"),
        ("d", "d_copy", "idx_d_x", "idx_d_copy_x"),
        # Table name appearing elsewhere in the index name is left alone
        ("d", "d_copy", "d_lookup", "d_copy_d_lookup"),
        ("ta", "t2", "idx_status", "t2_idx_status"),
        ("users", "people", "users_by_email", "people_users_by_email"),
        # SQLite identifiers are case-insensitive, but only for ASCII letters
        ("Users", "people", "IDX_USERS_email", "idx_people_email"),
        ("Ä", "b", "idx_ä_x", "b_idx_ä_x"),
        ("İx", "b", "idx_i̇x_x", "b_idx_i̇x_x"),
        # The prefix needs its trailing underscore
        ("t", "u", "idx_t", "u_idx_t"),
        ("t", "u", "idx_tx", "u_idx_tx"),
        ("t", "u", "idx_t_", "idx_u_"),
        ("idx", "z", "idx_idx_x", "idx_z_x"),
        ("idx", "z", "idx_x", "z_idx_x"),
        # Spaces become underscores, as in create_index()
        ("my pets", "c", "idx_my_pets_x", "idx_c_x"),
        ("my pets", "c", "idx_my pets_x", "idx_c_x"),
        ("t", "new pets", "idx_t_x", "idx_new_pets_x"),
        ("t", "new pets", "custom", "new pets_custom"),
        ("t", "naïve 名前", "idx_t_x", "idx_naïve_名前_x"),
        ("t", 'q"uo[te]`', "idx_t_x", 'idx_q"uo[te]`_x'),
    ),
)
def test_duplicate_index_names(fresh_db, table, new_name, index_name, expected):
    fresh_db.execute(f"CREATE TABLE [{table}] (id INTEGER PRIMARY KEY, x TEXT)")
    fresh_db.execute(f"CREATE INDEX [{index_name}] ON [{table}] (x)")

    copy = fresh_db.table(table).duplicate(new_name)

    assert [index.name for index in copy.indexes] == [expected]
    assert [index.name for index in fresh_db.table(table).indexes] == [index_name]


def test_duplicate_index_name_collisions(fresh_db):
    fresh_db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
    fresh_db.execute("CREATE INDEX idx_t_a ON t (a)")
    # Would collide with the name generated for the copy of idx_t_a
    fresh_db.execute("CREATE INDEX idx_u_a ON t (b)")
    # Index names share a namespace with tables, and collide ignoring case
    fresh_db.execute("CREATE TABLE IDX_U_A_2 (x)")

    copy = fresh_db.table("t").duplicate("u")

    assert {(index.name, tuple(index.columns)) for index in copy.indexes} == {
        ("idx_u_a_3", ("a",)),
        ("u_idx_u_a", ("b",)),
    }


def test_duplicate_repeatedly(fresh_db):
    table = fresh_db.table("t")
    table.insert({"id": 1, "a": "x"}, pk="id")
    table.create_index(["a"])
    fresh_db.execute("CREATE INDEX custom ON t (a)")

    for name in ("t2", "t3"):
        table.duplicate(name)
    fresh_db.table("t2").duplicate("t2_2")

    assert {
        table_name: {index.name for index in fresh_db.table(table_name).indexes}
        for table_name in ("t", "t2", "t3", "t2_2")
    } == {
        "t": {"idx_t_a", "custom"},
        "t2": {"idx_t2_a", "t2_custom"},
        "t3": {"idx_t3_a", "t3_custom"},
        "t2_2": {"idx_t2_2_a", "t2_2_t2_custom"},
    }


def test_duplicate_composite_expression_and_partial_indexes(fresh_db):
    fresh_db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
    fresh_db.execute("CREATE UNIQUE INDEX idx_t_a_b ON t (a, b DESC)")
    fresh_db.execute("CREATE INDEX t_lower_a ON t (lower(a)) WHERE b IS NOT NULL")

    copy = fresh_db.table("t").duplicate("u")

    sql = dict(
        fresh_db.execute(
            "SELECT name, sql FROM sqlite_master WHERE tbl_name = 'u' AND type = 'index'"
        ).fetchall()
    )
    assert sql == {
        "idx_u_a_b": "CREATE UNIQUE INDEX idx_u_a_b ON u (a, b DESC)",
        "u_t_lower_a": ("CREATE INDEX u_t_lower_a ON u (lower(a)) WHERE b IS NOT NULL"),
    }
    assert {index.name: index.unique for index in copy.indexes} == {
        "idx_u_a_b": 1,
        "u_t_lower_a": 0,
    }


def test_duplicate_index_created_by_create_index(fresh_db):
    table = fresh_db.table("d")
    table.insert({"id": 1, "x": "a"}, pk="id")
    table.create_index(["x"])

    copy = table.duplicate("d_copy")

    assert [index.name for index in copy.indexes] == ["idx_d_copy_x"]


def test_duplicate_does_not_copy_triggers(fresh_db):
    fresh_db.execute("CREATE TABLE pets (id INTEGER PRIMARY KEY, name TEXT)")
    fresh_db.execute("CREATE TABLE log (name TEXT)")
    fresh_db.execute("""
        CREATE TRIGGER pets_insert AFTER INSERT ON pets
        BEGIN INSERT INTO log VALUES (new.name); END
    """)

    copy = fresh_db.table("pets").duplicate("pets_copy")
    copy.insert({"id": 1, "name": "Cleo"})

    assert copy.triggers == []
    assert fresh_db.table("log").count == 0


def test_duplicate_fts_table_copies_rows(fresh_db):
    fresh_db.table("docs").insert({"title": "hello"})
    fresh_db.table("docs").enable_fts(["title"])

    copy = fresh_db.table("docs_fts").duplicate("docs_fts_copy")

    assert copy.virtual_table_using is None
    assert list(copy.rows) == [{"title": "hello"}]


def test_duplicate_self_referencing_foreign_key_points_at_copy(fresh_db):
    fresh_db.execute("""
        CREATE TABLE nodes (
            id INTEGER PRIMARY KEY,
            parent_id INTEGER REFERENCES nodes(id)
        )
    """)
    fresh_db.table("nodes").insert_all([{"id": 1}, {"id": 2, "parent_id": 1}])

    copy = fresh_db.table("nodes").duplicate("nodes_copy")

    assert [(fk.column, fk.other_table) for fk in copy.foreign_keys] == [
        ("parent_id", "nodes_copy")
    ]
    assert list(copy.rows) == [
        {"id": 1, "parent_id": None},
        {"id": 2, "parent_id": 1},
    ]


def test_duplicate_preserves_autoincrement_sequence(fresh_db):
    fresh_db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)")
    table = fresh_db.table("t")
    table.insert_all([{"v": "a"}, {"v": "b"}, {"v": "c"}])
    fresh_db.execute("DELETE FROM t WHERE id = 3")

    copy = table.duplicate("t_copy")

    assert "AUTOINCREMENT" in copy.schema
    assert copy.insert({"v": "d"}).last_rowid == 4


def test_duplicate_rewrites_table_qualified_columns(fresh_db):
    fresh_db.execute("""
        CREATE TABLE pets (
            age INTEGER CHECK (pets.age >= 0),
            note TEXT DEFAULT 'pets.age'
        )
    """)
    fresh_db.execute('CREATE INDEX young ON pets (age) WHERE "pets".age < 2')
    fresh_db.table("pets").insert({"age": 1})

    copy = fresh_db.table("pets").duplicate("pets_copy")

    assert "CHECK (pets_copy.age >= 0)" in copy.schema
    assert "DEFAULT 'pets.age'" in copy.schema
    assert fresh_db.execute(
        "SELECT sql FROM sqlite_master WHERE name = 'pets_copy_young'"
    ).fetchone() == (
        'CREATE INDEX pets_copy_young ON pets_copy (age) WHERE "pets_copy".age < 2',
    )
    with pytest.raises(sqlite3.IntegrityError):
        copy.insert({"age": -1})


def test_duplicate_names_that_need_quoting(fresh_db):
    table = fresh_db.table("my pets")
    table.insert({"id": 1, "name": "Cleo"}, pk="id")
    table.create_index(["name"])

    copy = table.duplicate('copy "2"')

    assert copy.schema.startswith('CREATE TABLE "copy ""2"""')
    assert copy.pks == ["id"]
    assert [index.name for index in copy.indexes] == ['idx_copy_"2"_name']
    assert list(copy.rows) == [{"id": 1, "name": "Cleo"}]
