import pytest
from click.testing import CliRunner

from sqlite_utils import Database, cli


def test_enable_counts_specific_table(fresh_db):
    foo = fresh_db.table("foo")
    assert fresh_db.table_names() == []
    for i in range(10):
        foo.insert({"name": f"item {i}"})
    assert fresh_db.table_names() == ["foo"]
    assert foo.count == 10
    # Now enable counts
    foo.enable_counts()
    assert set(foo.triggers_dict) == {"foo_counts_insert", "foo_counts_delete"}
    assert fresh_db.table_names() == ["foo", "_counts"]
    assert list(fresh_db.table("_counts").rows) == [{"count": 10, "table": "foo"}]
    # Add some items to test the triggers
    for i in range(5):
        foo.insert({"name": f"item {10 + i}"})
    assert foo.count == 15
    assert list(fresh_db.table("_counts").rows) == [{"count": 15, "table": "foo"}]
    # Delete some items
    foo.delete_where("rowid < 7")
    assert foo.count == 9
    assert list(fresh_db.table("_counts").rows) == [{"count": 9, "table": "foo"}]
    foo.delete_where()
    assert foo.count == 0
    assert list(fresh_db.table("_counts").rows) == [{"count": 0, "table": "foo"}]


@pytest.mark.parametrize("table_name", ['reader\'s "books"', "items\n    archive"])
def test_cached_counts_with_ignore(fresh_db, table_name):
    table = fresh_db.table(table_name).create({"id": int}, pk="id")
    table.enable_counts()
    table.insert_all([{"id": 1}, {"id": 1}, {"id": 2}], ignore=True)
    assert table.count == table.execute_count() == 2
    table.insert({"id": 1}, replace=True)
    assert table.count == table.execute_count() == 2
    table.delete(1)
    assert table.count == table.execute_count() == 1


@pytest.mark.parametrize("enable_first", [True, False])
def test_cached_counts_missing_row_with_nested_writes(fresh_db, enable_first):
    table = fresh_db.table("items").create({"id": int}, pk="id")
    if enable_first:
        table.enable_counts()
    fresh_db.executescript("""
        CREATE TRIGGER add_pair AFTER INSERT ON items WHEN new.id = 1 BEGIN
            INSERT INTO items VALUES (2);
        END;
        CREATE TRIGGER remove_pair AFTER DELETE ON items WHEN old.id = 1 BEGIN
            DELETE FROM items WHERE id = 2;
        END;
    """)
    if not enable_first:
        table.enable_counts()

    counts = fresh_db.table("_counts")
    counts.delete("items")
    table.insert({"id": 1}, ignore=True)
    assert table.count == table.execute_count() == 2
    assert fresh_db.cached_counts() == {}
    fresh_db.reset_counts()
    assert fresh_db.cached_counts() == {"items": 2}

    counts.delete("items")
    table.delete(1)
    assert table.count == table.execute_count() == 0
    assert fresh_db.cached_counts() == {}
    fresh_db.reset_counts()
    assert fresh_db.cached_counts() == {"items": 0}
    table.insert({"id": 1}, ignore=True)
    assert fresh_db.cached_counts() == {"items": 2}
    table.delete(1)
    assert fresh_db.cached_counts() == {"items": 0}


@pytest.mark.parametrize(
    "identifier,rename_table", [('"{}"', False), ("[{}]", False), ("[{}]", True)]
)
def test_enable_counts_refreshes_legacy_triggers(fresh_db, identifier, rename_table):
    table = fresh_db.table("items").insert({"id": 1}, pk="id")
    # SQL as stored by older releases, with their respective identifier quoting.
    fresh_db.executescript(
        """CREATE TABLE _counts ("table" TEXT PRIMARY KEY, count INTEGER DEFAULT 0);
INSERT INTO _counts VALUES ('items', 1);
CREATE TRIGGER {trigger} AFTER INSERT ON {items}
BEGIN
    INSERT OR REPLACE INTO {counts}
    VALUES (
        'items',
        COALESCE(
            (SELECT count FROM {counts} WHERE {column} = 'items'),
        0
        ) + 1
    );
END;""".format(
            trigger=identifier.format("items_counts_insert"),
            items=identifier.format("items"),
            counts=identifier.format("_counts"),
            column=identifier.format("table"),
        )
    )
    if rename_table:
        fresh_db.rename_table("items", "items_backup")
        fresh_db.rename_table("items_backup", "items")
    fresh_db.executescript("""
        CREATE TEMP TABLE audit(id INTEGER);
        CREATE TEMP TRIGGER items_counts_insert AFTER INSERT ON main.items BEGIN
            INSERT INTO audit VALUES (new.id);
        END;
    """)
    table.insert({"id": 2}, ignore=True)
    assert fresh_db.cached_counts() == {"items": 1}
    table.enable_counts()
    assert table.count == 2
    table.insert({"id": 3}, ignore=True)
    assert table.count == table.execute_count() == 3
    assert fresh_db.execute("select id from audit order by id").fetchall() == [
        (2,),
        (3,),
    ]


def test_enable_counts_preserves_custom_trigger(fresh_db):
    table = fresh_db.table("items").create({"id": int}, pk="id")
    fresh_db.executescript("""
        CREATE TABLE audit(id INTEGER);
        CREATE TRIGGER items_counts_insert AFTER INSERT ON items BEGIN
            INSERT INTO audit VALUES (new.id);
        END;
    """)
    original = table.triggers_dict["items_counts_insert"]
    table.enable_counts()
    assert table.triggers_dict["items_counts_insert"] == original
    table.insert({"id": 1})
    assert fresh_db.execute("select id from audit").fetchall() == [(1,)]


def test_enable_counts_all_tables(fresh_db):
    foo = fresh_db.table("foo")
    bar = fresh_db.table("bar")
    foo.insert({"name": "Cleo"})
    bar.insert({"name": "Cleo"})
    foo.enable_fts(["name"])
    fresh_db.enable_counts()
    assert set(fresh_db.table_names()) == {
        "foo",
        "bar",
        "foo_fts",
        "foo_fts_data",
        "foo_fts_idx",
        "foo_fts_docsize",
        "foo_fts_config",
        "_counts",
    }
    assert list(fresh_db.table("_counts").rows) == [
        {"count": 1, "table": "foo"},
        {"count": 1, "table": "bar"},
        {"count": 3, "table": "foo_fts_data"},
        {"count": 1, "table": "foo_fts_idx"},
        {"count": 1, "table": "foo_fts_docsize"},
        {"count": 1, "table": "foo_fts_config"},
    ]


@pytest.fixture
def counts_db_path(tmpdir):
    path = str(tmpdir / "test.db")
    db = Database(path)
    db.table("foo").insert({"name": "bar"})
    db.table("bar").insert({"name": "bar"})
    db.table("bar").insert({"name": "bar"})
    db.table("baz").insert({"name": "bar"})
    return path


@pytest.mark.parametrize(
    "extra_args,expected_triggers",
    [
        (
            [],
            [
                "foo_counts_insert",
                "foo_counts_delete",
                "bar_counts_insert",
                "bar_counts_delete",
                "baz_counts_insert",
                "baz_counts_delete",
            ],
        ),
        (
            ["bar"],
            [
                "bar_counts_insert",
                "bar_counts_delete",
            ],
        ),
    ],
)
def test_cli_enable_counts(counts_db_path, extra_args, expected_triggers):
    db = Database(counts_db_path)
    assert list(db.triggers_dict.keys()) == []
    result = CliRunner().invoke(cli.cli, ["enable-counts", counts_db_path] + extra_args)
    assert result.exit_code == 0
    assert list(db.triggers_dict.keys()) == expected_triggers


def test_uses_counts_after_enable_counts(counts_db_path):
    db = Database(counts_db_path)
    logged = []
    with db.tracer(lambda sql, parameters: logged.append((sql, parameters))):
        assert db.table("foo").count == 1
        assert logged == [
            ("select name from sqlite_master where type = 'view'", None),
            ('select count(*) from "foo"', []),
        ]
        logged.clear()
        assert not db.use_counts_table
        db.enable_counts()
        assert db.use_counts_table
        assert db.table("foo").count == 1
    trigger_query = "select name, tbl_name, sql from sqlite_master where type = 'trigger' and tbl_name = ?"
    assert logged == [
        (
            'CREATE TABLE IF NOT EXISTS "_counts"(\n   "table" TEXT PRIMARY KEY,\n   count INTEGER DEFAULT 0\n);',
            None,
        ),
        ("select name from sqlite_master where type = 'table'", None),
        ("select name from sqlite_master where type = 'view'", None),
        ("select name from sqlite_master where type = 'view'", None),
        ("select name from sqlite_master where type = 'view'", None),
        ("select name from sqlite_master where type = 'view'", None),
        ("select sql from sqlite_master where name = ?", ("foo",)),
        ("SELECT quote(:value)", {"value": "foo"}),
        (trigger_query, ("foo",)),
        ("select sql from sqlite_master where name = ?", ("bar",)),
        ("SELECT quote(:value)", {"value": "bar"}),
        (trigger_query, ("bar",)),
        ("select sql from sqlite_master where name = ?", ("baz",)),
        ("SELECT quote(:value)", {"value": "baz"}),
        (trigger_query, ("baz",)),
        ("select sql from sqlite_master where name = ?", ("_counts",)),
        ("select name from sqlite_master where type = 'view'", None),
        ('select "table", count from _counts where "table" in (?)', ["foo"]),
    ]


def test_reset_counts(counts_db_path):
    db = Database(counts_db_path)
    db.table("foo").enable_counts()
    db.table("bar").enable_counts()
    assert db.cached_counts() == {"foo": 1, "bar": 2}
    # Corrupt the value
    db.table("_counts").update("foo", {"count": 3})
    assert db.cached_counts() == {"foo": 3, "bar": 2}
    assert db.table("foo").count == 3
    # Reset them
    db.reset_counts()
    assert db.cached_counts() == {"foo": 1, "bar": 2}
    assert db.table("foo").count == 1


def test_reset_counts_cli(counts_db_path):
    db = Database(counts_db_path)
    db.table("foo").enable_counts()
    db.table("bar").enable_counts()
    assert db.cached_counts() == {"foo": 1, "bar": 2}
    db.table("_counts").update("foo", {"count": 3})
    result = CliRunner().invoke(cli.cli, ["reset-counts", counts_db_path])
    assert result.exit_code == 0
    assert db.cached_counts() == {"foo": 1, "bar": 2}
