import pytest

import sqlite_utils
from sqlite_utils import Migrations
from sqlite_utils.db import Table
from sqlite_utils.utils import sqlite3


@pytest.fixture
def migrations():
    migrations = Migrations("test")

    @migrations()
    def m001(db):
        db.table("dogs").insert({"name": "Cleo"})

    @migrations()
    def m002(db):
        db.table("cats").create({"name": str})
        db.execute("insert into dogs (name) values ('Pancakes')")

    return migrations


@pytest.fixture
def migrations_not_ordered_alphabetically():
    # Names order alphabetically in the wrong direction but this
    # should still be applied correctly.
    migrations = Migrations("test")

    @migrations()
    def m002(db):
        db.table("dogs").insert({"name": "Cleo"})

    @migrations()
    def m001(db):
        db.table("cats").create({"name": str})
        db.execute("insert into dogs (name) values ('Pancakes')")

    return migrations


@pytest.fixture
def migrations2():
    migrations = Migrations("test2")

    @migrations()
    def m001(db):
        db.table("dogs2").insert({"name": "Cleo"})

    return migrations


def test_basic(migrations):
    db = sqlite_utils.Database(memory=True)
    assert db.table_names() == []
    migrations.apply(db)
    assert set(db.table_names()) == {"_sqlite_migrations", "dogs", "cats"}


def test_stop_before(migrations):
    db = sqlite_utils.Database(memory=True)
    assert db.table_names() == []
    migrations.apply(db, stop_before="m002")
    assert set(db.table_names()) == {"_sqlite_migrations", "dogs"}
    migrations.apply(db)
    assert set(db.table_names()) == {"_sqlite_migrations", "dogs", "cats"}


def test_two_migration_sets(migrations, migrations2):
    db = sqlite_utils.Database(memory=True)
    assert db.table_names() == []
    migrations.apply(db)
    migrations2.apply(db)
    assert set(db.table_names()) == {"_sqlite_migrations", "dogs", "cats", "dogs2"}


def test_concurrent_apply_skips_a_migration_committed_after_pending_read(
    tmp_path, monkeypatch
):
    migrations = Migrations("deploy")
    calls = []

    @migrations()
    def backfill(db):
        calls.append(db)
        db.table("jobs").insert({"name": "backfill"})

    with sqlite_utils.Database(tmp_path / "deploy.db") as first:
        with sqlite_utils.Database(tmp_path / "deploy.db") as second:
            migrations.ensure_migrations_table(first)
            original_pending = migrations.pending

            def pending(db):
                snapshot = original_pending(db)
                if db is first:
                    # Let the second runner commit before the first uses its snapshot.
                    migrations.apply(second)
                return snapshot

            monkeypatch.setattr(migrations, "pending", pending)
            migrations.apply(first)

            assert calls == [second]
            assert list(first.table("jobs").rows) == [{"name": "backfill"}]
            assert [m.name for m in migrations.applied(first)] == ["backfill"]


def test_concurrent_migration_table_creation(tmp_path, monkeypatch):
    migrations = Migrations("deploy")
    original_exists = Table.exists
    with (
        sqlite_utils.Database(tmp_path / "deploy.db") as first,
        sqlite_utils.Database(tmp_path / "deploy.db") as second,
    ):

        def exists(table):
            result = original_exists(table)
            if (
                not result
                and table.db is first
                and table.name == migrations.migrations_table
            ):
                migrations.ensure_migrations_table(second)
            return result

        monkeypatch.setattr(Table, "exists", exists)
        migrations.ensure_migrations_table(first)

        table = first.table(migrations.migrations_table)
        assert table.pks == ["id"]
        assert [(index.unique, index.columns) for index in table.indexes] == [
            (1, ["migration_set", "name"])
        ]


def test_ensure_migrations_table_completes_interrupted_initialization():
    migrations = Migrations("deploy")
    with sqlite_utils.Database(memory=True) as db:
        table = db.table(migrations.migrations_table)
        table.create(
            {"id": int, "migration_set": str, "name": str, "applied_at": str},
            pk="id",
        )
        assert table.indexes == []

        migrations.ensure_migrations_table(db)

        assert [(index.unique, index.columns) for index in table.indexes] == [
            (1, ["migration_set", "name"])
        ]


def test_apply_does_not_take_write_lock_on_an_unrelated_attached_database(
    tmp_path, migrations
):
    attached = tmp_path / "reference.db"
    with (
        sqlite_utils.Database(tmp_path / "deploy.db") as deploy,
        sqlite_utils.Database(attached) as writer,
    ):
        deploy.execute("ATTACH DATABASE ? AS reference_db", [str(attached)])
        deploy.execute("PRAGMA busy_timeout = 0")
        with writer.atomic():
            writer.execute("CREATE TABLE reference (id INTEGER)")
            migrations.apply(deploy)
        assert [m.name for m in migrations.applied(deploy)] == ["m001", "m002"]


def test_apply_can_be_retried_after_a_write_lock_timeout(tmp_path, migrations):
    path = tmp_path / "deploy.db"
    with (
        sqlite_utils.Database(path) as deploy,
        sqlite_utils.Database(path) as writer,
    ):
        migrations.ensure_migrations_table(deploy)
        deploy.execute("PRAGMA busy_timeout = 0")
        with writer.atomic():
            writer.execute("CREATE TABLE other_work (id INTEGER)")
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                migrations.apply(deploy)
            assert not deploy.conn.in_transaction
            assert migrations.applied(deploy) == []
        migrations.apply(deploy)
        assert [m.name for m in migrations.applied(deploy)] == ["m001", "m002"]


def test_order_does_not_matter(migrations, migrations_not_ordered_alphabetically):
    db1 = sqlite_utils.Database(memory=True)
    db2 = sqlite_utils.Database(memory=True)
    migrations.apply(db1)
    migrations_not_ordered_alphabetically.apply(db2)
    assert db1.schema == db2.schema


def test_applied_at_is_a_string(migrations):
    db = sqlite_utils.Database(memory=True)
    migrations.apply(db)
    applied = migrations.applied(db)
    assert len(applied) == 2
    for migration in applied:
        # applied_at is the TEXT timestamp straight from the
        # _sqlite_migrations table, e.g. "2026-07-04 12:00:00.000000+00:00"
        assert isinstance(migration.applied_at, str)
        assert migration.applied_at.endswith("+00:00")


def test_failing_migration_rolls_back(migrations):
    @migrations()
    def m003(db):
        db.table("birds").create({"name": str})
        db.execute("insert into dogs (name) values ('Dozer')")
        raise ValueError("boom")

    db = sqlite_utils.Database(memory=True)
    with pytest.raises(ValueError):
        migrations.apply(db)
    # m001 and m002 committed before the failure and stay applied
    assert set(db.table_names()) == {"_sqlite_migrations", "dogs", "cats"}
    assert [r["name"] for r in db.table("dogs").rows] == ["Cleo", "Pancakes"]
    assert [m.name for m in migrations.applied(db)] == ["m001", "m002"]
    # Everything m003 did was rolled back and it is still pending
    assert [m.name for m in migrations.pending(db)] == ["m003"]


def test_rerun_after_failure_applies_each_migration_once():
    state = {"fail": True}
    migrations = Migrations("test")

    @migrations()
    def m001(db):
        db.table("dogs").insert({"name": "Cleo"})

    @migrations()
    def m002(db):
        db.table("dogs").insert({"name": "Pancakes"})
        if state["fail"]:
            raise ValueError("boom")

    db = sqlite_utils.Database(memory=True)
    with pytest.raises(ValueError):
        migrations.apply(db)
    state["fail"] = False
    migrations.apply(db)
    # m001 must not have been re-applied, m002 applied exactly once
    assert [r["name"] for r in db.table("dogs").rows] == ["Cleo", "Pancakes"]
    assert [m.name for m in migrations.applied(db)] == ["m001", "m002"]


def test_non_transactional_migration_allows_vacuum(tmpdir):
    path = str(tmpdir / "test.db")
    db = sqlite_utils.Database(path)
    migrations = Migrations("test")

    @migrations()
    def m001(db):
        db.table("dogs").insert({"name": "Cleo"})

    @migrations(transactional=False)
    def m002(db):
        db.execute("VACUUM")

    migrations.apply(db)
    assert [m.name for m in migrations.applied(db)] == ["m001", "m002"]
    db.close()


def test_apply_composes_inside_outer_transaction(migrations):
    db = sqlite_utils.Database(memory=True)
    with pytest.raises(ZeroDivisionError), db.atomic():
        migrations.apply(db)
        raise ZeroDivisionError
    # The outer transaction rolled back, taking the migrations with it
    assert db.table_names() == []


@pytest.mark.parametrize(
    "create_table,pk",
    (
        (
            {
                "migration_set": str,
                "name": str,
                "applied_at": str,
            },
            "name",
        ),
        (
            {
                "migration_set": str,
                "name": str,
                "applied_at": str,
            },
            ("migration_set", "name"),
        ),
    ),
)
def test_upgrades_sqlite_migrations(migrations, create_table, pk):
    db = sqlite_utils.Database(memory=True)
    db.table("_sqlite_migrations").create(create_table, pk=pk)
    assert db.table_names() == ["_sqlite_migrations"]
    assert db.table("_sqlite_migrations").pks == (
        [pk] if isinstance(pk, str) else list(pk)
    )
    migrations.apply(db)
    assert db.table("_sqlite_migrations").pks == ["id"]


def test_pending_and_applied_are_read_only(migrations):
    db = sqlite_utils.Database(memory=True)
    assert [m.name for m in migrations.pending(db)] == ["m001", "m002"]
    assert migrations.applied(db) == []
    # Neither call should have created the tracking table
    assert db.table_names() == []


def test_duplicate_migration_name_errors():
    migrations = Migrations("test")

    @migrations()
    def m001(db):
        pass

    with pytest.raises(ValueError) as ex:

        @migrations(name="m001")
        def m001_again(db):
            pass

    assert "m001" in str(ex.value)


def test_stop_before_applied_migration_errors(migrations):
    # Stopping before a migration that has already been applied is
    # impossible to honor - previously the stop name was only checked
    # against pending migrations, so everything after it was applied
    db = sqlite_utils.Database(memory=True)
    migrations.apply(db, stop_before="m002")  # applies m001 only
    with pytest.raises(ValueError) as ex:
        migrations.apply(db, stop_before="m001")
    assert "m001" in str(ex.value)
    assert "already been applied" in str(ex.value)
    # Nothing else was applied
    assert not db.table("cats").exists()


def test_stop_before_applied_migration_errors_before_any_apply(migrations):
    # The error fires before any pending migration runs, even those that
    # come before the already-applied stop target in registration order
    db = sqlite_utils.Database(memory=True)
    only_second = Migrations("test")

    @only_second()
    def m002(db):
        db.table("cats").create({"name": str})

    only_second.apply(db)  # m002 applied, m001 still pending
    with pytest.raises(ValueError):
        migrations.apply(db, stop_before="m002")
    assert not db.table("dogs").exists()
