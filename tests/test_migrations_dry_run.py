import sqlite3

import pytest

from sqlite_utils import Database, Migrations
from sqlite_utils.db import TransactionError
from sqlite_utils.migrations import (
    DryRunResult,
    MigrationDryRunError,
    _schema_snapshot,
    _shadow_table_names_by_suffix,
    dry_run,
    indent_block,
    schema_migration_source,
)


@pytest.fixture
def db(tmp_path):
    db = Database(tmp_path / "data.db")
    db.table("creatures").insert_all(
        [{"id": 1, "name": "Cleo"}, {"id": 2, "name": "Pancakes"}], pk="id"
    )
    yield db
    db.close()


def _state(db):
    return (_schema_snapshot(db), list(db.execute("select * from creatures")))


def _commit_sql(db):
    db.execute("COMMIT")


def _end_sql(db):
    db.execute("END")


def _rollback_sql(db):
    db.execute("ROLLBACK")


def _conn_commit(db):
    db.conn.commit()


def _conn_rollback(db):
    db.conn.rollback()


def _db_commit(db):
    db.commit()


def _with_conn(db):
    with db.conn:
        db.conn.execute("insert into creatures (name) values ('x')")


def _conn_executescript(db):
    db.conn.executescript("select 1")


# Transaction control done by the sqlite3 module rather than with SQL
_DRIVER_TRANSACTION_CONTROL = {
    _conn_commit,
    _conn_rollback,
    _with_conn,
    _conn_executescript,
}


def _driver_autocommit(db):
    return getattr(db.conn, "autocommit", None) is True


@pytest.mark.parametrize(
    "attempt",
    [
        _commit_sql,
        _end_sql,
        _rollback_sql,
        _conn_commit,
        _conn_rollback,
        _db_commit,
        _with_conn,
        _conn_executescript,
    ],
)
def test_dry_run_blocks_transaction_control(db, attempt):
    before = _state(db)
    with dry_run(db) as state:
        db.table("creatures").insert({"id": 3, "name": "Azi"})
        if attempt in _DRIVER_TRANSACTION_CONTROL and _driver_autocommit(db):
            # Python 3.12+ autocommit=True connections (pytest
            # --sqlite-autocommit) make these no-ops, so no COMMIT or ROLLBACK
            # reaches SQLite and there is nothing to block
            attempt(db)
            assert not state.denied
        else:
            with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
                attempt(db)
            assert state.denied
        assert db.conn.in_transaction
    assert not db.conn.in_transaction
    assert _state(db) == before


def test_dry_run_blocks_cached_commit(db):
    # COMMIT already in the statement cache before the hook was installed
    db.execute("BEGIN")
    db.execute("COMMIT")
    with dry_run(db):
        with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
            db.execute("COMMIT")


def test_dry_run_allows_normal_operations(db):
    before = _state(db)
    with dry_run(db) as state:
        with db.atomic():
            with db.atomic():
                db.table("creatures").insert({"id": 3, "name": "Azi"})
        db.table("dogs").create({"id": int, "name": str}, pk="id")
        db.table("creatures").create_index(["name"])
        db.table("creatures").transform(rename={"name": "title"})
        db.executescript("create table more (id integer); insert into more values (1);")
        assert db.table("more").count == 1
        assert state.denied == []
    assert _state(db) == before
    assert db.table_names() == ["creatures"]


@pytest.mark.parametrize("operation", ["vacuum", "enable_wal"])
def test_dry_run_non_transactional_operations_fail(db, operation):
    with dry_run(db):
        with pytest.raises((sqlite3.OperationalError, TransactionError)):
            if operation == "vacuum":
                db.execute("VACUUM")
            else:
                db.enable_wal()
    assert db.journal_mode != "wal"


def test_dry_run_refuses_open_transaction(db):
    db.begin()
    with pytest.raises(TransactionError):
        with dry_run(db):
            pass
    db.rollback()


def test_dry_run_removes_authorizer(db):
    with dry_run(db):
        pass
    db.execute("BEGIN")
    db.execute("COMMIT")


def test_dry_run_rolls_back_on_error(db):
    before = _state(db)
    with pytest.raises(ZeroDivisionError):
        with dry_run(db):
            db.table("creatures").insert({"id": 3, "name": "Azi"})
            raise ZeroDivisionError
    assert _state(db) == before
    assert not db.conn.in_transaction


def test_dry_run_leaves_file_bytes_unchanged(db, tmp_path):
    db.close()
    path = tmp_path / "data.db"
    before = path.read_bytes()
    db2 = Database(path)
    with dry_run(db2):
        db2.table("creatures").insert_all(
            {"id": i, "name": "x" * 1000} for i in range(3, 2000)
        )
        db2.table("creatures").transform(rename={"name": "title"})
    db2.close()
    assert path.read_bytes() == before


def _migrations():
    migrations = Migrations("test")

    @migrations()
    def create_dogs(db):
        db.table("dogs").insert({"id": 1, "name": "Cleo"}, pk="id")

    @migrations(transactional=False)
    def compact(db):
        db.execute("VACUUM")

    @migrations()
    def add_weight(db):
        db.table("dogs").add_column("weight", float)

    return migrations


def test_apply_dry_run(db):
    before = _state(db)
    result = _migrations().apply(db, dry_run=True)
    assert result == DryRunResult(
        applied=["create_dogs", "add_weight"], skipped=["compact"]
    )
    assert _state(db) == before
    assert "_sqlite_migrations" not in db.table_names()


def test_apply_dry_run_stop_before(db):
    result = _migrations().apply(db, dry_run=True, stop_before="add_weight")
    assert result == DryRunResult(applied=["create_dogs"], skipped=["compact"])


def test_apply_dry_run_only_pending(db):
    migrations = _migrations()
    migrations.apply(db, stop_before="compact")
    result = migrations.apply(db, dry_run=True)
    assert result == DryRunResult(applied=["add_weight"], skipped=["compact"])
    assert db.table("dogs").columns_dict == {"id": int, "name": str}


def test_apply_without_dry_run_returns_none(db):
    assert _migrations().apply(db) is None


def test_apply_dry_run_commit_error(db):
    migrations = Migrations("test")

    @migrations()
    def commits(db):
        db.table("dogs").insert({"id": 1})
        # Not db.conn.commit(), which is a no-op on autocommit=True connections
        db.execute("COMMIT")

    with pytest.raises(MigrationDryRunError) as ex:
        migrations.apply(db, dry_run=True)
    assert str(ex.value) == (
        "Migration 'commits' tried to COMMIT - register it with transactional=False"
    )
    assert "dogs" not in db.table_names()


def test_apply_dry_run_swallowed_denial_still_fails(db):
    migrations = Migrations("test")

    @migrations()
    def sneaky(db):
        try:
            db.execute("COMMIT")
        except sqlite3.DatabaseError:
            pass

    with pytest.raises(MigrationDryRunError, match="tried to COMMIT"):
        migrations.apply(db, dry_run=True)


def test_apply_dry_run_failure(db):
    migrations = Migrations("test")

    @migrations()
    def broken(db):
        db.execute("select * from missing")

    with pytest.raises(MigrationDryRunError) as ex:
        migrations.apply(db, dry_run=True)
    assert str(ex.value) == "Migration 'broken' failed: no such table: missing"
    assert isinstance(ex.value.__cause__, sqlite3.OperationalError)


# Bootstrapping from an existing schema


def _bootstrap_round_trip(source):
    body = schema_migration_source(source)
    namespace: dict = {}
    exec("def step(db):\n" + "\n".join(indent_block(body)), namespace)
    # Applying to the source is a no-op
    before = _schema_snapshot(source)
    namespace["step"](source)
    assert _schema_snapshot(source) == before
    # Applying to an empty database recreates the schema exactly
    empty = Database(memory=True)
    namespace["step"](empty)
    assert _schema_snapshot(empty) == before
    return body


def test_schema_migration_source_round_trip():
    db = Database(memory=True)
    db.table("authors").create({"id": int, "name": str}, pk="id")
    db.table("books").create(
        {"id": int, "title": str, "author_id": int},
        pk="id",
        foreign_keys=[("author_id", "authors", "id")],
        not_null=["title"],
        defaults={"title": "Untitled"},
    )
    db.execute(
        "create table counters (id integer primary key autoincrement, n integer)"
    )
    db.execute("insert into counters (n) values (1)")
    if db.supports_strict:
        db.table("strict_table").create({"id": int, "data": bytes}, strict=True)
    db.table("books").create_index(["title"])
    db.table("books").create_index(["author_id", "title"], unique=True)
    db.create_view("book_titles", "select title from books")
    db.create_view("upper_titles", "select upper(title) from book_titles")
    db.execute(
        "create trigger count_books after insert on books begin "
        "update counters set n = n + 1; end"
    )
    db.table("books").enable_fts(["title"], fts_version="FTS5", create_triggers=True)
    db.table("authors").enable_fts(["name"], fts_version="FTS4")
    db.analyze()
    Migrations("x").ensure_migrations_table(db)

    body = _bootstrap_round_trip(db)
    assert "sqlite_sequence" not in body
    assert "sqlite_stat1" not in body
    assert "_sqlite_migrations" not in body
    assert "books_fts_data" not in body
    assert "authors_fts_segments" not in body
    assert 'CREATE TABLE IF NOT EXISTS "books"' in body
    assert 'CREATE VIRTUAL TABLE IF NOT EXISTS "books_fts"' in body
    assert "CREATE VIEW IF NOT EXISTS" in body
    assert "CREATE TRIGGER IF NOT EXISTS" in body
    assert 'CREATE UNIQUE INDEX IF NOT EXISTS "idx_books_author_id_title"' in body


def test_schema_migration_source_tricky_sql():
    db = Database(memory=True)
    db.execute(
        "create table t (id integer, a text default 'back\\slash', "
        'b text default \'say """hi"""\')'
    )
    db.execute('create view "v" as select "id" from "t"')
    _bootstrap_round_trip(db)


def test_schema_migration_source_empty():
    assert schema_migration_source(Database(memory=True)) == ""


def test_shadow_table_names_by_suffix():
    # Fallback for SQLite versions without PRAGMA table_list
    rows = [
        ("table", "docs", "docs", "CREATE TABLE docs (id)"),
        (
            "table",
            "docs_fts",
            "docs_fts",
            "CREATE VIRTUAL TABLE docs_fts USING FTS5 (a)",
        ),
        ("table", "docs_fts_data", "docs_fts_data", "CREATE TABLE 'docs_fts_data'(id)"),
        ("table", "docs_fts_config", "docs_fts_config", "CREATE TABLE x (k)"),
        ("table", "docs_data", "docs_data", "CREATE TABLE docs_data (id)"),
    ]
    assert _shadow_table_names_by_suffix(rows) == {"docs_fts_data", "docs_fts_config"}
