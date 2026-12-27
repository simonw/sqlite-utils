import ast
import contextlib
import datetime
import io
import keyword
import os
import pathlib
import re
import tempfile
import tokenize
from collections.abc import Callable, Generator, Iterable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol, TypeVar, cast

from sqlite_utils.db import TransactionError

if TYPE_CHECKING:
    from sqlite_utils.db import Database, Table


class _MigrationFunction(Protocol):
    __name__: str

    def __call__(self, db: "Database", /) -> None: ...


_MigrationFunctionT = TypeVar("_MigrationFunctionT", bound=_MigrationFunction)


class Migrations:
    migrations_table = "_sqlite_migrations"

    @dataclass
    class _Migration:
        name: str
        fn: _MigrationFunction
        transactional: bool = True

    @dataclass
    class _AppliedMigration:
        name: str
        # A string timestamp such as "2026-07-04 12:00:00.000000+00:00" -
        # stored as TEXT in the _sqlite_migrations table
        applied_at: str

    def __init__(self, name: str):
        """
        :param name: The name of the migration set. This should be unique.
        """
        self.name = name
        self._migrations: list[Migrations._Migration] = []

    def __call__(
        self, *, name: str | None = None, transactional: bool = True
    ) -> Callable[[_MigrationFunctionT], _MigrationFunctionT]:
        """
        :param name: The name to use for this migration - if not provided,
          the name of the function will be used.
        :param transactional: If ``True`` (the default) the migration and the
          record of it having been applied are wrapped in a transaction, which
          will be rolled back if the migration raises an exception. Pass
          ``False`` for migrations that cannot run inside a transaction, for
          example those that execute ``VACUUM``.
        """

        def inner(func: _MigrationFunctionT) -> _MigrationFunctionT:
            migration_name = name or func.__name__
            if any(m.name == migration_name for m in self._migrations):
                raise ValueError(
                    f"Migration '{migration_name}' is already registered in set '{self.name}'"
                )
            self._migrations.append(
                self._Migration(migration_name, func, transactional)
            )
            return func

        return inner

    def pending(self, db: "Database") -> list["Migrations._Migration"]:
        """
        Return a list of pending migrations.

        This is a read-only operation - it does not write to the database.
        """
        already_applied = {migration.name for migration in self.applied(db)}
        return [
            migration
            for migration in self._migrations
            if migration.name not in already_applied
        ]

    def applied(self, db: "Database") -> list["Migrations._AppliedMigration"]:
        """
        Return a list of applied migrations, in the order they were applied.

        This is a read-only operation - it does not write to the database.
        """
        table = _table(db, self.migrations_table)
        if not table.exists():
            return []
        return [
            self._AppliedMigration(name=row["name"], applied_at=row["applied_at"])
            for row in table.rows_where(
                "migration_set = ?", [self.name], order_by="rowid"
            )
        ]

    def apply(
        self,
        db: "Database",
        *,
        stop_before: str | Iterable[str] | None = None,
        dry_run: bool = False,
    ) -> "DryRunResult | None":
        """
        Apply any pending migrations to the database.

        Each migration runs inside a transaction, together with the record of
        it having been applied - if the migration raises an exception its
        changes are rolled back, no record is written and the migration stays
        pending. Migrations registered with ``transactional=False`` run
        outside of a transaction.

        :param stop_before: Stop before applying the migration with this name,
          or any of these names
        :param dry_run: Apply pending migrations inside a transaction that is
          always rolled back, then return a :class:`DryRunResult` describing
          what would have been applied. Migrations registered with
          ``transactional=False`` cannot be dry run and are skipped.
        :raises ValueError: if a ``stop_before`` name matches a migration in
          this set that has already been applied - stopping before it is
          impossible to honor, and no pending migrations are applied
        :raises MigrationDryRunError: if ``dry_run=True`` and a migration fails
        """
        stop_before_names = self._stop_before_names(db, stop_before)
        if dry_run:
            result = DryRunResult()
            with _dry_run_context(db) as state:
                applied, skipped = self._apply_dry_run(db, state, stop_before_names)
            result.applied.extend(applied)
            result.skipped.extend(skipped)
            return result
        self.ensure_migrations_table(db)
        for migration in self.pending(db):
            name = migration.name
            if name in stop_before_names:
                return None
            if migration.transactional:
                with db.atomic():
                    migration.fn(db)
                    self._record_applied(db, name)
            else:
                migration.fn(db)
                self._record_applied(db, name)

        return None

    def _stop_before_names(
        self, db: "Database", stop_before: str | Iterable[str] | None
    ) -> set[str]:
        if stop_before is None:
            stop_before_names = set()
        elif isinstance(stop_before, str):
            stop_before_names = {stop_before}
        else:
            stop_before_names = set(stop_before)
        # A stop_before naming an already-applied migration cannot be
        # honored - error rather than applying everything after it. Names
        # not in this set at all are ignored, because unqualified CLI
        # values are offered to every migration set
        already_applied = stop_before_names.intersection(
            migration.name for migration in self.applied(db)
        )
        if already_applied:
            raise ValueError(
                "Cannot stop before migration{} {} in set '{}' - already "
                "been applied".format(
                    "s" if len(already_applied) > 1 else "",
                    ", ".join(sorted(already_applied)),
                    self.name,
                )
            )
        return stop_before_names

    def _apply_dry_run(
        self,
        db: "Database",
        state: "DryRun",
        stop_before_names: Iterable[str] = (),
    ) -> tuple[list[str], list[str]]:
        """
        Apply pending migrations inside an open :func:`dry_run` block.

        Returns ``(applied, skipped)`` lists of migration names.
        """
        stop_before_names = set(stop_before_names)
        applied: list[str] = []
        skipped: list[str] = []
        self.ensure_migrations_table(db)
        for migration in self.pending(db):
            name = migration.name
            if name in stop_before_names:
                break
            if not migration.transactional:
                skipped.append(name)
                continue

            def run(migration=migration):
                migration.fn(db)
                self._record_applied(db, migration.name)

            run_in_dry_run(db, state, name, run)
            applied.append(name)
        return applied, skipped

    def _record_applied(self, db: "Database", name: str):
        _table(db, self.migrations_table).insert(
            {
                "migration_set": self.name,
                "name": name,
                "applied_at": str(datetime.datetime.now(datetime.timezone.utc)),
            }
        )

    def ensure_migrations_table(self, db: "Database"):
        """
        Ensure the _sqlite_migrations table exists and has the correct schema.
        """
        table = _table(db, self.migrations_table)
        if not table.exists():
            table.create(
                {
                    "id": int,
                    "migration_set": str,
                    "name": str,
                    "applied_at": str,
                },
                pk="id",
            )
            table.create_index(["migration_set", "name"], unique=True)
        elif table.pks != ["id"]:
            table.transform(pk="id")
            unique_indexes = {tuple(index.columns) for index in table.indexes}
            if ("migration_set", "name") not in unique_indexes:
                table.create_index(["migration_set", "name"], unique=True)

    def __repr__(self):
        return "<Migrations '{}': [{}]>".format(
            self.name, ", ".join(m.name for m in self._migrations)
        )


def _table(db: "Database", name: str) -> "Table":
    return cast("Table", db[name])


# Dry runs


class MigrationDryRunError(Exception):
    "A migration failed while being applied inside a dry run"


@dataclass
class DryRunResult:
    """
    Returned by ``Migrations.apply(db, dry_run=True)``.
    """

    #: Names of migrations that ran and were then rolled back
    applied: list[str] = field(default_factory=list)
    #: Names of migrations registered with ``transactional=False``, which
    #: cannot be dry run and were not run
    skipped: list[str] = field(default_factory=list)


@dataclass
class DryRun:
    """
    Yielded by :func:`dry_run`. ``denied`` lists the transaction control
    statements (``BEGIN``, ``COMMIT`` or ``ROLLBACK``) that code inside the
    block attempted and that were blocked.
    """

    denied: list[str] = field(default_factory=list)


# Action and return codes from sqlite3.h - not every sqlite3 module that
# sqlite-utils can run against exposes these as constants
_SQLITE_OK = 0
_SQLITE_DENY = 1
_SQLITE_TRANSACTION = 22


@contextlib.contextmanager
def dry_run(db: "Database") -> Generator[DryRun, None, None]:
    """
    Run a block inside a transaction that is always rolled back.

    While the block runs, an authorizer installed on the connection denies any
    attempt to ``BEGIN``, ``COMMIT`` or ``ROLLBACK``, so code inside the block
    cannot end the transaction early. Savepoints - and so nested
    ``db.atomic()`` blocks - work as normal.

    Any authorizer previously installed with ``db.conn.set_authorizer()`` is
    replaced and then removed.

    :raises TransactionError: if a transaction is already open
    """
    if db.conn.in_transaction:
        raise TransactionError("Cannot start a dry run while a transaction is open")
    db.begin()
    state = DryRun()

    def authorizer(action, arg1, arg2, db_name, source):
        if action == _SQLITE_TRANSACTION:
            state.denied.append((arg1 or "transaction").upper())
            return _SQLITE_DENY
        return _SQLITE_OK

    db.conn.set_authorizer(authorizer)
    try:
        yield state
    finally:
        # The authorizer would block our own ROLLBACK, so remove it first
        db.conn.set_authorizer(None)
        db.rollback()


_dry_run_context = dry_run


def run_in_dry_run(
    db: "Database", state: DryRun, label: str, fn: Callable[[], Any]
) -> None:
    """
    Run ``fn()`` as one migration step inside an open :func:`dry_run` block,
    turning any failure into a :class:`MigrationDryRunError`.
    """
    denied_before = len(state.denied)

    def denied_error() -> MigrationDryRunError:
        return MigrationDryRunError(
            f"Migration '{label}' tried to {state.denied[denied_before]} - "
            "register it with transactional=False"
        )

    def escaped_error() -> MigrationDryRunError:
        return MigrationDryRunError(
            f"Migration '{label}' ended the dry run transaction - "
            "the database may have been modified"
        )

    try:
        with db.atomic():
            fn()
    except Exception as ex:
        if len(state.denied) > denied_before:
            raise denied_error() from ex
        if not db.conn.in_transaction:
            raise escaped_error() from ex
        raise MigrationDryRunError(f"Migration '{label}' failed: {ex}") from ex
    if len(state.denied) > denied_before:
        # The migration caught the "not authorized" error itself
        raise denied_error()
    if not db.conn.in_transaction:  # pragma: no cover
        # Should be unreachable - a second line of defence
        raise escaped_error()


# Bootstrapping a migration from an existing schema

_SCHEMA_PREFIXES = (
    "CREATE VIRTUAL TABLE ",
    "CREATE UNIQUE INDEX ",
    "CREATE TABLE ",
    "CREATE INDEX ",
    "CREATE VIEW ",
    "CREATE TRIGGER ",
)
_SHADOW_TABLE_SUFFIXES = (
    "_data",
    "_idx",
    "_content",
    "_docsize",
    "_config",
    "_segments",
    "_segdir",
    "_stat",
)


def _shadow_table_names(
    db: "Database", rows: Sequence[tuple[str, str, str, str]]
) -> set[str]:
    # PRAGMA table_list reports shadow tables directly on SQLite 3.37+.
    # Older versions silently ignore the unknown pragma and return nothing.
    try:
        table_list = db.execute("PRAGMA main.table_list").fetchall()
    except Exception:
        table_list = []
    if table_list:
        return {row[1] for row in table_list if row[2] == "shadow"}
    return _shadow_table_names_by_suffix(rows)


def _shadow_table_names_by_suffix(
    rows: Sequence[tuple[str, str, str, str]],
) -> set[str]:
    virtual_tables = [
        row[1]
        for row in rows
        if row[0] == "table" and row[3].upper().startswith("CREATE VIRTUAL TABLE ")
    ]
    candidates = {
        virtual_table + suffix
        for virtual_table in virtual_tables
        for suffix in _SHADOW_TABLE_SUFFIXES
    }
    return {row[1] for row in rows if row[0] == "table" and row[1] in candidates}


def _bootstrap_rows(db: "Database") -> list[tuple[str, str, str, str]]:
    rows: list[tuple[str, str, str, str]] = [
        (row[0], row[1], row[2], row[3])
        for row in db.execute(
            "select type, name, tbl_name, sql from sqlite_master "
            "where sql is not null order by rowid"
        ).fetchall()
    ]
    shadow = _shadow_table_names(db, rows)
    return [
        row
        for row in rows
        if not row[1].startswith("sqlite_")
        and not row[2].startswith("sqlite_")
        and Migrations.migrations_table not in (row[1], row[2])
        and row[1] not in shadow
    ]


def _if_not_exists(sql: str) -> str:
    for prefix in _SCHEMA_PREFIXES:
        if sql.upper().startswith(prefix):
            return sql[: len(prefix)] + "IF NOT EXISTS " + sql[len(prefix) :]
    raise ValueError(f"Unexpected SQL in sqlite_master: {sql[:60]!r}")


def _sql_string_literal(sql: str) -> str:
    # The ; ends the statement, so SQLite stores the SQL without the newline
    # that follows it - CREATE INDEX would otherwise keep trailing whitespace
    sql += ";"
    if '"""' in sql or "\\" in sql or "\r" in sql:
        return _render_str(sql)
    if any(ord(c) < 32 and c not in "\n\t" for c in sql):
        return _render_str(sql)
    # A triple-quoted string keeps the SQL readable and exact
    return '"""\n' + sql + '\n"""'


def schema_migration_source(db: "Database") -> str:
    """
    Return Python source for the body of a migration function that recreates
    the schema of ``db``: every table, index, view and trigger, each created
    with ``IF NOT EXISTS`` so the migration does nothing where the objects
    already exist.

    The SQL is taken from ``sqlite_master``. Internal ``sqlite_`` tables, the
    ``_sqlite_migrations`` table and the shadow tables of virtual tables are
    skipped. No rows are copied.

    Returns an empty string if the database has no schema.
    """
    statements = []
    for _type, _name, _tbl_name, sql in _bootstrap_rows(db):
        statements.append(
            "db.execute({})".format(_sql_string_literal(_if_not_exists(sql)))
        )
    return "\n".join(statements)


def _schema_snapshot(db: "Database") -> list[tuple[str, str, str]]:
    """
    Schema of db for comparisons, ignoring the migrations table and internal
    tables such as ``sqlite_stat1``
    """
    return sorted(
        (row[0], row[1], row[3])
        for row in db.execute(
            "select type, name, tbl_name, sql from sqlite_master where sql is not null"
        ).fetchall()
        if Migrations.migrations_table not in (row[1], row[2])
        and not row[1].startswith("sqlite_")
    )


# Writing migrations files


@dataclass
class _ParsedSet:
    variable: str
    name: str | None

    @property
    def label(self) -> str:
        return self.name if self.name is not None else self.variable


@dataclass
class _ParsedMigration:
    set_variable: str
    name: str
    node: ast.FunctionDef


@dataclass
class _Parsed:
    sets: list[_ParsedSet]
    migrations: list[_ParsedMigration]
    top_level_names: set[str]
    last_import_end: int | None
    docstring_end: int | None


_LINE_RE = re.compile(r"[^\r\n]*(?:\r\n|\r|\n)|[^\r\n]+\Z")


def _split_lines(text: str) -> list[str]:
    "Split text into lines, keeping each line's ending, counting lines as Python does"
    return _LINE_RE.findall(text)


def _is_migrations_call(node: ast.expr) -> bool:
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    return (isinstance(func, ast.Name) and func.id == "Migrations") or (
        isinstance(func, ast.Attribute) and func.attr == "Migrations"
    )


def _constant_str(node: ast.expr | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _bound_names(node: ast.stmt) -> set[str]:
    names: set[str] = set()
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        names.add(node.name)
    elif isinstance(node, (ast.Import, ast.ImportFrom)):
        for alias in node.names:
            names.add(alias.asname or alias.name.split(".")[0])
    elif isinstance(node, ast.Assign):
        for target in node.targets:
            names.update(
                sub.id for sub in ast.walk(target) if isinstance(sub, ast.Name)
            )
    elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
        names.update(
            sub.id for sub in ast.walk(node.target) if isinstance(sub, ast.Name)
        )
    return names


_STRING_START_TOKENS = {
    getattr(tokenize, name)
    for name in ("FSTRING_START", "TSTRING_START")
    if hasattr(tokenize, name)
}
_STRING_END_TOKENS = {
    getattr(tokenize, name)
    for name in ("FSTRING_END", "TSTRING_END")
    if hasattr(tokenize, name)
}


def indent_block(text: str, prefix: str = "    ") -> list[str]:
    """
    Indent each line of a block of Python source, leaving the continuation
    lines of multi-line strings alone so their values do not change.
    """
    lines = text.split("\n")
    inside_strings: set[int] = set()
    # Rows of f-strings (3.12+) and t-strings (3.14+), which are split into
    # several tokens rather than a single STRING token
    start_rows: list[int] = []
    try:
        for token in tokenize.generate_tokens(io.StringIO(text).readline):
            if token.type == tokenize.STRING:
                start_row = token.start[0]
            elif token.type in _STRING_START_TOKENS:
                start_rows.append(token.start[0])
                continue
            elif token.type in _STRING_END_TOKENS and start_rows:
                start_row = start_rows.pop()
            else:
                continue
            # Rows are 1-based, so continuation lines start+1 to end are
            # 0-based indexes start to end-1
            inside_strings.update(range(start_row, token.end[0]))
    except (tokenize.TokenError, SyntaxError):
        pass
    return [
        line if (i in inside_strings or not line.strip()) else prefix + line
        for i, line in enumerate(lines)
    ]


def _check_statements(statements: Sequence[str]) -> None:
    """Reject a single string, which would otherwise be read as its characters."""
    if isinstance(statements, str):
        raise TypeError(
            "statements must be a sequence of statements, not a single string - "
            "pass it in a list, for example ['db[\"table\"].create({...})']"
        )


def function_name_for(name: str) -> str:
    "A valid Python function name for a migration name"
    if name.isidentifier() and not keyword.iskeyword(name):
        return name
    # A regex word character such as ² need not be valid in an identifier.
    # The prefix lets us test each character as a continuation, including digits.
    return "m_" + "".join(c if ("_" + c).isidentifier() else "_" for c in name)


def _render_str(value: str) -> str:
    "repr() for a string, preferring double quotes"
    rendered = repr(value)
    if rendered.startswith("'") and '"' not in value and "'" not in value:
        rendered = '"' + rendered[1:-1] + '"'
    return rendered


class MigrationsFile:
    """
    Read a ``migrations.py`` file and add migrations to it.

    Changes are made as text splices at line numbers found by parsing the file
    with ``ast``, so comments, formatting and hand-written migrations are kept
    exactly as they were. Nothing is written to disk until :meth:`write` is
    called.

    :param path: Path to the file, which does not need to exist yet
    """

    def __init__(self, path: str | os.PathLike):
        self.path = pathlib.Path(path)
        self.exists = self.path.exists()
        original = ""
        if self.exists:
            with open(self.path, encoding="utf-8", newline="") as fp:
                original = fp.read()
        # Keep any UTF-8 BOM out of the source so it parses, but write it back
        self._bom = "\ufeff" if original.startswith("\ufeff") else ""
        original = original.removeprefix("\ufeff")
        self._lines = _split_lines(original)
        match = re.search(r"\r\n|\r|\n", original)
        self._newline = match.group(0) if match else "\n"
        #: Variable name of the migration set changed by the last operation
        self.last_set_variable: str | None = None
        #: Function name of the migration changed by the last operation
        self.last_function: str | None = None

    # Reading

    def source(self) -> str:
        "The current contents of the file, including any changes"
        return "".join(self._lines)

    def _parse(self) -> _Parsed:
        try:
            tree = ast.parse(self.source(), filename=str(self.path))
        except SyntaxError as ex:
            raise ValueError(f"Could not parse {self.path}: {ex}") from ex
        sets: list[_ParsedSet] = []
        top_level_names: set[str] = set()
        last_import_end = None
        docstring_end = None
        for i, node in enumerate(tree.body):
            top_level_names.update(_bound_names(node))
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                last_import_end = node.end_lineno
            if (
                i == 0
                and isinstance(node, ast.Expr)
                and _constant_str(node.value) is not None
            ):
                docstring_end = node.end_lineno
            target: ast.expr | None = None
            if isinstance(node, ast.Assign) and len(node.targets) == 1:
                target = node.targets[0]
            elif isinstance(node, ast.AnnAssign):
                # migrations: Migrations = Migrations("app")
                target = node.target
            if (
                isinstance(target, ast.Name)
                and isinstance(node, (ast.Assign, ast.AnnAssign))
                and isinstance(node.value, ast.Call)
                and _is_migrations_call(node.value)
            ):
                call = node.value
                name = _constant_str(call.args[0]) if call.args else None
                for kw in call.keywords:
                    if kw.arg == "name":
                        name = _constant_str(kw.value)
                sets.append(_ParsedSet(target.id, name))
        set_variables = {s.variable for s in sets}
        migrations: list[_ParsedMigration] = []
        for node in tree.body:
            if not isinstance(node, ast.FunctionDef):
                continue
            for decorator in node.decorator_list:
                if (
                    isinstance(decorator, ast.Call)
                    and isinstance(decorator.func, ast.Name)
                    and decorator.func.id in set_variables
                ):
                    name = node.name
                    for kw in decorator.keywords:
                        explicit = _constant_str(kw.value)
                        if kw.arg == "name" and explicit is not None:
                            name = explicit
                    migrations.append(_ParsedMigration(decorator.func.id, name, node))
                    break
        return _Parsed(
            sets, migrations, top_level_names, last_import_end, docstring_end
        )

    @property
    def sets(self) -> list[str]:
        "Names of the migration sets defined in the file"
        return [s.label for s in self._parse().sets]

    @property
    def is_new(self) -> bool:
        "True if the file does not exist yet or contains only whitespace"
        return not self.source().strip()

    def migrations(self, migration_set: str | None = None) -> list[str]:
        "Names of the migrations registered in a set, in file order"
        parsed = self._parse()
        chosen = self._choose_set(parsed, migration_set)
        return [m.name for m in parsed.migrations if m.set_variable == chosen.variable]

    def migration_source(self, function: str) -> str:
        "Source code of the named top-level function, including decorators"
        for node in ast.parse(self.source()).body:
            if isinstance(node, ast.FunctionDef) and node.name == function:
                start = min([d.lineno for d in node.decorator_list] + [node.lineno])
                end = node.end_lineno or node.lineno
                return "".join(self._lines[start - 1 : end])
        raise KeyError(function)

    def _choose_set(self, parsed: _Parsed, migration_set: str | None) -> _ParsedSet:
        if not parsed.sets:
            raise ValueError(f"Could not find a Migrations(...) object in {self.path}")
        if migration_set is not None:
            for s in parsed.sets:
                if migration_set in (s.name, s.variable):
                    return s
            raise ValueError(
                "Migration set '{}' not found in {} - found: {}".format(
                    migration_set,
                    self.path,
                    ", ".join(s.label for s in parsed.sets),
                )
            )
        if len(parsed.sets) > 1:
            raise ValueError(
                "{} contains more than one migration set ({}) - "
                "specify which one to use".format(
                    self.path, ", ".join(s.label for s in parsed.sets)
                )
            )
        return parsed.sets[0]

    # Editing

    def _insert(self, index: int, lines: Iterable[str]) -> None:
        "Insert lines (without line endings) before the 0-based line index"
        if index > 0 and not self._lines[index - 1].endswith(("\n", "\r")):
            self._lines[index - 1] += self._newline
        self._lines[index:index] = [line + self._newline for line in lines]

    def _ensure_set(self, migration_set: str | None) -> None:
        if not self.is_new:
            return
        if migration_set is None:
            raise ValueError(f"A migration set name is needed to create {self.path}")
        self._lines = []
        self._insert(
            0,
            [
                "from sqlite_utils import Migrations",
                "",
                "migrations = Migrations({})".format(_render_str(migration_set)),
            ],
        )

    def _ensure_imports(self, imports: Iterable[str]) -> None:
        for statement in imports:
            parsed = self._parse()
            needed: set[str] = set()
            for node in ast.parse(statement).body:
                needed.update(_bound_names(node))
            if needed and needed <= parsed.top_level_names:
                continue
            if parsed.last_import_end is not None:
                index = parsed.last_import_end
            elif parsed.docstring_end is not None:
                index = parsed.docstring_end
            else:
                index = 0
            self._insert(index, [statement])

    def add_migration(
        self,
        name: str,
        statements: Sequence[str],
        *,
        migration_set: str | None = None,
        transactional: bool = True,
        imports: Iterable[str] = (),
        deduplicate: bool = False,
    ) -> str:
        """
        Add a new migration function to the end of the file.

        :param name: Name of the migration
        :param statements: Python statements for the function body, not
          indented. An empty list creates a function containing ``pass``.
        :param migration_set: Name of the migration set to add to. Required if
          the file defines more than one set, or does not exist yet.
        :param transactional: Register the migration with
          ``transactional=False`` if this is ``False``
        :param imports: Import statements the body needs - any that are
          missing are added to the file
        :param deduplicate: If the name is already used, add ``_2``, ``_3``
          and so on instead of raising an error
        :return: The name of the new migration
        :raises ValueError: if the name is empty or already registered in the
          set
        """
        if not name:
            raise ValueError("Migration name cannot be empty")
        _check_statements(statements)
        self._ensure_set(migration_set)
        self._ensure_imports(imports)
        parsed = self._parse()
        chosen = self._choose_set(parsed, migration_set)
        registered = {
            m.name for m in parsed.migrations if m.set_variable == chosen.variable
        }
        taken = parsed.top_level_names

        if deduplicate:
            candidate, suffix = name, 2
            while candidate in registered or function_name_for(candidate) in taken:
                candidate = f"{name}_{suffix}"
                suffix += 1
            name = candidate
        elif name in registered:
            raise ValueError(
                f"Migration '{name}' is already registered in set '{chosen.label}'"
            )
        function = base_function = function_name_for(name)
        suffix = 2
        while function in taken:
            function = f"{base_function}_{suffix}"
            suffix += 1

        decorator_args = []
        if function != name:
            decorator_args.append(f"name={_render_str(name)}")
        if not transactional:
            decorator_args.append("transactional=False")

        new_lines = [
            "@{}({})".format(chosen.variable, ", ".join(decorator_args)),
            f"def {function}(db):",
        ]
        body = "\n".join(statements)
        new_lines.extend(indent_block(body) if body.strip() else ["    pass"])

        # Two blank lines before the new function
        if self._lines and not self._lines[-1].endswith(("\n", "\r")):
            self._lines[-1] += self._newline
        trailing_blank = 0
        for line in reversed(self._lines):
            if line.strip():
                break
            trailing_blank += 1
        new_lines[0:0] = [""] * max(0, 2 - trailing_blank)
        self._insert(len(self._lines), new_lines)

        self.last_set_variable = chosen.variable
        self.last_function = function
        return name

    def append_to_last(
        self,
        statements: Sequence[str],
        *,
        migration_set: str | None = None,
        imports: Iterable[str] = (),
        expected_name: str | None = None,
    ) -> str:
        """
        Add statements to the end of the last migration function in a set.

        A function body consisting only of ``pass`` is replaced.

        :param statements: Python statements to add, not indented
        :param migration_set: Name of the migration set, if the file defines
          more than one
        :param imports: Import statements the new statements need
        :param expected_name: If provided, raise an error unless the last
          migration in the set has this name
        :return: The name of the migration that was appended to
        """
        _check_statements(statements)
        parsed = self._parse()
        chosen = self._choose_set(parsed, migration_set)
        in_set = [m for m in parsed.migrations if m.set_variable == chosen.variable]
        if not in_set:
            raise ValueError(
                f"Migration set '{chosen.label}' has no migrations to append to"
            )
        if expected_name is not None and in_set[-1].name != expected_name:
            raise ValueError(
                f"The last migration in set '{chosen.label}' is "
                f"'{in_set[-1].name}', not '{expected_name}'"
            )
        # Adding imports moves line numbers, so find the target again after
        self._ensure_imports(imports)
        parsed = self._parse()
        target = [m for m in parsed.migrations if m.set_variable == chosen.variable][-1]
        node = target.node
        first = node.body[0]
        if first.lineno == node.lineno:
            raise ValueError(
                f"Cannot append to migration '{target.name}' - its body is "
                "on the same line as the def"
            )
        first_line = self._lines[first.lineno - 1]
        indent = first_line[: len(first_line) - len(first_line.lstrip())]
        new_lines = indent_block("\n".join(statements), indent)
        if (
            len(node.body) == 1
            and isinstance(first, ast.Pass)
            and first_line.strip() == "pass"
        ):
            del self._lines[first.lineno - 1]
            self._insert(first.lineno - 1, new_lines)
        else:
            self._insert(node.end_lineno or node.lineno, new_lines)
        self.last_set_variable = chosen.variable
        self.last_function = node.name
        return target.name

    # Writing

    def write(self) -> None:
        """
        Write the file to disk, replacing it atomically.

        :raises SyntaxError: if the new contents do not compile
        """
        source = self.source()
        compile(source, str(self.path), "exec")
        fd, tmp_path = tempfile.mkstemp(
            dir=self.path.parent, prefix=f".{self.path.name}.", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as fp:
                fp.write(self._bom + source)
            if self.exists:
                mode = self.path.stat().st_mode & 0o777
            else:
                umask = os.umask(0)
                os.umask(umask)
                mode = 0o666 & ~umask
            os.chmod(tmp_path, mode)
            os.replace(tmp_path, self.path)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise
        self.exists = True
