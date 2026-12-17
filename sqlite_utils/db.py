import binascii
import contextlib
import datetime
import decimal
import importlib
import inspect
import itertools
import json
import os
import pathlib
import re
import secrets
import textwrap
import uuid
from collections import namedtuple
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import (
    Any,
    TypeVar,
    Union,
    cast,
)

from sqlite_fts4 import rank_bm25
from sqlite_utils.plugins import ensure_plugins_loaded, pm

from .create_table_parser import (
    Check,
    ColumnComments,
    ParseError,
    Unique,
    UniqueColumn,
    check_references_identifier,
    parse_autoincrement,
    parse_checks,
    parse_column_collations,
    parse_column_comments,
    parse_uniques,
    parse_without_rowid,
    rename_create_statement,
    rewrite_check_expression,
    rewrite_table_references,
    sql_ends_in_line_comment,
)
from .utils import (
    ANY,
    OperationalError,
    chunks,
    column_affinity,
    dedupe_keys,
    find_spatialite,
    hash_record,
    progressbar,
    sqlite3,
    suggest_column_types,
    types_for_column_types,
)

try:
    iterdump = importlib.import_module("sqlite_dump").iterdump
except ImportError:
    iterdump = None


SQLITE_MAX_VARS = 999

# Names that refer to a rowid table's implicit integer primary key. These are
# valid primary key targets even though they are not listed among a table's
# columns. See https://www.sqlite.org/lang_createtable.html#rowid
ROWID_ALIASES = frozenset({"rowid", "_rowid_", "oid"})

_quote_fts_re = re.compile(r'\s+|(".*?")')

_virtual_table_using_re = re.compile(
    r"""
^ # Start of string
\s*CREATE\s+VIRTUAL\s+TABLE\s+ # CREATE VIRTUAL TABLE
(
    '(?P<squoted_table>[^']*(?:''[^']*)*)' | # single quoted name
    "(?P<dquoted_table>[^"]*(?:""[^"]*)*)" | # double quoted name
    `(?P<backtick_table>[^`]+)`            | # `backtick` quoted name
    \[(?P<squarequoted_table>[^\]]+)\]     | # [...] quoted name
    (?P<identifier>                          # SQLite non-quoted identifier
        [A-Za-z_\u0080-\uffff]  # \u0080-\uffff = "any character larger than u007f"
        [A-Za-z_\u0080-\uffff0-9\$]* # zero-or-more alphanemuric or $
    )
)
\s+(IF\s+NOT\s+EXISTS\s+)?      # IF NOT EXISTS (optional)
USING\s+(?P<using>\w+)          # for example USING FTS5
""",
    re.VERBOSE | re.IGNORECASE,
)


def quote_identifier(identifier: str) -> str:
    """
    Quote an identifier (table name, column name, etc.) using double quotes.

    Double quotes inside the identifier are escaped by doubling them.
    """
    return '"{}"'.format(identifier.replace('"', '""'))


def _check_constraint_sql(check: Check) -> str:
    prefix = f"CONSTRAINT {quote_identifier(check.name)} " if check.name else ""
    newline = "\n" if sql_ends_in_line_comment(check.check) else ""
    return f"{prefix}CHECK ({check.check}{newline})"


def _unique_constraint_sql(unique: Unique) -> str:
    prefix = f"CONSTRAINT {quote_identifier(unique.name)} " if unique.name else ""
    if unique.column:
        constraint = "UNIQUE"
    else:
        columns = []
        for column in unique.columns:
            column_sql = quote_identifier(column.name)
            if column.collation:
                column_sql += f" COLLATE {quote_identifier(column.collation)}"
            if column.order:
                column_sql += f" {column.order}"
            columns.append(column_sql)
        constraint = "UNIQUE ({})".format(", ".join(columns))
    conflict = f" ON CONFLICT {unique.conflict}" if unique.conflict else ""
    return f"{prefix}{constraint}{conflict}"


def _column_definition_with_comments(
    definition: str, comments: ColumnComments | None
) -> str:
    if comments is None:
        return definition
    before = textwrap.dedent(comments.before).strip()
    after = textwrap.dedent(comments.after).strip()
    if before:
        definition = f"{textwrap.indent(before, '   ')}\n{definition}"
    if after:
        definition = f"{definition} {after}"
        if sql_ends_in_line_comment(after):
            definition += "\n"
    return definition


_IDENTIFIER_CASEFOLD = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"
)


def fold_identifier_case(identifier: str) -> str:
    """
    Lowercase an identifier using the same rules SQLite uses - only ASCII
    characters are folded, other characters are left unchanged.
    """
    return identifier.translate(_IDENTIFIER_CASEFOLD)


def resolve_casing(name: str, candidates: Iterable[str]) -> str:
    """
    SQLite treats identifiers as case-insensitive. Return the entry in
    ``candidates`` that matches ``name`` case-insensitively, preferring an
    exact match. If nothing matches, return ``name`` unchanged.
    """
    if name in candidates:
        return name
    folded = fold_identifier_case(name)
    for candidate in candidates:
        if fold_identifier_case(candidate) == folded:
            return candidate
    return name


def _duplicate_index_name(index_name: str, table: str, new_table: str) -> str:
    """
    Name for the copy of ``index_name`` made by ``table.duplicate(new_table)``.

    Names following the ``idx_{table}_{columns}`` pattern used by
    ``create_index()`` get the new table name, written the way
    ``create_index()`` would write it. The match ignores ASCII case, as SQLite
    does, and accepts the table name with or without spaces replaced by
    underscores. Any other index name is prefixed with the new table name.
    """
    folded = fold_identifier_case(index_name)
    for old in (table, table.replace(" ", "_")):
        prefix = f"idx_{old}_"
        if folded.startswith(fold_identifier_case(prefix)):
            columns = index_name[len(prefix) :]
            return "idx_{}_{}".format(new_table.replace(" ", "_"), columns)
    return f"{new_table}_{index_name}"


pd: Any = None
try:
    pd = importlib.import_module("pandas")
except ImportError:
    pd = None

np: Any = None
try:
    np = importlib.import_module("numpy")
except ImportError:
    np = None

Column = namedtuple(
    "Column", ("cid", "name", "type", "notnull", "default_value", "is_pk")
)
Column.__doc__ = """
Describes a SQLite column returned by the  :attr:`.Table.columns` property.

``cid``
    Column index

``name``
    Column name

``type``
    Column type

``notnull``
    Does the column have a ``not null`` constraint

``default_value``
    Default value for this column

``is_pk``
    Is this column part of the primary key
"""

ColumnDetails = namedtuple(
    "ColumnDetails",
    (
        "table",
        "column",
        "total_rows",
        "num_null",
        "num_blank",
        "num_distinct",
        "most_common",
        "least_common",
    ),
)
ColumnDetails.__doc__ = """
Summary information about a column, see :ref:`python_api_analyze_column`.

``table``
    The name of the table

``column``
    The name of the column

``total_rows``
    The total number of rows in the table

``num_null``
    The number of rows for which this column is null

``num_blank``
    The number of rows for which this column is blank (the empty string)

``num_distinct``
    The number of distinct values in this column

``most_common``
    The ``N`` most common values as a list of ``(value, count)`` tuples, or ``None`` if the table consists entirely of distinct values

``least_common``
    The ``N`` least common values as a list of ``(value, count)`` tuples, or ``None`` if the table is entirely distinct
    or if the number of distinct values is less than N (since they will already have been returned in ``most_common``)
"""


@dataclass(order=True, frozen=True)
class ForeignKey:
    """
    A foreign key defined on a table.

    For single-column foreign keys ``column`` and ``other_column`` hold the
    column names, and ``columns``/``other_columns`` are one-item tuples.

    For compound (multi-column) foreign keys ``column`` and ``other_column``
    are ``None`` - use ``columns`` and ``other_columns`` instead, and check
    ``is_compound``.

    ``on_delete`` and ``on_update`` hold the foreign key actions, e.g.
    ``"CASCADE"`` - ``"NO ACTION"`` if not set.

    Instances are immutable and hashable, so they can be collected into
    sets and used as dictionary keys. Equality covers every compared field,
    including ``on_delete`` and ``on_update`` - two foreign keys differing
    only in their actions are different constraints.

    Prior to sqlite-utils 4.0 this was a ``namedtuple`` and could be unpacked
    or indexed as ``(table, column, other_table, other_column)``. It is now a
    dataclass - access its fields by name instead.
    """

    table: str
    # column/other_column are None for compound keys, which would break
    # ordering against str values - comparison uses columns/other_columns
    column: str | None = field(compare=False)
    other_table: str
    other_column: str | None = field(compare=False)
    columns: tuple[str, ...] | list[str] = ()
    other_columns: tuple[str, ...] | list[str] = ()
    is_compound: bool = False
    on_delete: str = "NO ACTION"
    on_update: str = "NO ACTION"

    def __post_init__(self):
        # Populate columns/other_columns for single-column foreign keys,
        # normalizing any lists to tuples. object.__setattr__ because the
        # dataclass is frozen
        if self.columns:
            object.__setattr__(self, "columns", tuple(self.columns))
        else:
            object.__setattr__(
                self, "columns", (self.column,) if self.column is not None else ()
            )
        if self.other_columns:
            object.__setattr__(self, "other_columns", tuple(self.other_columns))
        else:
            object.__setattr__(
                self,
                "other_columns",
                (self.other_column,) if self.other_column is not None else (),
            )


def _fk_actions_sql(fk: ForeignKey) -> str:
    "ON UPDATE/ON DELETE clauses for a foreign key, or an empty string."
    actions = ""
    if fk.on_update and fk.on_update != "NO ACTION":
        actions += f" ON UPDATE {fk.on_update}"
    if fk.on_delete and fk.on_delete != "NO ACTION":
        actions += f" ON DELETE {fk.on_delete}"
    return actions


Index = namedtuple("Index", ("seq", "name", "unique", "origin", "partial", "columns"))
XIndex = namedtuple("XIndex", ("name", "columns"))
XIndexColumn = namedtuple(
    "XIndexColumn", ("seqno", "cid", "name", "desc", "coll", "key")
)
Trigger = namedtuple("Trigger", ("name", "table", "sql"))


class TransformError(Exception):
    pass


# A single column name, or a tuple of columns for a compound foreign key
ForeignKeyColumns = str | tuple[str, ...] | list[str]

# (table, column(s), other_table, other_column(s))
ForeignKeyTuple = tuple[str, ForeignKeyColumns, str, ForeignKeyColumns]

ForeignKeyIndicator = (
    str
    | ForeignKey
    | tuple[ForeignKeyColumns, str]
    | tuple[ForeignKeyColumns, str, ForeignKeyColumns]
    | ForeignKeyTuple
)

ForeignKeysType = Iterable[ForeignKeyIndicator] | list[ForeignKeyIndicator]

PrimaryKey = str | tuple[str, ...] | list[str]


class Default:
    pass


DEFAULT = Default()

T = TypeVar("T")

Tracer = Callable[[str, Sequence[Any] | dict[str, Any] | None], None]


def _iter_complete_sql_statements(sql: str) -> Generator[str, None, None]:
    statement = []
    for char in sql:
        statement.append(char)
        statement_sql = "".join(statement).strip()
        if statement_sql and sqlite3.complete_statement(statement_sql):
            yield statement_sql
            statement = []
    statement_sql = "".join(statement).strip()
    if statement_sql:
        yield statement_sql


COLUMN_TYPE_MAPPING: dict[Any, str] = {
    float: "REAL",
    int: "INTEGER",
    bool: "INTEGER",
    str: "TEXT",
    dict: "TEXT",
    tuple: "TEXT",
    list: "TEXT",
    bytes.__class__: "BLOB",
    bytes: "BLOB",
    memoryview: "BLOB",
    datetime.datetime: "TEXT",
    datetime.date: "TEXT",
    datetime.time: "TEXT",
    datetime.timedelta: "TEXT",
    decimal.Decimal: "REAL",
    None.__class__: "TEXT",
    uuid.UUID: "TEXT",
    ANY: "ANY",
    # SQLite explicit types
    "TEXT": "TEXT",
    "INTEGER": "INTEGER",
    "FLOAT": "FLOAT",
    "REAL": "REAL",
    "BLOB": "BLOB",
    "text": "TEXT",
    "str": "TEXT",
    "integer": "INTEGER",
    "int": "INTEGER",
    "float": "REAL",
    "real": "REAL",
    "blob": "BLOB",
    "bytes": "BLOB",
    "ANY": "ANY",
    "any": "ANY",
}
# If numpy is available, add more types
if np:
    try:
        COLUMN_TYPE_MAPPING.update(
            {
                np.int8: "INTEGER",
                np.int16: "INTEGER",
                np.int32: "INTEGER",
                np.int64: "INTEGER",
                np.uint8: "INTEGER",
                np.uint16: "INTEGER",
                np.uint32: "INTEGER",
                np.uint64: "INTEGER",
                np.float16: "REAL",
                np.float32: "REAL",
                np.float64: "REAL",
                np.bool_: "INTEGER",
            }
        )
    except AttributeError:
        # https://github.com/simonw/sqlite-utils/issues/632
        pass

# If pandas is available, add more types
if pd:
    COLUMN_TYPE_MAPPING.update({pd.Timestamp: "TEXT"})  # type: ignore


class AlterError(Exception):
    "Error altering table"


class NoObviousTable(Exception):
    "Could not tell which table this operation refers to"


class NoTable(Exception):
    "Specified table does not exist"


class NoView(Exception):
    "Specified view does not exist"


class BadPrimaryKey(Exception):
    "Table does not have a single obvious primary key"


class NotFoundError(Exception):
    "Record not found"


class PrimaryKeyRequired(Exception):
    "Primary key needs to be specified"


class InvalidColumns(Exception):
    "Specified columns do not exist"


class TransactionError(Exception):
    "Operation cannot be performed while a transaction is open"


class DescIndex(str):
    pass


class BadMultiValues(Exception):
    "With multi=True code must return a Python dictionary"

    def __init__(self, values: object) -> None:
        self.values = values


_COUNTS_TABLE_CREATE_SQL = """
CREATE TABLE IF NOT EXISTS "{}"(
   "table" TEXT PRIMARY KEY,
   count INTEGER DEFAULT 0
);
""".strip()


_TRANSACTION_CONTROL_KEYWORDS = {
    "BEGIN",
    "COMMIT",
    "END",
    "ROLLBACK",
    "SAVEPOINT",
    "RELEASE",
}

# Statements that never return rows and cannot run inside (or would break
# out of) the savepoint guard used by query()
_QUERY_REJECTED_KEYWORDS = _TRANSACTION_CONTROL_KEYWORDS | {
    "VACUUM",
    "ATTACH",
    "DETACH",
}


def _first_keyword(sql: str) -> str:
    """
    Return the first keyword of a SQL statement, uppercased, skipping
    everything the sqlite3 driver tolerates before the first real token:
    whitespace, ``--`` or ``/* ... */`` comments, empty statements
    (bare ``;``) and a UTF-8 byte order mark. Returns an empty string if
    there is no leading keyword.
    """
    i, n = 0, len(sql)
    while i < n:
        if sql[i].isspace() or sql[i] in (";", "\ufeff"):
            i += 1
        elif sql.startswith("--", i):
            newline = sql.find("\n", i)
            if newline == -1:
                return ""
            i = newline + 1
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            if end == -1:
                return ""
            i = end + 2
        else:
            break
    j = i
    while j < n and (sql[j].isalpha() or sql[j] == "_"):
        j += 1
    return sql[i:j].upper()


class Database:
    """
    Wrapper for a SQLite database connection that adds a variety of useful utility methods.

    To create an instance::

        # create data.db file, or open existing:
        db = Database("data.db")
        # Create an in-memory database:
        dB = Database(memory=True)

    :param filename_or_conn: String path to a file, or a ``pathlib.Path`` object, or a
      ``sqlite3`` connection
    :param memory: set to ``True`` to create an in-memory database
    :param memory_name: creates a named in-memory database that can be shared across multiple connections
    :param recreate: set to ``True`` to delete and recreate a file database (**dangerous**)
    :param recursive_triggers: defaults to ``True``, which sets ``PRAGMA recursive_triggers=on;`` -
      set to ``False`` to avoid setting this pragma
    :param tracer: set a tracer function (``print`` works for this) which will be called with
      ``sql, parameters`` every time a SQL query is executed
    :param use_counts_table: set to ``True`` to use a cached counts table, if available. See
      :ref:`python_api_cached_table_counts`
    :param use_old_upsert: set to ``True`` to force the older upsert implementation. See
      :ref:`python_api_old_upsert`
    :param strict: Apply STRICT mode to all created tables (unless overridden)
    """

    _counts_table_name = "_counts"
    use_counts_table = False
    conn: sqlite3.Connection

    def __init__(
        self,
        filename_or_conn: str | pathlib.Path | sqlite3.Connection | None = None,
        memory: bool = False,
        memory_name: str | None = None,
        recreate: bool = False,
        recursive_triggers: bool = True,
        tracer: Tracer | None = None,
        use_counts_table: bool = False,
        execute_plugins: bool = True,
        use_old_upsert: bool = False,
        strict: bool = False,
    ):
        self.memory_name = None
        self.memory = False
        self.use_old_upsert = use_old_upsert
        if not (
            (filename_or_conn is not None and (not memory and not memory_name))
            or (filename_or_conn is None and (memory or memory_name))
        ):
            raise ValueError("Either specify a filename_or_conn or pass memory=True")
        if memory_name:
            uri = f"file:{memory_name}?mode=memory&cache=shared"
            self.conn = sqlite3.connect(
                uri,
                uri=True,
                check_same_thread=False,
            )
            self.memory = True
            self.memory_name = memory_name
        elif memory or filename_or_conn == ":memory:":
            self.conn = sqlite3.connect(":memory:")
            self.memory = True
        elif isinstance(filename_or_conn, (str, pathlib.Path)):
            if recreate and os.path.exists(filename_or_conn):
                try:
                    os.remove(filename_or_conn)
                except OSError:
                    # Avoid mypy and __repr__ errors, see:
                    # https://github.com/simonw/sqlite-utils/issues/503
                    self.conn = sqlite3.connect(":memory:")
                    raise
            self.conn = sqlite3.connect(str(filename_or_conn))
        else:
            if recreate:
                raise ValueError("recreate cannot be used with connections, only paths")
            self.conn = cast(sqlite3.Connection, filename_or_conn)
            # Python 3.12+ autocommit=True/False connections make commit()
            # and rollback() behave differently, silently breaking the
            # transaction handling used by every write method
            autocommit = getattr(self.conn, "autocommit", None)
            if autocommit is not None and autocommit != getattr(
                sqlite3, "LEGACY_TRANSACTION_CONTROL", -1
            ):
                raise TransactionError(
                    "sqlite-utils requires a connection that uses the default "
                    "transaction handling - connections created with "
                    "autocommit=True or autocommit=False are not supported"
                )
        self._tracer: Tracer | None = tracer
        if recursive_triggers:
            self.execute("PRAGMA recursive_triggers=on;")
        self._registered_functions: set = set()
        self.use_counts_table = use_counts_table
        if execute_plugins:
            ensure_plugins_loaded()
            pm.hook.prepare_connection(conn=self.conn)
        self.strict = strict

    def __enter__(self):
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        "Close the SQLite connection, and the underlying database file"
        self.conn.close()

    @contextlib.contextmanager
    def atomic(self) -> Generator["Database", None, None]:
        """
        Context manager for wrapping multiple database operations in a transaction.

        Nested blocks use SQLite savepoints.
        """
        if self.conn.in_transaction:
            savepoint = f"sqlite_utils_{secrets.token_hex(16)}"
            self.conn.execute(f"SAVEPOINT {savepoint};")
            try:
                yield self
            except BaseException:
                # An error such as a RAISE(ROLLBACK) trigger can destroy
                # the whole transaction, savepoints included - cleaning up
                # anyway would mask the original exception with
                # "no such savepoint"
                if self.conn.in_transaction:
                    self.conn.execute(f"ROLLBACK TO SAVEPOINT {savepoint};")
                    self.conn.execute(f"RELEASE SAVEPOINT {savepoint};")
                raise
            else:
                self.conn.execute(f"RELEASE SAVEPOINT {savepoint};")
        else:
            self.conn.execute("BEGIN")
            try:
                yield self
            except BaseException:
                # rollback() is a no-op if the error already destroyed the
                # transaction, so the original exception propagates
                self.rollback()
                raise
            else:
                try:
                    self.conn.execute("COMMIT")
                except BaseException:
                    self.rollback()
                    raise

    def begin(self) -> None:
        """
        Start a transaction with ``BEGIN``, taking manual control of transaction
        handling. End it by calling :meth:`commit` or :meth:`rollback`.

        Raises ``sqlite3.OperationalError`` if a transaction is already open.

        Most code should use the :meth:`atomic` context manager instead, which
        commits and rolls back automatically. See :ref:`python_api_transactions`.
        """
        self.execute("BEGIN")

    def commit(self) -> None:
        """
        Commit the current transaction. Does nothing if no transaction is open.
        """
        if self.conn.in_transaction:
            self.conn.execute("COMMIT")

    def rollback(self) -> None:
        """
        Roll back the current transaction, discarding its changes. Does nothing
        if no transaction is open.
        """
        if self.conn.in_transaction:
            self.conn.execute("ROLLBACK")

    @contextlib.contextmanager
    def ensure_autocommit_on(self) -> Generator[None, None, None]:
        """
        Ensure the connection is in driver-level autocommit mode for the
        duration of a block of code.

        This temporarily sets ``isolation_level = None`` on the underlying
        ``sqlite3`` connection, so the driver does not open implicit
        transactions. This is useful for statements such as
        ``PRAGMA journal_mode=wal`` which cannot run inside a transaction.

        Example usage::

            with db.ensure_autocommit_on():
                # do stuff here

        The previous ``isolation_level`` is restored at the end of the block.

        :raises TransactionError: if a transaction is open - assigning
          ``isolation_level`` would commit it as a side effect, silently
          breaking the caller's ability to roll back
        """
        if self.conn.in_transaction:
            raise TransactionError(
                "ensure_autocommit_on() cannot be used inside a transaction - "
                "changing isolation_level would commit the open transaction"
            )
        old_isolation_level = self.conn.isolation_level
        try:
            self.conn.isolation_level = None
            yield
        finally:
            self.conn.isolation_level = old_isolation_level

    @contextlib.contextmanager
    def tracer(self, tracer: Tracer | None = None) -> Generator["Database", None, None]:
        """
        Context manager to temporarily set a tracer function - all executed SQL queries will
        be passed to this.

        The tracer function should accept two arguments: ``sql`` and ``parameters``

        Example usage::

            with db.tracer(print):
                db["creatures"].insert({"name": "Cleo"})

        See :ref:`python_api_tracing`.

        :param tracer: Callable accepting ``sql`` and ``parameters`` arguments
        """
        prev_tracer = self._tracer
        self._tracer = tracer or cast(Tracer, print)
        try:
            yield self
        finally:
            self._tracer = prev_tracer

    def __getitem__(self, table_name: str) -> Union["Table", "View"]:
        """
        ``db[name]`` returns a :class:`.Table` object for the table with the specified name,
        or a :class:`.View` object if the name matches an existing SQL view.
        If neither exists yet, a table is assumed - it will be created the first
        time data is inserted into it.

        :param table_name: The name of the table or view
        """
        if table_name in self.view_names():
            return self.view(table_name)
        return self.table(table_name)

    def __repr__(self) -> str:
        return f"<Database {self.conn}>"

    def register_function(
        self,
        fn: Callable | None = None,
        deterministic: bool = False,
        replace: bool = False,
        name: str | None = None,
    ) -> Callable[[Callable], Callable] | None:
        """
        ``fn`` will be made available as a function within SQL, with the same name and number
        of arguments. Can be used as a decorator::

            @db.register_function
            def upper(value):
                return str(value).upper()

        The decorator can take arguments::

            @db.register_function(deterministic=True, replace=True)
            def upper(value):
                return str(value).upper()

        See :ref:`python_api_register_function`.

        :param fn: Function to register
        :param deterministic: set ``True`` for functions that always returns the same output for a given input
        :param replace: set ``True`` to replace an existing function with the same name - otherwise throw an error
        :param name: name of the SQLite function - if not specified, the Python function name will be used
        """

        def register(fn: Callable) -> Callable:
            fn_name = name or fn.__name__  # type: ignore
            arity = len(inspect.signature(fn).parameters)
            if not replace and (fn_name, arity) in self._registered_functions:
                return fn
            kwargs: dict[str, bool] = {}
            registered = False
            if deterministic:
                # Try this, but fall back if sqlite3.NotSupportedError
                try:
                    self.conn.create_function(
                        fn_name, arity, fn, **dict(kwargs, deterministic=True)
                    )
                    registered = True
                except sqlite3.NotSupportedError:
                    pass
            if not registered:
                self.conn.create_function(fn_name, arity, fn, **kwargs)
            self._registered_functions.add((fn_name, arity))
            return fn

        if fn is None:
            return register
        else:
            register(fn)
            return None

    def register_fts4_bm25(self) -> None:
        "Register the ``rank_bm25(match_info)`` function used for calculating relevance with SQLite FTS4."
        self.register_function(rank_bm25, deterministic=True, replace=True)

    def attach(self, alias: str, filepath: str | pathlib.Path) -> None:
        """
        Attach another SQLite database file to this connection with the specified alias, equivalent to::

            ATTACH DATABASE 'filepath.db' AS alias

        :param alias: Alias name to use
        :param filepath: Path to SQLite database file on disk
        """
        attach_sql = f"""
            ATTACH DATABASE '{pathlib.Path(filepath).resolve()!s}' AS {quote_identifier(alias)};
        """.strip()
        self.execute(attach_sql)

    def query(
        self, sql: str, params: Sequence | dict[str, Any] | None = None
    ) -> Generator[dict, None, None]:
        """
        Execute ``sql`` and return an iterable of dictionaries representing each row.

        The SQL is executed as soon as this method is called - the resulting rows
        are then fetched lazily as the returned iterable is iterated over. A
        row-returning write such as ``INSERT ... RETURNING`` takes effect
        immediately, even if the results are never iterated.

        :param sql: SQL query to execute
        :param params: Parameters to use in that query - an iterable for ``where id = ?``
          parameters, or a dictionary for ``where id = :id``
        :raises ValueError: if the SQL statement does not return rows - use
          :meth:`execute` for those statements instead. The rejected statement
          is rolled back, so it has no effect on the database. One exception:
          a row-less ``PRAGMA`` statement takes effect despite the
          ``ValueError``, because PRAGMAs run outside the savepoint guard -
          some of them refuse to run inside a transaction
        """
        message = (
            "query() can only be used with SQL that returns rows - "
            "use execute() for other statements"
        )
        keyword = _first_keyword(sql)
        if keyword in _QUERY_REJECTED_KEYWORDS:
            # None of these return rows - reject them without executing anything
            raise ValueError(message)
        if self._tracer:
            self._tracer(sql, params)
        args: tuple = (params,) if params is not None else ()
        if keyword == "PRAGMA":
            # Some PRAGMA statements refuse to run inside a transaction, so
            # execute these without the savepoint guard used below. Some
            # adapters open an implicit transaction before comment-prefixed
            # PRAGMAs, so temporarily use driver autocommit when it is safe.
            if self.conn.in_transaction:
                cursor = self.conn.execute(sql, *args)
            else:
                with self.ensure_autocommit_on():
                    cursor = self.conn.execute(sql, *args)
            if cursor.description is None:
                raise ValueError(message)
            keys = dedupe_keys(d[0] for d in cursor.description)
            return (dict(zip(keys, row)) for row in cursor)
        # Execute inside a savepoint, so a statement that turns out not to
        # return rows can be rolled back before the ValueError is raised
        self.conn.execute('SAVEPOINT "sqlite_utils_query"')
        released = False
        try:
            cursor = self.conn.execute(sql, *args)
            if cursor.description is None:
                raise ValueError(message)
            keys = dedupe_keys(d[0] for d in cursor.description)
            try:
                self.conn.execute('RELEASE "sqlite_utils_query"')
                released = True
            except sqlite3.OperationalError:
                # The savepoint cannot be released while a write statement is
                # still executing - this is INSERT ... RETURNING or similar,
                # with unfetched rows. Fetch them so the write completes, then
                # release again - committing the write immediately, unless an
                # outer transaction is open
                fetched = cursor.fetchall()
                self.conn.execute('RELEASE "sqlite_utils_query"')
                released = True
                return (dict(zip(keys, row)) for row in fetched)
            return (dict(zip(keys, row)) for row in cursor)
        finally:
            if not released and self.conn.in_transaction:
                # An error occurred - undo anything the statement changed.
                # If the error itself destroyed the transaction (such as a
                # RAISE(ROLLBACK) trigger) the savepoint is already gone
                # and there is nothing left to undo
                self.conn.execute('ROLLBACK TO "sqlite_utils_query"')
                self.conn.execute('RELEASE "sqlite_utils_query"')

    def execute(
        self, sql: str, parameters: Sequence | dict[str, Any] | None = None
    ) -> sqlite3.Cursor:
        """
        Execute SQL query and return a ``sqlite3.Cursor``.

        A write statement - ``INSERT``, ``UPDATE``, ``CREATE TABLE`` and so on -
        is committed automatically, unless a transaction is already open, in
        which case it becomes part of that transaction. See
        :ref:`python_api_transactions`.

        :param sql: SQL query to execute
        :param parameters: Parameters to use in that query - an iterable for ``where id = ?``
          parameters, or a dictionary for ``where id = :id``
        """
        if self._tracer:
            self._tracer(sql, parameters)
        was_in_transaction = self.conn.in_transaction
        try:
            if parameters is not None:
                cursor = self.conn.execute(sql, parameters)
            else:
                cursor = self.conn.execute(sql)
        except Exception:
            if not was_in_transaction and self.conn.in_transaction:
                # The failed statement opened an implicit transaction that
                # nothing would ever commit - roll it back, otherwise it
                # would capture every subsequent write
                self.conn.execute("ROLLBACK")
            raise
        if (
            not was_in_transaction
            and self.conn.in_transaction
            and cursor.description is None
            and _first_keyword(sql) not in _TRANSACTION_CONTROL_KEYWORDS
        ):
            # The statement opened an implicit transaction - commit it, so
            # that execute() behaves consistently with the rest of the
            # library and identically across connection modes
            self.conn.execute("COMMIT")
        return cursor

    def executescript(self, sql: str) -> sqlite3.Cursor:
        """
        Execute multiple SQL statements separated by ; and return the ``sqlite3.Cursor``.

        :param sql: SQL to execute
        """
        if self._tracer:
            self._tracer(sql, None)
        return self._executescript(sql)

    def _executescript(self, sql: str) -> sqlite3.Cursor:
        if self.conn.in_transaction:
            cursor = self.conn.cursor()
            # avoid sqlite3.executescript()'s implicit commit:
            for statement in _iter_complete_sql_statements(sql):
                cursor.execute(statement)
            return cursor
        return self.conn.executescript(sql)

    def table(self, table_name: str, **kwargs: Any) -> "Table":
        """
        Return a table object, optionally configured with default options.

        See :ref:`reference_db_table` for option details.

        :param table_name: Name of the table
        """
        if table_name in self.view_names():
            raise NoTable(f"Table {table_name} is actually a view")
        kwargs.setdefault("strict", self.strict)
        return Table(self, table_name, **kwargs)

    def view(self, view_name: str) -> "View":
        """
        Return a view object.

        :param view_name: Name of the view
        """
        if view_name not in self.view_names():
            if view_name in self.table_names():
                raise NoView(
                    f"View {view_name} does not exist - {view_name} is a table"
                )
            raise NoView(f"View {view_name} does not exist")
        return View(self, view_name)

    def quote(self, value: str) -> str:
        """
        Apply SQLite string quoting to a value, including wrapping it in single quotes.

        :param value: String to quote
        """
        # Normally we would use .execute(sql, [params]) for escaping, but
        # occasionally that isn't available - most notable when we need
        # to include a "... DEFAULT 'value'" in a column definition.
        return self.execute(
            # Use SQLite itself to correctly escape this string:
            "SELECT quote(:value)",
            {"value": value},
        ).fetchone()[0]

    def quote_fts(self, query: str) -> str:
        """
        Escape special characters in a SQLite full-text search query.

        This works by surrounding each token within the query with double
        quotes, in order to avoid words like ``NOT`` and ``OR`` having
        special meaning as defined by the FTS query syntax here:

        https://www.sqlite.org/fts5.html#full_text_query_syntax

        If the query has unbalanced ``"`` characters, adds one at end.

        :param query: String to escape
        """
        if query.count('"') % 2:
            query += '"'
        bits = _quote_fts_re.split(query)
        bits = [b for b in bits if b and b != '""']
        return " ".join(f'"{bit}"' if not bit.startswith('"') else bit for bit in bits)

    def quote_default_value(self, value: str) -> str:
        if any(
            [
                str(value).startswith("'") and str(value).endswith("'"),
                str(value).startswith('"') and str(value).endswith('"'),
            ]
        ):
            return value

        if str(value).upper() in ("CURRENT_TIME", "CURRENT_DATE", "CURRENT_TIMESTAMP"):
            return value

        if isinstance(value, str) and value.upper() in ("TRUE", "FALSE", "NULL"):
            # Keyword literals must stay unquoted; quoting them would turn the
            # default into a string ('TRUE' instead of 1, 'NULL' instead of null).
            return value

        if str(value).endswith(")"):
            # Expr
            return f"({value})"

        return self.quote(value)

    def table_names(self, fts4: bool = False, fts5: bool = False) -> list[str]:
        """
        List of string table names in this database.

        :param fts4: Only return tables that are part of FTS4 indexes
        :param fts5: Only return tables that are part of FTS5 indexes
        """
        where = ["type = 'table'"]
        if fts4:
            where.append("sql like '%USING FTS4%'")
        if fts5:
            where.append("sql like '%USING FTS5%'")
        sql = "select name from sqlite_master where {}".format(" AND ".join(where))
        return [r[0] for r in self.execute(sql).fetchall()]

    def view_names(self) -> list[str]:
        "List of string view names in this database."
        return [
            r[0]
            for r in self.execute(
                "select name from sqlite_master where type = 'view'"
            ).fetchall()
        ]

    @property
    def tables(self) -> list["Table"]:
        "List of Table objects in this database."
        return [self.table(name) for name in self.table_names()]

    @property
    def views(self) -> list["View"]:
        "List of View objects in this database."
        return [self.view(name) for name in self.view_names()]

    @property
    def triggers(self) -> list[Trigger]:
        "List of ``(name, table_name, sql)`` tuples representing triggers in this database."
        return [
            Trigger(*r)
            for r in self.execute(
                "select name, tbl_name, sql from sqlite_master where type = 'trigger'"
            ).fetchall()
        ]

    @property
    def triggers_dict(self) -> dict[str, str]:
        "A ``{trigger_name: sql}`` dictionary of triggers in this database."
        return {trigger.name: trigger.sql for trigger in self.triggers}

    @property
    def schema(self) -> str:
        "SQL schema for this database."
        sqls = []
        for row in self.execute(
            "select sql from sqlite_master where sql is not null"
        ).fetchall():
            sql = row[0]
            if not sql.strip().endswith(";"):
                sql += ";"
            sqls.append(sql)
        return "\n".join(sqls)

    @property
    def supports_strict(self) -> bool:
        "Does this database support STRICT mode?"
        if not hasattr(self, "_supports_strict"):
            try:
                table_name = f"t{secrets.token_hex(16)}"
                with self.atomic():
                    self.conn.execute(f"create table {table_name} (name text) strict")
                    self.conn.execute(f"drop table {table_name}")
                self._supports_strict = True
            except sqlite3.OperationalError:
                self._supports_strict = False
        return self._supports_strict

    @property
    def supports_on_conflict(self) -> bool:
        # SQLite's upsert is implemented as INSERT INTO ... ON CONFLICT DO ...
        # SQLite 3.24 to 3.34 require an explicit conflict target, so the
        # probe includes one: https://github.com/simonw/sqlite-utils/issues/976
        if not hasattr(self, "_supports_on_conflict"):
            table_name = f"t{secrets.token_hex(16)}"
            try:
                with self.atomic():
                    self.conn.execute(
                        f"create table {table_name} (id integer primary key, name text)"
                    )
                    self.conn.execute(
                        f"insert into {table_name} (id, name) values (1, 'one')"
                    )
                    self.conn.execute(
                        f"insert into {table_name} (id, name) values (1, 'two') "
                        "on conflict(id) do update set name = 'two'"
                    )
                    self._supports_on_conflict = True
            except sqlite3.OperationalError:
                self._supports_on_conflict = False
            finally:
                self.conn.execute(f"drop table if exists {table_name}")
        return self._supports_on_conflict

    @property
    def sqlite_version(self) -> tuple[int, ...]:
        "Version of SQLite, as a tuple of integers for example ``(3, 36, 0)``."
        row = self.execute("select sqlite_version()").fetchall()[0]
        return tuple(map(int, row[0].split(".")))

    @property
    def journal_mode(self) -> str:
        """
        Current ``journal_mode`` of this database.

        https://www.sqlite.org/pragma.html#pragma_journal_mode
        """
        return self.execute("PRAGMA journal_mode;").fetchone()[0]

    def enable_wal(self) -> None:
        """
        Sets ``journal_mode`` to ``'wal'`` to enable Write-Ahead Log mode.

        :raises TransactionError: if called while a transaction is open - the
          journal mode can only be changed outside of a transaction
        """
        if self.journal_mode != "wal":
            self._ensure_no_open_transaction("enable_wal()")
            with self.ensure_autocommit_on():
                self.execute("PRAGMA journal_mode=wal;")

    def disable_wal(self) -> None:
        """
        Sets ``journal_mode`` back to ``'delete'`` to disable Write-Ahead Log mode.

        :raises TransactionError: if called while a transaction is open - the
          journal mode can only be changed outside of a transaction
        """
        if self.journal_mode != "delete":
            self._ensure_no_open_transaction("disable_wal()")
            with self.ensure_autocommit_on():
                self.execute("PRAGMA journal_mode=delete;")

    def _ensure_no_open_transaction(self, operation: str) -> None:
        # Changing journal mode assigns conn.isolation_level, which commits
        # any open transaction as a side effect - breaking the rollback
        # guarantee of atomic() and of user-managed transactions
        if self.conn.in_transaction:
            raise TransactionError(
                f"{operation} cannot be used while a transaction is open"
            )

    def _ensure_counts_table(self) -> None:
        with self.atomic():
            self.execute(_COUNTS_TABLE_CREATE_SQL.format(self._counts_table_name))

    def enable_counts(self) -> None:
        """
        Enable trigger-based count caching for every table in the database, see
        :ref:`python_api_cached_table_counts`.
        """
        self._ensure_counts_table()
        for table in self.tables:
            if (
                table.virtual_table_using is None
                and table.name != self._counts_table_name
            ):
                table.enable_counts()
        self.use_counts_table = True

    def cached_counts(self, tables: Iterable[str] | None = None) -> dict[str, int]:
        """
        Return ``{table_name: count}`` dictionary of cached counts for specified tables, or
        all tables if ``tables`` not provided.

        :param tables: Subset list of tables to return counts for.
        """
        sql = f'select "table", count from {self._counts_table_name}'
        tables_list = list(tables) if tables else None
        if tables_list:
            sql += ' where "table" in ({})'.format(", ".join("?" for _ in tables_list))
        try:
            return {r[0]: r[1] for r in self.execute(sql, tables_list).fetchall()}
        except OperationalError:
            return {}

    def reset_counts(self) -> None:
        "Re-calculate cached counts for tables."
        tables = [table for table in self.tables if table.has_counts_triggers]
        with self.atomic():
            self._ensure_counts_table()
            counts_table = self.table(self._counts_table_name)
            counts_table.delete_where()
            counts_table.insert_all(
                {"table": table.name, "count": table.execute_count()}
                for table in tables
            )

    def execute_returning_dicts(
        self, sql: str, params: Sequence | dict[str, Any] | None = None
    ) -> list[dict]:
        return list(self.query(sql, params))

    def resolve_foreign_keys(
        self, name: str, foreign_keys: ForeignKeysType
    ) -> list[ForeignKey]:
        """
        Given a list of differing foreign_keys definitions, return a list of
        fully resolved ForeignKey() named tuples.

        :param name: Name of table that foreign keys are being defined for
        :param foreign_keys: List of foreign keys, each of which can be a
            string, a ForeignKey() object, a tuple of (column, other_table),
            or a tuple of (column, other_table, other_column), or a tuple of
            (table, column, other_table, other_column). For compound foreign
            keys the column elements can be tuples of column names, e.g.
            (("campus_name", "dept_code"), "departments") or
            (("campus_name", "dept_code"), "departments", ("campus_name", "dept_code"))
        """
        table = self.table(name)
        fks = []
        for fk in foreign_keys:
            if isinstance(fk, ForeignKey):
                fks.append(fk)
                continue
            if isinstance(fk, str):
                # A bare column name - guess the other table and column
                other_table = table.guess_foreign_table(fk)
                other_column = table.guess_foreign_column(other_table)
                fks.append(ForeignKey(name, fk, other_table, other_column))
                continue
            if not isinstance(fk, (tuple, list)):
                raise ValueError(  # noqa: TRY004
                    "foreign_keys= should be a list of tuples, "
                    "ForeignKey objects or column name strings"
                )
            tuple_or_list = cast(Sequence[Any], fk)
            if len(tuple_or_list) == 4:
                if tuple_or_list[0] != name:
                    raise ValueError(
                        f"First item in {tuple_or_list} should have been {name}"
                    )
                tuple_or_list = tuple_or_list[1:]
            if len(tuple_or_list) not in (2, 3):
                raise ValueError(
                    "foreign_keys= should be a list of tuple pairs or triples"
                )
            column_or_columns = tuple_or_list[0]
            other_table = tuple_or_list[1]
            if isinstance(column_or_columns, (list, tuple)):
                # Compound foreign key
                columns = tuple(column_or_columns)
                if len(tuple_or_list) == 3:
                    if not isinstance(tuple_or_list[2], (list, tuple)):
                        raise ValueError(
                            f"Compound foreign key {tuple(tuple_or_list)} should reference a tuple "
                            "of other columns"
                        )
                    other_columns = tuple(tuple_or_list[2])
                else:
                    # Guess the compound primary key of the other table
                    other_columns = tuple(self.table(other_table).pks)
                if len(columns) != len(other_columns):
                    raise ValueError(
                        f"Compound foreign key {tuple(tuple_or_list)} should have the same number "
                        "of columns on both sides"
                    )
                if len(columns) == 1:
                    # Single-column key passed as a one-item list
                    fks.append(
                        ForeignKey(name, columns[0], other_table, other_columns[0])
                    )
                else:
                    fks.append(
                        ForeignKey(
                            name,
                            None,
                            other_table,
                            None,
                            columns=columns,
                            other_columns=other_columns,
                            is_compound=True,
                        )
                    )
            elif len(tuple_or_list) == 3:
                fks.append(
                    ForeignKey(name, column_or_columns, other_table, tuple_or_list[2])
                )
            else:
                # Guess the primary key
                fks.append(
                    ForeignKey(
                        name,
                        column_or_columns,
                        other_table,
                        table.guess_foreign_column(other_table),
                    )
                )
        return fks

    def _resolve_foreign_key_casing(
        self, fk: ForeignKey, columns: Iterable[str]
    ) -> ForeignKey:
        """
        Return ``fk`` with its column references resolved to match the casing
        of the actual columns. ``columns`` provides the column names of
        ``fk.table``, which may be a table that is still being created.
        """
        resolved_columns = tuple(resolve_casing(c, columns) for c in fk.columns)
        if fk.other_table == fk.table:
            other_candidates: Iterable[str] = columns
        else:
            other_candidates = self[fk.other_table].columns_dict
        resolved_other_columns = tuple(
            resolve_casing(c, other_candidates) for c in fk.other_columns
        )
        if (
            resolved_columns == fk.columns
            and resolved_other_columns == fk.other_columns
        ):
            return fk
        if fk.is_compound:
            return ForeignKey(
                fk.table,
                None,
                fk.other_table,
                None,
                columns=resolved_columns,
                other_columns=resolved_other_columns,
                is_compound=True,
                on_delete=fk.on_delete,
                on_update=fk.on_update,
            )
        return ForeignKey(
            fk.table,
            resolved_columns[0],
            fk.other_table,
            resolved_other_columns[0],
            on_delete=fk.on_delete,
            on_update=fk.on_update,
        )

    def create_table_sql(
        self,
        name: str,
        columns: dict[str, Any],
        pk: Any | None = None,
        foreign_keys: ForeignKeysType | None = None,
        column_order: list[str] | None = None,
        not_null: Iterable[str] | None = None,
        defaults: dict[str, Any] | None = None,
        hash_id: str | None = None,
        hash_id_columns: Iterable[str] | None = None,
        extracts: dict[str, str] | list[str] | None = None,
        if_not_exists: bool = False,
        strict: bool = False,
        _checks: Iterable[Check] | None = None,
        _column_comments: Mapping[str, ColumnComments] | None = None,
        _autoincrement: str | None = None,
        _uniques: Iterable[Unique] | None = None,
        _column_collations: Mapping[str, str] | None = None,
    ) -> str:
        """
        Returns the SQL ``CREATE TABLE`` statement for creating the specified table.

        :param name: Name of table
        :param columns: Dictionary mapping column names to their types, for example ``{"name": str, "age": int}``
        :param pk: String name of column to use as a primary key, or a tuple of strings for a compound primary key covering multiple columns
        :param foreign_keys: List of foreign key definitions for this table
        :param column_order: List specifying which columns should come first
        :param not_null: List of columns that should be created as ``NOT NULL``
        :param defaults: Dictionary specifying default values for columns
        :param hash_id: Name of column to be used as a primary key containing a hash of the other columns
        :param hash_id_columns: List of columns to be used when calculating the hash ID for a row
        :param extracts: List or dictionary of columns to be extracted during inserts, see :ref:`python_api_extracts`
        :param if_not_exists: Use ``CREATE TABLE IF NOT EXISTS``
        :param strict: Apply STRICT mode to table
        """
        if hash_id_columns and (hash_id is None):
            hash_id = "id"
        resolved_fks: list[ForeignKey] = [
            self._resolve_foreign_key_casing(fk, columns)
            for fk in self.resolve_foreign_keys(name, foreign_keys or [])
        ]
        # Compound foreign keys are rendered as table-level constraints;
        # single-column ones as inline REFERENCES on their column
        foreign_keys_by_column = {
            fk.column: fk for fk in resolved_fks if not fk.is_compound
        }
        # any extracts will be treated as integer columns with a foreign key
        extracts = resolve_extracts(extracts)
        for extract_column, extract_table in extracts.items():
            if isinstance(extract_column, tuple):
                assert False
            # Ensure other table exists
            if not self[extract_table].exists():
                self.create_table(extract_table, {"id": int, "value": str}, pk="id")
            columns[extract_column] = int
            foreign_keys_by_column[extract_column] = ForeignKey(
                name, extract_column, extract_table, "id"
            )
        # Soundness check not_null, and defaults if provided
        not_null = {resolve_casing(n, columns) for n in not_null or set()}
        defaults = {resolve_casing(n, columns): v for n, v in (defaults or {}).items()}
        if column_order is not None:
            column_order = [resolve_casing(c, columns) for c in column_order]
        column_comments = {
            resolve_casing(name, columns): comments
            for name, comments in (_column_comments or {}).items()
        }
        column_collations = {
            resolve_casing(name, columns): collation
            for name, collation in (_column_collations or {}).items()
        }
        checks = list(_checks or ())
        checks_by_column: dict[str, list[Check]] = {}
        table_checks: list[Check] = []
        for check in checks:
            if check.column:
                column = resolve_casing(check.column, columns)
                if column not in columns:
                    raise AlterError(
                        f"No such column for CHECK constraint: {check.column}"
                    )
                checks_by_column.setdefault(column, []).append(check)
            else:
                table_checks.append(check)
        uniques_by_column: dict[str, list[Unique]] = {}
        table_uniques: list[Unique] = []
        for unique in _uniques or ():
            resolved_unique = Unique(
                tuple(
                    UniqueColumn(
                        resolve_casing(column.name, columns),
                        collation=column.collation,
                        order=column.order,
                    )
                    for column in unique.columns
                ),
                name=unique.name,
                column=(
                    resolve_casing(unique.column, columns) if unique.column else ""
                ),
                conflict=unique.conflict,
            )
            missing = [
                column.name
                for column in resolved_unique.columns
                if column.name not in columns
            ]
            if missing:
                raise AlterError(
                    "No such column for UNIQUE constraint: {}".format(
                        ", ".join(missing)
                    )
                )
            if resolved_unique.column:
                if (
                    len(resolved_unique.columns) != 1
                    or resolved_unique.columns[0].name != resolved_unique.column
                ):
                    raise AlterError("Invalid column-level UNIQUE constraint")
                if any(
                    column.collation or column.order
                    for column in resolved_unique.columns
                ):
                    # Render this as a table constraint so the collation or sort
                    # order that governs uniqueness can be represented explicitly.
                    table_uniques.append(
                        Unique(
                            resolved_unique.columns,
                            name=resolved_unique.name,
                            conflict=resolved_unique.conflict,
                        )
                    )
                else:
                    uniques_by_column.setdefault(resolved_unique.column, []).append(
                        resolved_unique
                    )
            else:
                table_uniques.append(resolved_unique)
        if not columns:
            raise ValueError("Tables must have at least one column")
        if not all(n in columns for n in not_null):
            raise ValueError(
                f"not_null set {not_null!r} includes items not in columns {set(columns.keys())!r}"
            )
        if not all(n in columns for n in defaults):
            raise ValueError(
                f"defaults set {set(defaults)!r} includes items not in columns {set(columns.keys())!r}"
            )
        column_items = list(columns.items())
        if column_order is not None:

            def sort_key(p):
                return column_order.index(p[0]) if p[0] in column_order else 999

            column_items.sort(key=sort_key)
        if hash_id:
            column_items.insert(0, (hash_id, str))
            pk = hash_id
        # Soundness check foreign_keys point to existing tables
        for fk in resolved_fks:
            for other_column in fk.other_columns:
                if fk.other_table == name and columns.get(other_column):
                    continue
                if other_column != "rowid" and not any(
                    c for c in self[fk.other_table].columns if c.name == other_column
                ):
                    raise AlterError(f"No such column: {fk.other_table}.{other_column}")

        column_defs = []
        # ensure pk is a tuple
        single_pk = None
        if isinstance(pk, (list, tuple)) and len(pk) == 1 and isinstance(pk[0], str):
            pk = pk[0]
        if isinstance(pk, str):
            single_pk = pk = resolve_casing(pk, [c[0] for c in column_items])
            if pk not in [c[0] for c in column_items]:
                column_items.insert(0, (pk, int))
        elif pk:
            pk = [resolve_casing(p, [c[0] for c in column_items]) for p in pk]
        if _autoincrement is not None:
            _autoincrement = resolve_casing(
                _autoincrement, [c[0] for c in column_items]
            )
            if _autoincrement != single_pk:
                raise ValueError("AUTOINCREMENT requires a single-column primary key")
        for column_name, column_type in column_items:
            column_extras = []
            if column_name in column_collations:
                column_extras.append(
                    f"COLLATE {quote_identifier(column_collations[column_name])}"
                )
            if column_name == single_pk:
                column_extras.append("PRIMARY KEY")
                if column_name == _autoincrement:
                    if COLUMN_TYPE_MAPPING[column_type] != "INTEGER":
                        raise ValueError(
                            "AUTOINCREMENT requires an INTEGER PRIMARY KEY column"
                        )
                    column_extras.append("AUTOINCREMENT")
            if column_name in not_null:
                column_extras.append("NOT NULL")
            if column_name in defaults and defaults[column_name] is not None:
                column_extras.append(
                    f"DEFAULT {self.quote_default_value(defaults[column_name])}"
                )
            if column_name in foreign_keys_by_column:
                fk = foreign_keys_by_column[column_name]
                column_extras.append(
                    f"REFERENCES {quote_identifier(fk.other_table)}({quote_identifier(cast(str, fk.other_column))}){_fk_actions_sql(fk)}"
                )
            column_extras.extend(
                _unique_constraint_sql(unique)
                for unique in uniques_by_column.get(column_name, ())
            )
            column_extras.extend(
                _check_constraint_sql(check)
                for check in checks_by_column.get(column_name, ())
            )
            column_type_str = COLUMN_TYPE_MAPPING[column_type]
            # Special case for strict tables to map FLOAT to REAL
            # Refs https://github.com/simonw/sqlite-utils/issues/644
            if strict and column_type_str == "FLOAT":
                column_type_str = "REAL"
            column_definition = "   {} {column_type}{column_extras}".format(
                quote_identifier(column_name),
                column_type=column_type_str,
                column_extras=(
                    (" " + " ".join(column_extras)) if column_extras else ""
                ),
            )
            column_defs.append(
                _column_definition_with_comments(
                    column_definition, column_comments.get(column_name)
                )
            )
        extra_pk = ""
        if single_pk is None and pk and len(pk) > 1:
            extra_pk = ",\n   PRIMARY KEY ({pks})".format(
                pks=", ".join([quote_identifier(p) for p in pk])
            )
        # Compound foreign keys become table-level FOREIGN KEY constraints
        column_names = [c[0] for c in column_items]
        for fk in resolved_fks:
            if not fk.is_compound:
                continue
            missing = [c for c in fk.columns if c not in column_names]
            if missing:
                raise AlterError(
                    "No such column: {}".format(", ".join(sorted(missing)))
                )
            column_defs.append(
                "   FOREIGN KEY ({columns}) REFERENCES {other_table}({other_columns}){actions}".format(
                    columns=", ".join(quote_identifier(c) for c in fk.columns),
                    other_table=quote_identifier(fk.other_table),
                    other_columns=", ".join(
                        quote_identifier(c) for c in fk.other_columns
                    ),
                    actions=_fk_actions_sql(fk),
                )
            )
        column_defs.extend(
            f"   {_unique_constraint_sql(unique)}" for unique in table_uniques
        )
        column_defs.extend(
            f"   {_check_constraint_sql(check)}" for check in table_checks
        )
        columns_sql = ",\n".join(column_defs)
        sql = """CREATE TABLE {if_not_exists}{table} (
{columns_sql}{extra_pk}
){strict};
        """.format(
            if_not_exists="IF NOT EXISTS " if if_not_exists else "",
            table=quote_identifier(name),
            columns_sql=columns_sql,
            extra_pk=extra_pk,
            strict=" STRICT" if strict and self.supports_strict else "",
        )
        return sql

    def create_table(
        self,
        name: str,
        columns: dict[str, Any],
        pk: Any | None = None,
        foreign_keys: ForeignKeysType | None = None,
        column_order: list[str] | None = None,
        not_null: Iterable[str] | None = None,
        defaults: dict[str, Any] | None = None,
        hash_id: str | None = None,
        hash_id_columns: Iterable[str] | None = None,
        extracts: dict[str, str] | list[str] | None = None,
        if_not_exists: bool = False,
        replace: bool = False,
        ignore: bool = False,
        transform: bool = False,
        strict: bool = False,
    ) -> "Table":
        """
        Create a table with the specified name and the specified ``{column_name: type}`` columns.

        See :ref:`python_api_explicit_create`.

        :param name: Name of table
        :param columns: Dictionary mapping column names to their types, for example ``{"name": str, "age": int}``
        :param pk: String name of column to use as a primary key, or a tuple of strings for a compound primary key covering multiple columns
        :param foreign_keys: List of foreign key definitions for this table
        :param column_order: List specifying which columns should come first
        :param not_null: List of columns that should be created as ``NOT NULL``
        :param defaults: Dictionary specifying default values for columns
        :param hash_id: Name of column to be used as a primary key containing a hash of the other columns
        :param hash_id_columns: List of columns to be used when calculating the hash ID for a row
        :param extracts: List or dictionary of columns to be extracted during inserts, see :ref:`python_api_extracts`
        :param if_not_exists: Use ``CREATE TABLE IF NOT EXISTS``
        :param replace: Drop and replace table if it already exists
        :param ignore: Silently do nothing if table already exists
        :param transform: If table already exists transform it to fit the specified schema
        :param strict: Apply STRICT mode to table
        """
        # Transform table to match the new definition if table already exists:
        if self[name].exists():
            if ignore:
                return self.table(name)
            elif replace:
                self[name].drop()
        if transform and self[name].exists():
            table = self.table(name)
            should_transform = False
            # First add missing columns and figure out columns to drop
            existing_columns = table.columns_dict
            # Match existing columns case-insensitively, the way SQLite does
            columns = {
                resolve_casing(col_name, existing_columns): col_type
                for col_name, col_type in columns.items()
            }
            missing_columns = {
                col_name: col_type
                for col_name, col_type in columns.items()
                if col_name not in existing_columns
            }
            columns_to_drop = [
                column for column in existing_columns if column not in columns
            ]
            if missing_columns:
                for col_name, col_type in missing_columns.items():
                    table.add_column(col_name, col_type)
            if missing_columns or columns_to_drop or columns != existing_columns:
                should_transform = True
            # Do we need to change the column order?
            if (
                column_order
                and list(existing_columns)[: len(column_order)] != column_order
            ):
                should_transform = True
            # Has the primary key changed?
            current_pks = table.pks
            desired_pk = None
            if isinstance(pk, str):
                desired_pk = [resolve_casing(pk, existing_columns)]
            elif pk:
                desired_pk = [resolve_casing(p, existing_columns) for p in pk]
            if desired_pk and current_pks != desired_pk:
                should_transform = True
            # Any not-null changes?
            current_not_null = {c.name for c in table.columns if c.notnull}
            desired_not_null = (
                {resolve_casing(n, existing_columns) for n in not_null}
                if not_null
                else set()
            )
            if current_not_null != desired_not_null:
                should_transform = True
            # How about defaults?
            if (
                defaults
                and {
                    resolve_casing(c, existing_columns): v for c, v in defaults.items()
                }
                != table.default_values
            ):
                should_transform = True
            # Only run .transform() if there is something to do
            if should_transform:
                table.transform(
                    types=columns,
                    drop=columns_to_drop,
                    column_order=column_order,
                    not_null=not_null,
                    defaults=defaults,
                    pk=pk,
                )
            return table
        sql = self.create_table_sql(
            name=name,
            columns=columns,
            pk=pk,
            foreign_keys=foreign_keys,
            column_order=column_order,
            not_null=not_null,
            defaults=defaults,
            hash_id=hash_id,
            hash_id_columns=hash_id_columns,
            extracts=extracts,
            if_not_exists=if_not_exists,
            strict=strict,
        )
        self.execute(sql)
        return self.table(
            name,
            pk=pk,
            foreign_keys=foreign_keys,
            column_order=column_order,
            not_null=not_null,
            defaults=defaults,
            hash_id=hash_id,
            hash_id_columns=hash_id_columns,
        )

    def rename_table(self, name: str, new_name: str) -> None:
        """
        Rename a table.

        :param name: Current table name
        :param new_name: Name to rename it to
        """
        self.execute(
            f"ALTER TABLE {quote_identifier(name)} RENAME TO {quote_identifier(new_name)}"
        )

    def create_view(
        self, name: str, sql: str, ignore: bool = False, replace: bool = False
    ) -> "Database":
        """
        Create a new SQL view with the specified name - ``sql`` should start with ``SELECT ...``.

        :param name: Name of the view
        :param sql: SQL ``SELECT`` query to use for this view.
        :param ignore: Set to ``True`` to do nothing if a view with this name already exists
        :param replace: Set to ``True`` to replace the view if one with this name already exists
        """
        if ignore and replace:
            raise ValueError("Use one or the other of ignore/replace, not both")
        create_sql = f"CREATE VIEW {quote_identifier(name)} AS {sql}"
        if (ignore or replace) and name in self.view_names():
            if ignore or create_sql == self[name].schema:
                return self
            with self.atomic():
                self[name].drop()
                self.execute(create_sql)
        else:
            self.execute(create_sql)
        return self

    def m2m_table_candidates(self, table: str, other_table: str) -> list[str]:
        """
        Given two table names returns the name of tables that could define a
        many-to-many relationship between those two tables, based on having
        foreign keys to both of the provided tables.

        :param table: Table name
        :param other_table: Other table name
        """
        candidates = []
        tables = {table, other_table}
        for table_obj in self.tables:
            # Does it have foreign keys to both table and other_table?
            has_fks_to = {fk.other_table for fk in table_obj.foreign_keys}
            if has_fks_to.issuperset(tables):
                candidates.append(table_obj.name)
        return candidates

    def add_foreign_keys(
        self, foreign_keys: Iterable[ForeignKey | ForeignKeyTuple]
    ) -> None:
        """
        See :ref:`python_api_add_foreign_keys`.

        :param foreign_keys: A list of  ``(table, column, other_table, other_column)``
          tuples - for compound foreign keys, ``column`` and ``other_column`` can
          be tuples of column names
        """
        # Validation and schema construction both iterate these definitions.
        foreign_keys = list(foreign_keys)
        if not all(
            isinstance(fk, ForeignKey)
            or (isinstance(fk, (list, tuple)) and len(fk) == 4)
            for fk in foreign_keys
        ):
            raise ValueError(
                "foreign_keys must be a list of 4-tuples, "
                "(table, column, other_table, other_column)"
            )

        foreign_keys_to_create: list[ForeignKey] = []

        # Verify that all tables and columns exist
        for fk in foreign_keys:
            if isinstance(fk, ForeignKey):
                fk_object = fk
            else:
                table, column_or_columns, other_table, other_column_or_columns = fk
                # Compound foreign keys use tuples of columns
                columns = (
                    (column_or_columns,)
                    if isinstance(column_or_columns, str)
                    else tuple(column_or_columns)
                )
                other_columns = (
                    (other_column_or_columns,)
                    if isinstance(other_column_or_columns, str)
                    else tuple(other_column_or_columns)
                )
                if len(columns) != len(other_columns):
                    raise ValueError(
                        "Compound foreign key must have the same number of "
                        "columns on both sides"
                    )
                if len(columns) == 1:
                    fk_object = ForeignKey(
                        table, columns[0], other_table, other_columns[0]
                    )
                else:
                    fk_object = ForeignKey(
                        table,
                        None,
                        other_table,
                        None,
                        columns=columns,
                        other_columns=other_columns,
                        is_compound=True,
                    )
            table = fk_object.table
            other_table = fk_object.other_table
            if not self.table(table).exists():
                raise AlterError(f"No such table: {table}")
            table_obj = self.table(table)
            fk_object = self._resolve_foreign_key_casing(
                fk_object, table_obj.columns_dict
            )
            columns = tuple(fk_object.columns)
            other_columns = tuple(fk_object.other_columns)
            for column in columns:
                if column not in table_obj.columns_dict:
                    raise AlterError(f"No such column: {column} in {table}")
            if not self[other_table].exists():
                raise AlterError(f"No such other_table: {other_table}")
            for other_column in other_columns:
                if (
                    other_column != "rowid"
                    and other_column not in self[other_table].columns_dict
                ):
                    raise AlterError(
                        f"No such other_column: {other_column} in {other_table}"
                    )
            # Silently skip foreign keys that exist already - but only if
            # they match exactly, including ON DELETE/ON UPDATE actions
            columns_folded = tuple(fold_identifier_case(c) for c in columns)
            other_columns_folded = tuple(fold_identifier_case(c) for c in other_columns)
            existing = [
                fk
                for fk in table_obj.foreign_keys
                if tuple(fold_identifier_case(c) for c in fk.columns) == columns_folded
                and fold_identifier_case(fk.other_table)
                == fold_identifier_case(other_table)
                and tuple(fold_identifier_case(c) for c in fk.other_columns)
                == other_columns_folded
            ]
            if not existing:
                foreign_keys_to_create.append(fk_object)
            elif any(
                fk.on_delete != fk_object.on_delete
                or fk.on_update != fk_object.on_update
                for fk in existing
            ):
                raise AlterError(
                    "Foreign key already exists for {} => {}.{} but with "
                    "different ON DELETE/ON UPDATE actions - use "
                    "table.transform() to change them".format(
                        ", ".join(columns), other_table, ", ".join(other_columns)
                    )
                )

        # Group them by table
        by_table: dict[str, list[ForeignKey]] = {}
        for fk_object in foreign_keys_to_create:
            by_table.setdefault(fk_object.table, []).append(fk_object)

        for table, fks in by_table.items():
            self.table(table).transform(add_foreign_keys=fks)

        if not self.conn.in_transaction:
            self.vacuum()

    def index_foreign_keys(self) -> None:
        "Create indexes for every foreign key column on every table in the database."
        for table_name in self.table_names():
            table = self.table(table_name)
            existing_indexes = {tuple(i.columns) for i in table.indexes}
            for fk in table.foreign_keys:
                # A compound foreign key gets a single composite index
                fk_columns = tuple(fk.columns)
                if fk_columns not in existing_indexes:
                    table.create_index(fk.columns, find_unique_name=True)
                    existing_indexes.add(fk_columns)

    def vacuum(self) -> None:
        "Run a SQLite ``VACUUM`` against the database."
        self.execute("VACUUM;")

    def analyze(self, name: str | None = None) -> None:
        """
        Run ``ANALYZE`` against the entire database or a named table or index.

        :param name: Run ``ANALYZE`` against this specific named table or index
        """
        sql = "ANALYZE"
        if name is not None:
            sql += f" {quote_identifier(name)}"
        self.execute(sql)

    def iterdump(self) -> Generator[str, None, None]:
        "A sequence of strings representing a SQL dump of the database"
        if iterdump:
            yield from iterdump(self.conn)
        else:
            try:
                yield from self.conn.iterdump()
            except AttributeError:
                raise AttributeError(
                    "conn.iterdump() not found - try pip install sqlite-dump"
                )

    def init_spatialite(self, path: str | None = None) -> bool:
        """
        The ``init_spatialite`` method will load and initialize the SpatiaLite extension.
        The ``path`` argument should be an absolute path to the compiled extension, which
        can be found using ``find_spatialite``.

        Returns ``True`` if SpatiaLite was successfully initialized.

        .. code-block:: python

            from sqlite_utils.db import Database
            from sqlite_utils.utils import find_spatialite

            db = Database("mydb.db")
            db.init_spatialite(find_spatialite())

        If you've installed SpatiaLite somewhere unexpected (for testing an alternate version, for example)
        you can pass in an absolute path:

        .. code-block:: python

            from sqlite_utils.db import Database
            from sqlite_utils.utils import find_spatialite

            db = Database("mydb.db")
            db.init_spatialite("./local/mod_spatialite.dylib")

        :param path: Path to SpatiaLite module on disk
        """
        if path is None:
            path = find_spatialite()
        if path is None:
            raise OSError("Could not find SpatiaLite extension")

        self.conn.enable_load_extension(True)
        self.conn.load_extension(path)
        # Initialize SpatiaLite if not yet initialized
        if "spatial_ref_sys" in self.table_names():
            return False
        cursor = self.execute("select InitSpatialMetadata(1)")
        result = cursor.fetchone()
        return result and bool(result[0])


class Queryable:
    db: "Database"
    name: str

    def exists(self) -> bool:
        "Does this table or view exist yet?"
        return False

    def __init__(self, db: "Database", name: str) -> None:
        self.db = db
        self.name = name

    def count_where(
        self,
        where: str | None = None,
        where_args: Sequence | dict[str, Any] | None = None,
    ) -> int:
        """
        Executes ``SELECT count(*) FROM table WHERE ...`` and returns a count.

        :param where: SQL where fragment to use, for example ``id > ?``
        :param where_args: Parameters to use with that fragment - an iterable for ``id > ?``
          parameters, or a dictionary for ``id > :id``
        """
        sql = f"select count(*) from {quote_identifier(self.name)}"
        if where is not None:
            sql += " where " + where
        return self.db.execute(sql, where_args or []).fetchone()[0]

    def execute_count(self) -> int:
        # Backwards compatibility, see https://github.com/simonw/sqlite-utils/issues/305#issuecomment-890713185
        return self.count_where()

    @property
    def count(self) -> int:
        "A count of the rows in this table or view."
        return self.count_where()

    @property
    def rows(self) -> Generator[dict[str, Any], None, None]:
        "Iterate over every dictionaries for each row in this table or view."
        return self.rows_where()

    def rows_where(
        self,
        where: str | None = None,
        where_args: Sequence | dict[str, Any] | None = None,
        order_by: str | None = None,
        select: str = "*",
        limit: int | None = None,
        offset: int | None = None,
    ) -> Generator[dict[str, Any], None, None]:
        """
        Iterate over every row in this table or view that matches the specified where clause.

        Returns each row as a dictionary. See :ref:`python_api_rows` for more details.

        :param where: SQL where fragment to use, for example ``id > ?``
        :param where_args: Parameters to use with that fragment - an iterable for ``id > ?``
          parameters, or a dictionary for ``id > :id``
        :param order_by: Column or fragment of SQL to order by
        :param select: Comma-separated list of columns to select - defaults to ``*``
        :param limit: Integer number of rows to limit to
        :param offset: Integer for SQL offset
        """
        if not self.exists():
            return
        sql = f"select {select} from {quote_identifier(self.name)}"
        if where is not None:
            sql += " where " + where
        if order_by is not None:
            sql += " order by " + order_by
        if limit is not None:
            sql += f" limit {limit}"
        if offset is not None:
            # SQLite requires a limit clause before offset - a negative limit
            # means "no upper bound", so offset works without an explicit limit
            if limit is None:
                sql += " limit -1"
            sql += f" offset {offset}"
        cursor = self.db.execute(sql, where_args or [])
        columns = dedupe_keys(c[0] for c in cursor.description)
        for row in cursor:
            yield dict(zip(columns, row))

    def pks_and_rows_where(
        self,
        where: str | None = None,
        where_args: Sequence | dict[str, Any] | None = None,
        order_by: str | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> Generator[tuple[Any, dict[str, Any]], None, None]:
        """
        Like ``.rows_where()`` but returns ``(pk, row)`` pairs - ``pk`` can be a single value or tuple.

        :param where: SQL where fragment to use, for example ``id > ?``
        :param where_args: Parameters to use with that fragment - an iterable for ``id > ?``
          parameters, or a dictionary for ``id > :id``
        :param order_by: Column or fragment of SQL to order by
        :param select: Comma-separated list of columns to select - defaults to ``*``
        :param limit: Integer number of rows to limit to
        :param offset: Integer for SQL offset
        """
        # This method is defined on Queryable so it serves views too, which
        # have no pks property - sort pk columns into declaration order here
        pk_columns = sorted(
            (column for column in self.columns if column.is_pk),
            key=lambda column: column.is_pk,
        )
        pks = [column.name for column in pk_columns]
        select_parts = [quote_identifier(column.name) for column in self.columns]
        if not pks:
            # rowid is left unquoted: it is not a real column, and SQLite
            # turns a double-quoted identifier that does not resolve into a
            # string literal - on a view that would silently select the
            # string 'rowid' instead of raising an error
            select_parts.insert(0, "rowid")
            pks = ["rowid"]
        select = ",".join(select_parts)
        for row in self.rows_where(
            select=select,
            where=where,
            where_args=where_args,
            order_by=order_by,
            limit=limit,
            offset=offset,
        ):
            row_pk = tuple(row[pk] for pk in pks)
            if len(row_pk) == 1:
                row_pk = row_pk[0]
            yield row_pk, row

    @property
    def columns(self) -> list["Column"]:
        "List of :ref:`Columns <reference_db_other_column>` representing the columns in this table or view."
        if not self.exists():
            return []
        rows = self.db.execute(
            f"PRAGMA table_info({quote_identifier(self.name)})"
        ).fetchall()
        return [Column(*row) for row in rows]

    @property
    def columns_dict(self) -> dict[str, Any]:
        "``{column_name: python-type}`` dictionary representing columns in this table or view."
        return {column.name: column_affinity(column.type) for column in self.columns}

    @property
    def schema(self) -> str:
        "SQL schema for this table or view."
        return self.db.execute(
            "select sql from sqlite_master where name = ?", (self.name,)
        ).fetchone()[0]


class Table(Queryable):
    """
    Tables should usually be initialized using the ``db.table(table_name)`` or
    ``db[table_name]`` methods.

    The following optional parameters can be passed to ``db.table(table_name, ...)``:

    :param db: Provided by ``db.table(table_name)``
    :param name: Provided by ``db.table(table_name)``
    :param pk: Name of the primary key column, or tuple of columns
    :param foreign_keys: List of foreign key definitions
    :param column_order: List of column names in the order they should be in the table
    :param not_null: List of columns that cannot be null
    :param defaults: Dictionary of column names and default values
    :param batch_size: Integer number of rows to insert at a time
    :param hash_id: Name of a column to create and use as a primary key, where the
      value of that primary key is derived from a hash of the row values
    :param hash_id_columns: List of columns to use for the hash_id
    :param alter: If True, automatically alter the table if it doesn't match the schema
    :param ignore: If True, ignore rows that already exist when inserting
    :param replace: If True, replace rows that already exist when inserting
    :param extracts: Dictionary or list of column names to extract into a separate table on inserts
    :param conversions: Dictionary of column names and conversion functions
    :param columns: Dictionary of column names to column types
    :param strict: If True, apply STRICT mode to table
    """

    #: The ``rowid`` of the last inserted, updated or selected row.
    last_rowid: int | None = None
    #: The primary key of the last inserted, updated or selected row.
    last_pk: Any | None = None

    def __init__(
        self,
        db: Database,
        name: str,
        pk: Any | None = None,
        foreign_keys: ForeignKeysType | None = None,
        column_order: list[str] | None = None,
        not_null: Iterable[str] | None = None,
        defaults: dict[str, Any] | None = None,
        batch_size: int = 100,
        hash_id: str | None = None,
        hash_id_columns: Iterable[str] | None = None,
        alter: bool = False,
        ignore: bool = False,
        replace: bool = False,
        extracts: dict[str, str] | list[str] | None = None,
        conversions: dict | None = None,
        columns: dict[str, Any] | None = None,
        strict: bool = False,
    ):
        super().__init__(db, name)
        if isinstance(hash_id_columns, Iterator):
            hash_id_columns = tuple(hash_id_columns)
        self._defaults = {
            "pk": pk,
            "foreign_keys": foreign_keys,
            "column_order": column_order,
            "not_null": not_null,
            "defaults": defaults,
            "batch_size": batch_size,
            "hash_id": hash_id,
            "hash_id_columns": hash_id_columns,
            "alter": alter,
            "ignore": ignore,
            "replace": replace,
            "extracts": extracts,
            "conversions": conversions or {},
            "columns": columns,
            "strict": strict,
        }

    def __repr__(self) -> str:
        return "<Table {}{}>".format(
            self.name,
            (
                " (does not exist yet)"
                if not self.exists()
                else " ({})".format(", ".join(c.name for c in self.columns))
            ),
        )

    @property
    def count(self) -> int:
        "Count of the rows in this table - optionally from the table count cache, if configured."
        if self.db.use_counts_table:
            counts = self.db.cached_counts([self.name])
            if counts:
                return next(iter(counts.values()))
        return self.count_where()

    def exists(self) -> bool:
        return self.name in self.db.table_names()

    @property
    def pks(self) -> list[str]:
        """
        Primary key columns for this table, in PRIMARY KEY declaration order -
        ``PRAGMA table_info`` sets ``is_pk`` to the 1-based position of each
        column within the primary key, which can differ from the order of the
        columns in the table. SQLite uses the declaration order to resolve
        implicit foreign key references, so this order matters.
        """
        pk_columns = sorted(
            (column for column in self.columns if column.is_pk),
            key=lambda column: column.is_pk,
        )
        names = [column.name for column in pk_columns]
        if not names:
            names = ["rowid"]
        return names

    @property
    def use_rowid(self) -> bool:
        "Does this table use ``rowid`` for its primary key (no other primary keys are specified)?"
        return not any(column for column in self.columns if column.is_pk)

    @property
    def checks(self) -> list[Check]:
        "List of column-level and table-level CHECK constraints on this table."
        if not self.exists() or self.virtual_table_using is not None:
            return []
        return parse_checks(self.schema)

    @property
    def column_checks(self) -> dict[str, list[Check]]:
        "CHECK constraints grouped by the column on which they are defined."
        checks: dict[str, list[Check]] = {}
        for check in self.checks:
            if check.column:
                checks.setdefault(check.column, []).append(check)
        return checks

    @property
    def table_checks(self) -> list[Check]:
        "Table-level CHECK constraints on this table."
        return [check for check in self.checks if not check.column]

    def get(self, pk_values: list | tuple | str | int) -> dict:
        """
        Return row (as dictionary) for the specified primary key.

        Raises ``sqlite_utils.db.NotFoundError`` if a matching row cannot be found.

        :param pk_values: A single value, or a tuple of values for tables that have a compound primary key
        """
        if not isinstance(pk_values, (list, tuple)):
            pk_values = [pk_values]
        pks = self.pks
        last_pk = pk_values[0] if len(pks) == 1 else pk_values
        if len(pks) != len(pk_values):
            raise NotFoundError(
                "Need {} primary key value{}".format(
                    len(pks), "" if len(pks) == 1 else "s"
                )
            )

        wheres = [f"{quote_identifier(pk_name)} = ?" for pk_name in pks]
        rows = self.rows_where(" and ".join(wheres), pk_values)
        try:
            row = next(iter(rows))
            self.last_pk = last_pk
            return row
        except StopIteration:
            raise NotFoundError

    @property
    def foreign_keys(self) -> list["ForeignKey"]:
        """
        List of foreign keys defined on this table.

        Compound (multi-column) foreign keys are returned as a single
        ``ForeignKey`` with ``is_compound=True`` and populated
        ``columns``/``other_columns`` lists.
        """
        # PRAGMA foreign_key_list returns one row per column, grouped by "id"
        # with "seq" giving the column order within a compound foreign key.
        by_id: dict[int, list] = {}
        for row in self.db.execute(
            f"PRAGMA foreign_key_list({quote_identifier(self.name)})"
        ).fetchall():
            if row is not None:
                id, seq, table_name, from_, to_, on_update, on_delete, _match = row
                by_id.setdefault(id, []).append(
                    (seq, table_name, from_, to_, on_update, on_delete)
                )
        fks = []
        for id in sorted(by_id):
            rows = sorted(by_id[id])  # order columns by seq
            other_table = rows[0][1]
            columns = tuple(row[2] for row in rows)
            other_columns = tuple(row[3] for row in rows)
            if all(c is None for c in other_columns):
                # "REFERENCES other_table" with no columns - the pragma
                # returns None, meaning the other table's primary key
                other_table_pks = tuple(self.db.table(other_table).pks)
                if len(other_table_pks) == len(columns):
                    other_columns = other_table_pks
            is_compound = len(rows) > 1
            fks.append(
                ForeignKey(
                    table=self.name,
                    column=None if is_compound else columns[0],
                    other_table=other_table,
                    other_column=None if is_compound else other_columns[0],
                    columns=columns,
                    other_columns=other_columns,
                    is_compound=is_compound,
                    on_update=rows[0][4],
                    on_delete=rows[0][5],
                )
            )
        return fks

    @property
    def virtual_table_using(self) -> str | None:
        "Type of virtual table, or ``None`` if this is not a virtual table."
        match = _virtual_table_using_re.match(self.schema)
        if match is None:
            return None
        return match.groupdict()["using"].upper()

    @property
    def indexes(self) -> list[Index]:
        "List of indexes defined on this table."
        sql = f"PRAGMA index_list({quote_identifier(self.name)})"
        indexes = []
        for row in self.db.execute_returning_dicts(sql):
            index_name = row["name"]
            column_sql = f"PRAGMA index_info({quote_identifier(index_name)})"
            columns = []
            for seqno, cid, name in self.db.execute(column_sql).fetchall():
                columns.append(name)
            row["columns"] = columns
            # These columns may be missing on older SQLite versions:
            for key, default in {"origin": "c", "partial": 0}.items():
                if key not in row:
                    row[key] = default
            indexes.append(Index(**row))
        return indexes

    @property
    def xindexes(self) -> list[XIndex]:
        "List of indexes defined on this table using the more detailed ``XIndex`` format."
        sql = f"PRAGMA index_list({quote_identifier(self.name)})"
        indexes = []
        for row in self.db.execute_returning_dicts(sql):
            index_name = row["name"]
            column_sql = f"PRAGMA index_xinfo({quote_identifier(index_name)})"
            index_columns = []
            for info in self.db.execute(column_sql).fetchall():
                index_columns.append(XIndexColumn(*info))
            indexes.append(XIndex(index_name, index_columns))
        return indexes

    @property
    def triggers(self) -> list[Trigger]:
        "List of triggers defined on this table."
        return [
            Trigger(*r)
            for r in self.db.execute(
                "select name, tbl_name, sql from sqlite_master where type = 'trigger'"
                " and tbl_name = ?",
                (self.name,),
            ).fetchall()
        ]

    @property
    def triggers_dict(self) -> dict[str, str]:
        "``{trigger_name: sql}`` dictionary of triggers defined on this table."
        return {trigger.name: trigger.sql for trigger in self.triggers}

    @property
    def default_values(self) -> dict[str, Any]:
        "``{column_name: default_value}`` dictionary of default values for columns in this table."
        return {
            column.name: _decode_default_value(column.default_value)
            for column in self.columns
            if column.default_value is not None
        }

    @property
    def strict(self) -> bool:
        "Is this a STRICT table?"
        table_suffix = self.schema.split(")")[-1].strip().upper()
        table_options = [bit.strip() for bit in table_suffix.split(",")]
        return "STRICT" in table_options

    def create(
        self,
        columns: dict[str, Any],
        pk: Any | None = DEFAULT,
        foreign_keys: ForeignKeysType | None | Default = DEFAULT,
        column_order: list[str] | None | Default = DEFAULT,
        not_null: Iterable[str] | None | Default = DEFAULT,
        defaults: dict[str, Any] | None | Default = DEFAULT,
        hash_id: str | None | Default = DEFAULT,
        hash_id_columns: Iterable[str] | None | Default = DEFAULT,
        extracts: dict[str, str] | list[str] | None | Default = DEFAULT,
        if_not_exists: bool = False,
        replace: bool = False,
        ignore: bool = False,
        transform: bool = False,
        strict: bool | Default | None = DEFAULT,
    ) -> "Table":
        """
        Create a table with the specified columns.

        See :ref:`python_api_explicit_create` for full details.

        :param columns: Dictionary mapping column names to their types, for example ``{"name": str, "age": int}``
        :param pk: String name of column to use as a primary key, or a tuple of strings for a compound primary key covering multiple columns
        :param foreign_keys: List of foreign key definitions for this table
        :param column_order: List specifying which columns should come first
        :param not_null: List of columns that should be created as ``NOT NULL``
        :param defaults: Dictionary specifying default values for columns
        :param hash_id: Name of column to be used as a primary key containing a hash of the other columns
        :param hash_id_columns: List of columns to be used when calculating the hash ID for a row
        :param extracts: List or dictionary of columns to be extracted during inserts, see :ref:`python_api_extracts`
        :param if_not_exists: Use ``CREATE TABLE IF NOT EXISTS``
        :param replace: Drop and replace table if it already exists
        :param ignore: Silently do nothing if table already exists
        :param transform: If table already exists transform it to fit the specified schema
        :param strict: Apply STRICT mode to table
        """
        # Resolve defaults from _defaults (issue #655)
        pk = self.value_or_default("pk", pk)
        foreign_keys = self.value_or_default("foreign_keys", foreign_keys)
        column_order = self.value_or_default("column_order", column_order)
        not_null = self.value_or_default("not_null", not_null)
        defaults = self.value_or_default("defaults", defaults)
        hash_id = self.value_or_default("hash_id", hash_id)
        hash_id_columns = self.value_or_default("hash_id_columns", hash_id_columns)
        if isinstance(hash_id_columns, Iterator):
            hash_id_columns = tuple(hash_id_columns)
        extracts = self.value_or_default("extracts", extracts)
        strict = self.value_or_default("strict", strict)

        # Store configuration in _defaults for subsequent operations (issue #655)
        # Don't store pk if hash_id is set, since pk is derived from hash_id in that case
        if pk is not None and hash_id is None:
            self._defaults["pk"] = pk
        if foreign_keys is not None:
            self._defaults["foreign_keys"] = foreign_keys
        if column_order is not None:
            self._defaults["column_order"] = column_order
        if not_null is not None:
            self._defaults["not_null"] = not_null
        if defaults is not None:
            self._defaults["defaults"] = defaults
        if hash_id is not None:
            self._defaults["hash_id"] = hash_id
        if hash_id_columns is not None:
            self._defaults["hash_id_columns"] = hash_id_columns
        if extracts is not None:
            self._defaults["extracts"] = extracts
        if strict:
            self._defaults["strict"] = strict

        columns = {name: value for (name, value) in columns.items()}
        with self.db.atomic():
            self.db.create_table(
                self.name,
                columns,
                pk=pk,
                foreign_keys=foreign_keys,  # type: ignore[arg-type]
                column_order=column_order,  # type: ignore[arg-type]
                not_null=not_null,  # type: ignore[arg-type]
                defaults=defaults,  # type: ignore[arg-type]
                hash_id=hash_id,  # type: ignore[arg-type]
                hash_id_columns=hash_id_columns,  # type: ignore[arg-type]
                extracts=extracts,  # type: ignore[arg-type]
                if_not_exists=if_not_exists,
                replace=replace,
                ignore=ignore,
                transform=transform,
                strict=cast(bool, strict),
            )
        return self

    def duplicate(self, new_name: str) -> "Table":
        """
        Create a duplicate of this table, copying across the schema, indexes, rowids
        and all row data. Triggers are not copied.

        :param new_name: Name of the new table
        """
        if not self.exists():
            raise NoTable(f"Table {self.name} does not exist")
        with self.db.atomic():
            if self.virtual_table_using is not None:
                sql = f"CREATE TABLE {quote_identifier(new_name)} AS SELECT * FROM {quote_identifier(self.name)};"
                self.db.execute(sql)
                return self.db.table(new_name)
            self.db.execute(
                rewrite_table_references(
                    rename_create_statement(self.schema, new_name), self.name, new_name
                )
            )
            columns = [column.name for column in self.columns]
            if not parse_without_rowid(self.schema):
                # Copy the intrinsic rowid through the first alias that no
                # declared column shadows. table_xinfo also lists generated
                # columns, which shadow an alias but cannot be written to.
                # SQLite before 3.26 has no table_xinfo (it returns no rows),
                # so start from the table_info columns.
                declared = {c.lower() for c in columns}
                declared.update(
                    row[1].lower()
                    for row in self.db.execute(
                        f"PRAGMA table_xinfo({quote_identifier(self.name)})"
                    )
                )
                for alias in ("rowid", "_rowid_", "oid"):
                    if alias not in declared:
                        columns.insert(0, alias)
                        break
            columns_sql = ", ".join(quote_identifier(c) for c in columns)
            self.db.execute(
                f"INSERT INTO {quote_identifier(new_name)} ({columns_sql}) "
                f"SELECT {columns_sql} FROM {quote_identifier(self.name)};"
            )
            if parse_autoincrement(self.schema):
                sequence_row = self.db.execute(
                    "SELECT seq FROM sqlite_sequence WHERE name = ?", [self.name]
                ).fetchone()
                if sequence_row is not None:
                    self.db.execute(
                        "UPDATE sqlite_sequence SET seq = MAX(seq, ?) WHERE name = ?",
                        [sequence_row[0], new_name],
                    )
                    self.db.execute(
                        "INSERT INTO sqlite_sequence (name, seq) SELECT ?, ? "
                        "WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = ?)",
                        [new_name, sequence_row[0], new_name],
                    )
            # Index names must be unique across the database
            existing_names = {
                fold_identifier_case(row[0])
                for row in self.db.execute("SELECT name FROM sqlite_master")
            }
            for index in self.indexes:
                row = self.db.execute(
                    "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?",
                    [index.name],
                ).fetchone()
                if row is None or row[0] is None:
                    # Automatic index for a PRIMARY KEY or UNIQUE constraint
                    continue
                base_name = _duplicate_index_name(index.name, self.name, new_name)
                index_name = base_name
                suffix = 2
                while fold_identifier_case(index_name) in existing_names:
                    index_name = f"{base_name}_{suffix}"
                    suffix += 1
                existing_names.add(fold_identifier_case(index_name))
                self.db.execute(
                    rewrite_table_references(
                        rename_create_statement(row[0], index_name, table=new_name),
                        self.name,
                        new_name,
                    )
                )
        return self.db.table(new_name)

    def transform(
        self,
        *,
        types: dict | None = None,
        rename: dict | None = None,
        drop: Iterable | None = None,
        pk: Any | None = DEFAULT,
        not_null: Iterable[str] | None = None,
        defaults: dict[str, Any] | None = None,
        drop_foreign_keys: Iterable[str] | None = None,
        add_foreign_keys: ForeignKeysType | None = None,
        foreign_keys: ForeignKeysType | None = None,
        column_order: list[str] | None = None,
        keep_table: str | None = None,
        strict: bool | None = None,
        before_swap: Callable[[str, str], None] | None = None,
    ) -> "Table":
        """
        Apply an advanced alter table, including operations that are not supported by
        ``ALTER TABLE`` in SQLite itself.

        See :ref:`python_api_transform` for full details.

        Raises :py:class:`sqlite_utils.db.TransactionError` if called while a
        transaction is open with ``PRAGMA foreign_keys`` enabled and the table
        is referenced by foreign keys with destructive ``ON DELETE`` actions -
        see :ref:`python_api_transform_foreign_keys_transactions`.

        :param types: Columns that should have their type changed, for example ``{"weight": float}``
        :param rename: Columns to rename, for example ``{"headline": "title"}``
        :param drop: Columns to drop
        :param pk: New primary key for the table
        :param not_null: Columns to set as ``NOT NULL``
        :param defaults: Default values for columns
        :param drop_foreign_keys: Foreign key constraints to remove - a column name
          drops any foreign key that column participates in, a tuple of column names
          drops the compound foreign key with exactly those columns
        :param add_foreign_keys: List of foreign keys to add to the table
        :param foreign_keys: List of foreign keys to set for the table, replacing any existing foreign keys
        :param column_order: List of strings specifying a full or partial column order
          to use when creating the table
        :param keep_table: If specified, the existing table will be renamed to this and will not be
          dropped
        :param strict: Set to ``True`` to make the table strict or ``False`` to make it
          non-strict. Defaults to ``None``, which preserves the existing strict mode.
        :param before_swap: Called with the original and replacement table names after copying the rows. Raise an exception to roll back the transformation.
        """
        if not self.exists():
            raise ValueError("Cannot transform a table that doesn't exist yet")
        new_table_name, create_and_copy, swap = self._transform_plan(
            types=types,
            rename=rename,
            drop=drop,
            pk=pk,
            not_null=not_null,
            defaults=defaults,
            drop_foreign_keys=drop_foreign_keys,
            add_foreign_keys=add_foreign_keys,
            foreign_keys=foreign_keys,
            column_order=column_order,
            keep_table=keep_table,
            strict=strict,
        )
        pragma_foreign_keys_was_on = bool(
            self.db.execute("PRAGMA foreign_keys").fetchone()[0]
        )
        already_in_transaction = self.db.conn.in_transaction
        should_disable_foreign_keys = (
            pragma_foreign_keys_was_on and not already_in_transaction
        )
        should_defer_foreign_keys = (
            pragma_foreign_keys_was_on and already_in_transaction
        )
        if should_defer_foreign_keys:
            # PRAGMA foreign_keys is a no-op inside a transaction, and
            # defer_foreign_keys only defers violation checks, not ON DELETE
            # actions - so dropping the old table would still fire destructive
            # actions on any tables that reference it. Refuse rather than
            # silently modify or delete those rows.
            folded_table_name = fold_identifier_case(self.name)
            destructive_fks = [
                (table.name, fk)
                for table in self.db.tables
                for fk in table.foreign_keys
                if fold_identifier_case(fk.other_table) == folded_table_name
                and fk.on_delete in ("CASCADE", "SET NULL", "SET DEFAULT")
            ]
            if destructive_fks:
                raise TransactionError(
                    "Cannot transform table {table} while a transaction is open: "
                    "PRAGMA foreign_keys cannot be changed inside a transaction, "
                    "and the table is referenced by foreign keys with ON DELETE "
                    "actions that would fire when the old table is dropped: "
                    "{fks}. Call transform() outside of the transaction, or "
                    'execute "PRAGMA foreign_keys = off" before opening it.'.format(
                        table=self.name,
                        fks=", ".join(
                            "{}.{} (ON DELETE {})".format(
                                table_name, ", ".join(fk.columns), fk.on_delete
                            )
                            for table_name, fk in destructive_fks
                        ),
                    )
                )
        defer_foreign_keys_was_on = False
        legacy_alter_table = self.db.execute("PRAGMA legacy_alter_table").fetchone()
        try:
            if should_disable_foreign_keys:
                self.db.execute("PRAGMA foreign_keys=0;")
            elif should_defer_foreign_keys:
                defer_foreign_keys_was_on = bool(
                    self.db.execute("PRAGMA defer_foreign_keys").fetchone()[0]
                )
                if not defer_foreign_keys_was_on:
                    self.db.execute("PRAGMA defer_foreign_keys=ON;")
            with self.db.atomic():
                for sql in create_and_copy:
                    self.db.execute(sql)
                if before_swap is not None:
                    before_swap(self.name, new_table_name)
                for sql in swap:
                    self.db.execute(sql)
                # Run the foreign_key_check before we commit
                if pragma_foreign_keys_was_on:
                    foreign_key_violations = self.db.execute(
                        "PRAGMA foreign_key_check;"
                    ).fetchall()
                    if foreign_key_violations:
                        raise sqlite3.IntegrityError("FOREIGN KEY constraint failed")
        except BaseException:
            # Rolling back the schema does not restore this connection setting.
            if legacy_alter_table is not None:
                self.db.execute(f"PRAGMA legacy_alter_table={legacy_alter_table[0]};")
            raise
        finally:
            if should_defer_foreign_keys and not defer_foreign_keys_was_on:
                self.db.execute("PRAGMA defer_foreign_keys=OFF;")
            if should_disable_foreign_keys:
                self.db.execute("PRAGMA foreign_keys=1;")
        if strict is not None:
            self._defaults["strict"] = strict
        return self

    def transform_sql(
        self,
        *,
        types: dict | None = None,
        rename: dict | None = None,
        drop: Iterable | None = None,
        pk: Any | None = DEFAULT,
        not_null: Iterable[str] | None = None,
        defaults: dict[str, Any] | None = None,
        drop_foreign_keys: Iterable | None = None,
        add_foreign_keys: ForeignKeysType | None = None,
        foreign_keys: ForeignKeysType | None = None,
        column_order: list[str] | None = None,
        tmp_suffix: str | None = None,
        keep_table: str | None = None,
        strict: bool | None = None,
    ) -> list[str]:
        """
        Return a list of SQL statements that should be executed in order to apply this transformation.

        :param types: Columns that should have their type changed, for example ``{"weight": float}``
        :param rename: Columns to rename, for example ``{"headline": "title"}``
        :param drop: Columns to drop
        :param pk: New primary key for the table
        :param not_null: Columns to set as ``NOT NULL``
        :param defaults: Default values for columns
        :param drop_foreign_keys: Foreign key constraints to remove - a column name
          drops any foreign key that column participates in, a tuple of column names
          drops the compound foreign key with exactly those columns
        :param add_foreign_keys: List of foreign keys to add to the table
        :param foreign_keys: List of foreign keys to set for the table, replacing any existing foreign keys
        :param column_order: List of strings specifying a full or partial column order
          to use when creating the table
        :param tmp_suffix: Suffix to use for the temporary table name
        :param keep_table: If specified, the existing table will be renamed to this and will not be
          dropped
        :param strict: Set to ``True`` to make the table strict or ``False`` to make it
          non-strict. Defaults to ``None``, which preserves the existing strict mode.
        """
        _, create_and_copy, swap = self._transform_plan(
            types=types,
            rename=rename,
            drop=drop,
            pk=pk,
            not_null=not_null,
            defaults=defaults,
            drop_foreign_keys=drop_foreign_keys,
            add_foreign_keys=add_foreign_keys,
            foreign_keys=foreign_keys,
            column_order=column_order,
            tmp_suffix=tmp_suffix,
            keep_table=keep_table,
            strict=strict,
        )
        return create_and_copy + swap

    def _transform_plan(
        self,
        *,
        types: dict | None,
        rename: dict | None,
        drop: Iterable | None,
        pk: Any | None,
        not_null: Iterable[str] | None,
        defaults: dict[str, Any] | None,
        drop_foreign_keys: Iterable | None,
        add_foreign_keys: ForeignKeysType | None,
        foreign_keys: ForeignKeysType | None,
        column_order: list[str] | None,
        keep_table: str | None,
        strict: bool | None,
        tmp_suffix: str | None = None,
    ) -> tuple[str, list[str], list[str]]:
        """Return the replacement table name and the SQL to run on either side of before_swap."""
        if strict is True and not self.db.supports_strict:
            raise TransformError("SQLite does not support STRICT tables")
        types = types or {}
        rename = rename or {}
        drop = drop or set()

        # Resolve column references against the existing schema, matching
        # case-insensitively the way SQLite does
        existing_columns = self.columns_dict
        types = {resolve_casing(c, existing_columns): t for c, t in types.items()}
        rename = {resolve_casing(c, existing_columns): v for c, v in rename.items()}
        drop = {resolve_casing(c, existing_columns) for c in drop}
        if pk is not DEFAULT and pk is not None:
            if isinstance(pk, str):
                pk = resolve_casing(pk, existing_columns)
            else:
                pk = [resolve_casing(p, existing_columns) for p in pk]
        if isinstance(not_null, dict):
            not_null = {
                resolve_casing(c, existing_columns): v
                for c, v in cast(dict[str, Any], not_null).items()
            }
        elif isinstance(not_null, set):
            not_null = {resolve_casing(c, existing_columns) for c in not_null}
        if defaults is not None:
            defaults = {
                resolve_casing(c, existing_columns): v for c, v in defaults.items()
            }
        if column_order is not None:
            column_order = [resolve_casing(c, existing_columns) for c in column_order]

        try:
            existing_checks = self.checks
            existing_column_comments = parse_column_comments(self.schema)
            existing_column_collations = parse_column_collations(self.schema)
            existing_autoincrement = parse_autoincrement(self.schema)
            existing_uniques = parse_uniques(self.schema)
        except ParseError as ex:
            raise TransformError(
                f"Could not parse table schema for table {self.name!r}: {ex}"
            ) from ex
        create_table_checks: list[Check] = []
        for check in existing_checks:
            owner = (
                resolve_casing(check.column, existing_columns) if check.column else ""
            )
            # A column-level constraint disappears with the column that owns it.
            if owner and owner in drop:
                continue
            for dropped_column in drop:
                if check_references_identifier(check.check, dropped_column):
                    raise TransformError(
                        f"Cannot drop column {dropped_column!r}: it is used by "
                        f"CHECK constraint {check.name or check.check!r}"
                    )
            create_table_checks.append(
                Check(
                    rewrite_check_expression(check.check, rename),
                    name=check.name,
                    column=rename.get(owner) or owner,
                )
            )

        create_table_uniques: list[Unique] = []
        for unique in existing_uniques:
            columns = tuple(
                UniqueColumn(
                    resolve_casing(column.name, existing_columns),
                    collation=column.collation,
                    order=column.order,
                )
                for column in unique.columns
            )
            if any(column.name in drop for column in columns):
                continue
            owner = (
                resolve_casing(unique.column, existing_columns) if unique.column else ""
            )
            create_table_uniques.append(
                Unique(
                    tuple(
                        UniqueColumn(
                            rename.get(column.name) or column.name,
                            collation=column.collation,
                            order=column.order,
                        )
                        for column in columns
                    ),
                    name=unique.name,
                    column=rename.get(owner) or owner,
                    conflict=unique.conflict,
                )
            )

        create_table_column_comments: dict[str, ColumnComments] = {}
        for column, comments in existing_column_comments.items():
            owner = resolve_casing(column, existing_columns)
            if owner not in drop:
                create_table_column_comments[rename.get(owner) or owner] = comments

        create_table_column_collations: dict[str, str] = {}
        for column, collation in existing_column_collations.items():
            owner = resolve_casing(column, existing_columns)
            if owner not in drop:
                create_table_column_collations[rename.get(owner) or owner] = collation

        create_table_foreign_keys: list[ForeignKeyIndicator] = []

        if foreign_keys is not None:
            if add_foreign_keys is not None:
                raise ValueError(
                    "Cannot specify both foreign_keys and add_foreign_keys"
                )
            if drop_foreign_keys is not None:
                raise ValueError(
                    "Cannot specify both foreign_keys and drop_foreign_keys"
                )
            create_table_foreign_keys.extend(foreign_keys)
        else:
            # Construct foreign_keys from current, plus add_foreign_keys, minus drop_foreign_keys
            # The casing of columns in a foreign key definition can differ
            # from the casing of the columns themselves, so these comparisons
            # are all case-folded
            dropped_columns_folded = {fold_identifier_case(c) for c in drop}
            renamed_columns_folded = {
                fold_identifier_case(k): v for k, v in rename.items()
            }

            def fk_should_be_dropped(fk: ForeignKey) -> bool:
                fk_columns_folded = tuple(fold_identifier_case(c) for c in fk.columns)
                if drop_foreign_keys is not None:
                    for spec in drop_foreign_keys:
                        if isinstance(spec, str):
                            # A column name matches any foreign key it participates in
                            if fold_identifier_case(spec) in fk_columns_folded:
                                return True
                        elif (
                            tuple(fold_identifier_case(s) for s in spec)
                            == fk_columns_folded
                        ):
                            # A tuple/list must match a compound key's columns exactly
                            return True
                # Dropping any of a foreign key's columns drops the whole key
                return any(
                    column in dropped_columns_folded for column in fk_columns_folded
                )

            def fk_with_renamed_columns(fk: ForeignKey) -> ForeignKey:
                columns = tuple(
                    renamed_columns_folded.get(fold_identifier_case(column)) or column
                    for column in fk.columns
                )
                if fk.is_compound:
                    return ForeignKey(
                        self.name,
                        None,
                        fk.other_table,
                        None,
                        columns=columns,
                        other_columns=fk.other_columns,
                        is_compound=True,
                        on_delete=fk.on_delete,
                        on_update=fk.on_update,
                    )
                return ForeignKey(
                    self.name,
                    columns[0],
                    fk.other_table,
                    fk.other_columns[0],
                    on_delete=fk.on_delete,
                    on_update=fk.on_update,
                )

            create_table_foreign_keys = []
            # Copy over old foreign keys, unless we are dropping them
            for fk in self.foreign_keys:
                if not fk_should_be_dropped(fk):
                    create_table_foreign_keys.append(fk_with_renamed_columns(fk))
            # Add new foreign keys
            if add_foreign_keys is not None:
                for fk in self.db.resolve_foreign_keys(self.name, add_foreign_keys):
                    create_table_foreign_keys.append(fk_with_renamed_columns(fk))

        new_table_name = f"{self.name}_new_{tmp_suffix or os.urandom(6).hex()}"
        current_column_pairs = list(self.columns_dict.items())
        new_column_pairs = []
        copy_from_to = {column: column for column, _ in current_column_pairs}
        for name, type_ in current_column_pairs:
            type_ = types.get(name) or type_
            if name in drop:
                del copy_from_to[name]
                continue
            new_name = rename.get(name) or name
            new_column_pairs.append((new_name, type_))
            copy_from_to[name] = new_name

        if existing_autoincrement:
            existing_autoincrement = resolve_casing(
                existing_autoincrement, existing_columns
            )

        if pk is DEFAULT:
            pks_renamed = tuple(
                rename.get(pk_name) or pk_name
                for pk_name in (self.pks if not self.use_rowid else [])
            )
            if len(pks_renamed) == 1:
                pk = pks_renamed[0]
            else:
                pk = pks_renamed

        create_table_autoincrement = None
        if existing_autoincrement and existing_autoincrement not in drop:
            renamed_autoincrement = (
                rename.get(existing_autoincrement) or existing_autoincrement
            )
            single_pk = pk[0] if isinstance(pk, (list, tuple)) and len(pk) == 1 else pk
            new_column_types = dict(new_column_pairs)
            if (
                single_pk == renamed_autoincrement
                and COLUMN_TYPE_MAPPING.get(new_column_types.get(renamed_autoincrement))
                == "INTEGER"
            ):
                create_table_autoincrement = renamed_autoincrement

        autoincrement_sequence = None
        if create_table_autoincrement:
            sequence_row = self.db.execute(
                "SELECT seq FROM sqlite_sequence WHERE name = ?", [self.name]
            ).fetchone()
            if sequence_row is not None:
                autoincrement_sequence = sequence_row[0]

        # not_null may be a set or dict, need to convert to a set
        create_table_not_null = {
            rename.get(c.name) or c.name
            for c in self.columns
            if c.notnull
            if c.name not in drop
        }
        if isinstance(not_null, dict):
            # Remove any columns with a value of False
            for key, value in not_null.items():
                # Column may have been renamed
                key = rename.get(key) or key
                if value:
                    create_table_not_null.add(key)
                else:
                    create_table_not_null.discard(key)
        elif isinstance(not_null, set):
            create_table_not_null.update((rename.get(k) or k) for k in not_null)
        elif not not_null:
            pass
        else:
            raise ValueError(
                f"not_null must be a dict or a set or None, it was {not_null!r}"
            )
        # defaults=
        create_table_defaults = {
            (rename.get(c.name) or c.name): c.default_value
            for c in self.columns
            if c.default_value is not None and c.name not in drop
        }
        if defaults is not None:
            create_table_defaults.update(
                {rename.get(c) or c: v for c, v in defaults.items()}
            )

        if column_order is not None:
            column_order = [rename.get(col) or col for col in column_order]

        create_and_copy = [
            self.db.create_table_sql(
                new_table_name,
                dict(new_column_pairs),
                pk=pk,
                not_null=create_table_not_null,
                defaults=create_table_defaults,
                foreign_keys=create_table_foreign_keys,
                column_order=column_order,
                strict=self.strict if strict is None else strict,
                _checks=create_table_checks,
                _column_comments=create_table_column_comments,
                _autoincrement=create_table_autoincrement,
                _uniques=create_table_uniques,
                _column_collations=create_table_column_collations,
            ).strip()
        ]

        # Columns being changed from TEXT to a numeric type: coerce empty strings to NULL
        _numeric_sql_types = {"INTEGER", "REAL", "FLOAT", "NUMERIC"}
        text_to_numeric_cols = {
            col_name
            for col_name, new_type in types.items()
            if existing_columns.get(col_name) == str
            and COLUMN_TYPE_MAPPING.get(
                new_type,
                new_type.upper() if isinstance(new_type, str) else "",
            )
            in _numeric_sql_types
        }

        # Copy across data, respecting any renamed columns
        new_cols = []
        old_cols = []
        for from_, to_ in copy_from_to.items():
            old_cols.append(from_)
            new_cols.append(to_)
        # Ensure rowid is copied too
        if "rowid" not in new_cols:
            new_cols.insert(0, "rowid")
            old_cols.insert(0, "rowid")

        def _copy_expr(col):
            if col in text_to_numeric_cols:
                return "NULLIF({}, '')".format(quote_identifier(col))
            return quote_identifier(col)

        copy_sql = "INSERT INTO {} ({new_cols})\n   SELECT {old_cols} FROM {};".format(
            quote_identifier(new_table_name),
            quote_identifier(self.name),
            old_cols=", ".join(_copy_expr(col) for col in old_cols),
            new_cols=", ".join(quote_identifier(col) for col in new_cols),
        )
        create_and_copy.append(copy_sql)
        # Capture indexes before the old table is changed. Simple indexes that
        # reference renamed columns are recreated from structured PRAGMA
        # metadata instead of editing their stored CREATE INDEX SQL.
        sqls = []
        index_create_sqls = []
        xindexes_by_name = {index.name: index for index in self.xindexes}
        for index in self.indexes:
            if index.origin == "pk":
                continue
            index_sql = self.db.execute(
                """SELECT sql FROM sqlite_master WHERE type = 'index' AND name = :index_name;""",
                {"index_name": index.name},
            ).fetchall()[0][0]
            if index_sql is None:
                if index.origin == "u":
                    # UNIQUE constraints are reproduced in CREATE TABLE above.
                    continue
                raise TransformError(
                    f"Index '{index.name}' on table '{self.name}' does not have a "
                    "CREATE INDEX statement. You must manually drop this index prior to running this "
                    "transformation and manually recreate the new index after running this transformation."
                )
            dropped_index_column = next(
                (column for column in index.columns if column in drop), None
            )
            renamed_index_column = next(
                (column for column in index.columns if column in rename), None
            )
            if dropped_index_column is not None:
                raise TransformError(
                    f"Index '{index.name}' column '{dropped_index_column}' is not in updated table '{self.name}'. "
                    f"You must manually drop this index prior to running this transformation "
                    f"and manually recreate the new index after running this transformation. "
                    f"The original index sql statement is: `{index_sql}`. No changes have been applied to this table."
                )
            xindex = xindexes_by_name[index.name]
            indexed_columns = sorted(
                (column for column in xindex.columns if column.key),
                key=lambda column: column.seqno,
            )
            if (rename or drop) and (
                index.partial or any(column.name is None for column in indexed_columns)
            ):
                raise TransformError(
                    f"Index '{index.name}' is a partial or expression index, so it "
                    f"cannot be safely recreated while columns are renamed or dropped. "
                    f"You must manually drop this index prior to running this transformation "
                    f"and manually recreate the new index after running this transformation. "
                    f"The original index sql statement is: `{index_sql}`. No changes have been applied to this table."
                )
            if renamed_index_column is not None:
                columns_sql = []
                for column in indexed_columns:
                    assert column.name is not None
                    column_sql = quote_identifier(
                        rename.get(column.name) or column.name
                    )
                    if column.coll and column.coll.upper() != "BINARY":
                        column_sql += f" COLLATE {quote_identifier(column.coll)}"
                    if column.desc:
                        column_sql += " DESC"
                    columns_sql.append(column_sql)
                index_sql = "CREATE {unique}INDEX {index_name} ON {table_name} ({columns})".format(
                    unique="UNIQUE " if index.unique else "",
                    index_name=quote_identifier(index.name),
                    table_name=quote_identifier(self.name),
                    columns=", ".join(columns_sql),
                )
            if renamed_index_column is not None or keep_table:
                sqls.append(f"DROP INDEX IF EXISTS {quote_identifier(index.name)};")
            index_create_sqls.append(index_sql)
        # Drop (or keep) the old table, then rename the new one into place.
        # Since SQLite 3.25 ALTER TABLE ... RENAME TO rewrites references to
        # the renamed table in every view definition, which fails if a view
        # references the table that was just dropped - and with keep_table=
        # would silently repoint views at the backup table. These renames are
        # an implementation detail of transform(), so use legacy_alter_table
        # to leave view definitions untouched, restoring the connection's
        # current value afterwards.
        legacy_alter_table_row = self.db.execute("PRAGMA legacy_alter_table").fetchone()
        legacy_alter_table_was_on = bool(
            legacy_alter_table_row and legacy_alter_table_row[0]
        )
        if keep_table:
            sqls.append("PRAGMA legacy_alter_table=ON;")
            sqls.append(
                f"ALTER TABLE {quote_identifier(self.name)} RENAME TO {quote_identifier(keep_table)};"
            )
        else:
            sqls.append(f"DROP TABLE {quote_identifier(self.name)};")
            sqls.append("PRAGMA legacy_alter_table=ON;")
        sqls.append(
            f"ALTER TABLE {quote_identifier(new_table_name)} RENAME TO {quote_identifier(self.name)};"
        )
        sqls.append(
            "PRAGMA legacy_alter_table={};".format(
                "ON" if legacy_alter_table_was_on else "OFF"
            )
        )
        if autoincrement_sequence is not None:
            table_name_literal = self.db.quote(self.name)
            sqls.extend(
                (
                    "UPDATE sqlite_sequence SET seq = MAX(seq, {sequence}) "
                    "WHERE name = {table_name};".format(
                        sequence=autoincrement_sequence,
                        table_name=table_name_literal,
                    ),
                    "INSERT INTO sqlite_sequence (name, seq) "
                    "SELECT {table_name}, {sequence} WHERE NOT EXISTS "
                    "(SELECT 1 FROM sqlite_sequence WHERE name = {table_name});".format(
                        sequence=autoincrement_sequence,
                        table_name=table_name_literal,
                    ),
                )
            )
        # Re-add existing indexes
        sqls.extend(index_create_sqls)
        return new_table_name, create_and_copy, sqls

    def extract(
        self,
        columns: str | Iterable[str],
        table: str | None = None,
        fk_column: str | None = None,
        rename: dict[str, str] | None = None,
        *,
        before_swap: Callable[[str, str], None] | None = None,
    ) -> "Table":
        """
        Extract specified columns into a separate table.

        See :ref:`python_api_extract` for details.

        :param columns: Single column or list of columns that should be extracted
        :param table: Name of table in which the new records should be created
        :param fk_column: Name of the foreign key column to populate in the original table
        :param rename: Dictionary of columns that should be renamed when populating the new table
        :param before_swap: Called with the original and replacement table names once the lookup table is ready. Raise to roll back the extraction.
        """
        rename = rename or {}
        if isinstance(columns, str):
            columns = [columns]
        columns = [resolve_casing(c, self.columns_dict) for c in columns]
        rename = {resolve_casing(k, self.columns_dict): v for k, v in rename.items()}
        if not set(columns).issubset(self.columns_dict.keys()):
            raise InvalidColumns(
                f"Invalid columns {columns} for table with columns {list(self.columns_dict.keys())}"
            )
        with self.db.atomic():
            table = table or "_".join(columns)
            lookup_table = self.db.table(table)
            fk_column = fk_column or f"{table}_id"
            retained_columns = self.columns_dict.keys() - set(columns)
            if resolve_casing(fk_column, retained_columns) in retained_columns:
                raise AlterError(f"Column {fk_column} already exists in {self.name}")
            magic_lookup_column = f"{fk_column}_{os.urandom(6).hex()}"

            # Populate the lookup table with all of the extracted unique values
            lookup_columns_definition = {
                (rename.get(col) or col): typ
                for col, typ in self.columns_dict.items()
                if col in columns
            }
            if lookup_table.exists():
                if (
                    self.strict
                    and ANY in lookup_columns_definition.values()
                    and not lookup_table.strict
                ):
                    raise InvalidColumns(
                        f"Lookup table {table} already exists but is not STRICT, "
                        "so it cannot preserve ANY column values"
                    )
                if not set(lookup_columns_definition.items()).issubset(
                    lookup_table.columns_dict.items()
                ):
                    raise InvalidColumns(
                        f"Lookup table {table} already exists but does not have columns {lookup_columns_definition}"
                    )
            else:
                lookup_table.create(
                    {
                        "id": int,
                        **lookup_columns_definition,
                    },
                    pk="id",
                    strict=self.strict,
                )
            lookup_columns = [(rename.get(col) or col) for col in columns]
            lookup_table.create_index(lookup_columns, unique=True, if_not_exists=True)
            # Rows where every extracted column is null are left alone - they
            # get a null foreign key and no lookup table record, see #186
            all_columns_are_null = " AND ".join(
                f"{quote_identifier(c)} IS NULL" for c in columns
            )
            # INSERT OR IGNORE dedupes against the unique index, but unique
            # indexes treat NULLs as distinct - the NOT EXISTS guard uses IS
            # comparison so NULL-containing rows match existing lookup rows
            # instead of being inserted again
            already_in_lookup = " AND ".join(
                f"{quote_identifier(table)}.{quote_identifier(rename.get(column) or column)} IS {quote_identifier(self.name)}.{quote_identifier(column)}"
                for column in columns
            )
            self.db.execute(
                "INSERT OR IGNORE INTO {} ({lookup_columns}) SELECT DISTINCT {table_cols} FROM {} "
                "WHERE NOT ({all_null}) AND NOT EXISTS (SELECT 1 FROM {lookup} WHERE {already_in_lookup})".format(
                    quote_identifier(table),
                    quote_identifier(self.name),
                    lookup_columns=", ".join(
                        quote_identifier(c) for c in lookup_columns
                    ),
                    table_cols=", ".join(quote_identifier(c) for c in columns),
                    all_null=all_columns_are_null,
                    lookup=quote_identifier(table),
                    already_in_lookup=already_in_lookup,
                )
            )

            # Now add the new fk_column
            self.add_column(magic_lookup_column, int)

            # And populate it
            self.db.execute(
                "UPDATE {} SET {} = (SELECT id FROM {} WHERE {where}) WHERE NOT ({all_null})".format(
                    quote_identifier(self.name),
                    quote_identifier(magic_lookup_column),
                    quote_identifier(table),
                    where=" AND ".join(
                        f"{quote_identifier(self.name)}."
                        f"{quote_identifier(column)} IS "
                        f"{quote_identifier(table)}."
                        f"{quote_identifier(rename.get(column) or column)}"
                        for column in columns
                    ),
                    all_null=all_columns_are_null,
                )
            )
            # Figure out the right column order
            column_order = []
            for c in self.columns:
                if c.name in columns and magic_lookup_column not in column_order:
                    column_order.append(magic_lookup_column)
                elif c.name == magic_lookup_column:
                    continue
                else:
                    column_order.append(c.name)

            # Add the foreign key in the same transform so before_swap sees
            # the final replacement and we only copy the source table once.
            self.transform(
                drop=set(columns),
                rename={magic_lookup_column: fk_column},
                column_order=column_order,
                add_foreign_keys=[(magic_lookup_column, table, "id")],
                before_swap=before_swap,
            )
        return self

    def create_index(
        self,
        columns: Iterable[str | DescIndex],
        index_name: str | None = None,
        unique: bool = False,
        if_not_exists: bool = False,
        find_unique_name: bool = False,
        analyze: bool = False,
    ):
        """
        Create an index on this table.

        :param columns: A single columns or list of columns to index. These can be strings or,
          to create an index using the column in descending order, ``db.DescIndex(column_name)`` objects.
        :param index_name: The name to use for the new index. Defaults to the column names joined on ``_``.
        :param unique: Should the index be marked as unique, forcing unique values?
        :param if_not_exists: Only create the index if one with that name does not already exist.
        :param find_unique_name: If ``index_name`` is not provided and the automatically derived name
          already exists, keep incrementing a suffix number to find an available name.
        :param analyze: Run ``ANALYZE`` against this index after creating it.

        See :ref:`python_api_create_index`.
        """
        if index_name is None:
            index_name = "idx_{}_{}".format(
                self.name.replace(" ", "_"), "_".join(columns)
            )
        columns_sql = []
        for column in columns:
            if isinstance(column, DescIndex):
                columns_sql.append(f"{quote_identifier(column)} desc")
            else:
                columns_sql.append(quote_identifier(column))

        suffix = None
        created_index_name = None
        while True:
            created_index_name = f"{index_name}_{suffix}" if suffix else index_name
            sql = (
                textwrap.dedent("""
                CREATE {unique}INDEX {if_not_exists}{index_name}
                    ON {table_name} ({columns});
            """)
                .strip()
                .format(
                    index_name=quote_identifier(created_index_name),
                    table_name=quote_identifier(self.name),
                    columns=", ".join(columns_sql),
                    unique="UNIQUE " if unique else "",
                    if_not_exists="IF NOT EXISTS " if if_not_exists else "",
                )
            )
            try:
                self.db.execute(sql)
                break
            except OperationalError as e:
                # find_unique_name=True - try again if 'index ... already exists'
                arg = e.args[0]
                if (
                    find_unique_name
                    and arg.startswith("index ")
                    and arg.endswith(" already exists")
                ):
                    if suffix is None:
                        suffix = 2
                    else:
                        suffix += 1
                    continue
                else:
                    raise
        if analyze:
            self.db.analyze(created_index_name)
        return self

    def drop_index(self, index_name: str, ignore: bool = False):
        """
        Drop an index on this table.

        :param index_name: Name of the index to drop
        :param ignore: Set to ``True`` to ignore the error if the index does not exist
        """
        if index_name not in {index.name for index in self.indexes}:
            if ignore:
                return self
            raise OperationalError(f"No index named {index_name} on table {self.name}")
        self.db.execute(f"DROP INDEX {quote_identifier(index_name)}")
        return self

    def add_column(
        self,
        col_name: str,
        col_type: Any | None = None,
        fk: str | None = None,
        fk_col: str | None = None,
        not_null_default: Any | None = None,
    ):
        """
        Add a column to this table. See :ref:`python_api_add_column`.

        :param col_name: Name of the new column
        :param col_type: Column type - a Python type such as ``str`` or a SQLite type string such as ``"BLOB"``
        :param fk: Name of a table that this column should be a foreign key reference to
        :param fk_col: Column in the foreign key table that this should reference
        :param not_null_default: Set this column to ``not null`` and give it this default value
        """
        fk_col_type = None
        if fk is not None:
            # fk must be a valid table
            if fk not in self.db.table_names():
                raise AlterError(f"table '{fk}' does not exist")
            # if fk_col specified, must be a valid column
            if fk_col is not None:
                fk_col = resolve_casing(fk_col, self.db[fk].columns_dict)
                if fk_col not in self.db[fk].columns_dict:
                    raise AlterError(f"table '{fk}' has no column {fk_col}")
            else:
                # automatically set fk_col to first primary_key of fk table
                pks = sorted(
                    (c for c in self.db[fk].columns if c.is_pk),
                    key=lambda c: c.is_pk,
                )
                if pks:
                    fk_col = pks[0].name
                    fk_col_type = pks[0].type
                else:
                    fk_col = "rowid"
                    fk_col_type = "INTEGER"
        if col_type is None:
            col_type = str
        not_null_sql = None
        if not_null_default is not None:
            not_null_sql = (
                f"NOT NULL DEFAULT {self.db.quote_default_value(not_null_default)}"
            )
        sql = "ALTER TABLE {} ADD COLUMN {} {col_type}{not_null_default};".format(
            quote_identifier(self.name),
            quote_identifier(col_name),
            col_type=fk_col_type or COLUMN_TYPE_MAPPING[col_type],
            not_null_default=(" " + not_null_sql) if not_null_sql else "",
        )
        self.db.execute(sql)
        if fk is not None:
            self.add_foreign_key(col_name, fk, fk_col)
        return self

    def drop(self, ignore: bool = False) -> None:
        """
        Drop this table.

        :param ignore: Set to ``True`` to ignore the error if the table does not exist
        """
        try:
            self.db.execute(f"DROP TABLE {quote_identifier(self.name)}")
        except sqlite3.OperationalError:
            if not ignore:
                raise

    def guess_foreign_table(self, column: str) -> str:
        """
        For a given column, suggest another table that might be referenced by this
        column should it be used as a foreign key.

        For example, a column called ``tag_id`` or ``tag`` or ``tags`` might suggest
        a ``tag`` table, if one exists.

        If no candidates can be found, raises a ``NoObviousTable`` exception.

        :param column: Name of column
        """
        column = column.lower()
        possibilities = [column]
        if column.endswith("_id"):
            column_without_id = column[:-3]
            possibilities.append(column_without_id)
            if not column_without_id.endswith("s"):
                possibilities.append(column_without_id + "s")
        elif not column.endswith("s"):
            possibilities.append(column + "s")
        existing_tables = {t.lower(): t for t in self.db.table_names()}
        for table in possibilities:
            if table in existing_tables:
                return existing_tables[table]
        # If we get here there's no obvious candidate - raise an error
        raise NoObviousTable(
            f"No obvious foreign key table for column '{column}' - tried {possibilities!r}"
        )

    def guess_foreign_column(self, other_table: str) -> str:
        pks = [c for c in self.db[other_table].columns if c.is_pk]
        if len(pks) != 1:
            raise BadPrimaryKey(
                f"Could not detect single primary key for table '{other_table}'"
            )
        else:
            return pks[0].name

    def add_foreign_key(
        self,
        column: ForeignKeyColumns,
        other_table: str | None = None,
        other_column: ForeignKeyColumns | None = None,
        ignore: bool = False,
        on_delete: str = "NO ACTION",
        on_update: str = "NO ACTION",
    ):
        """
        Alter the schema to mark the specified column as a foreign key to another table.

        :param column: The column to mark as a foreign key - use a tuple of columns
          for a compound foreign key.
        :param other_table: The table it refers to - if omitted, will be guessed based on the column name.
        :param other_column: The column on the other table it - if omitted, will be guessed.
          Use a tuple of columns for a compound foreign key.
        :param ignore: Set this to ``True`` to ignore an existing foreign key - otherwise a ``AlterError`` will be raised.
        :param on_delete: ``ON DELETE`` action for the foreign key, e.g. ``"CASCADE"``
          or ``"SET NULL"``.
        :param on_update: ``ON UPDATE`` action for the foreign key.
        """
        columns = (column,) if isinstance(column, str) else tuple(column)
        if not columns:
            raise ValueError("column must contain at least one column name")
        columns = tuple(resolve_casing(c, self.columns_dict) for c in columns)
        assert columns
        # Ensure columns exist
        for col in columns:
            if col not in self.columns_dict:
                raise AlterError(f"No such column: {col}")
        # If other_table is not specified, attempt to guess it from the column
        if other_table is None:
            if len(columns) > 1:
                raise ValueError(
                    "other_table must be specified for a compound foreign key"
                )
            other_table = self.guess_foreign_table(next(iter(columns)))
        # If other_column is not specified, detect the primary key on other_table
        if other_column is None:
            if len(columns) > 1:
                other_columns = tuple(self.db.table(other_table).pks)
            else:
                other_columns = (self.guess_foreign_column(other_table),)
        elif isinstance(other_column, str):
            other_columns = (other_column,)
        else:
            other_columns = tuple(other_column)
        other_columns = tuple(
            resolve_casing(c, self.db[other_table].columns_dict) for c in other_columns
        )
        if len(columns) != len(other_columns):
            raise ValueError(
                "Compound foreign key must have the same number of columns "
                "on both sides"
            )

        # Soundness check that the other columns exist
        for other_col in other_columns:
            if (
                not [c for c in self.db[other_table].columns if c.name == other_col]
                and other_col != "rowid"
            ):
                raise AlterError(f"No such column: {other_table}.{other_col}")
        # Check we do not already have an existing foreign key
        if any(
            fk
            for fk in self.foreign_keys
            if tuple(fold_identifier_case(c) for c in fk.columns)
            == tuple(fold_identifier_case(c) for c in columns)
            and fold_identifier_case(fk.other_table)
            == fold_identifier_case(other_table)
            and tuple(fold_identifier_case(c) for c in fk.other_columns)
            == tuple(fold_identifier_case(c) for c in other_columns)
        ):
            if ignore:
                return self
            else:
                raise AlterError(
                    "Foreign key already exists for {} => {}.{}".format(
                        ", ".join(columns), other_table, ", ".join(other_columns)
                    )
                )
        if len(columns) == 1:
            fk_object = ForeignKey(
                self.name,
                columns[0],
                other_table,
                other_columns[0],
                on_delete=on_delete,
                on_update=on_update,
            )
        else:
            fk_object = ForeignKey(
                self.name,
                None,
                other_table,
                None,
                columns=columns,
                other_columns=other_columns,
                is_compound=True,
                on_delete=on_delete,
                on_update=on_update,
            )
        self.db.add_foreign_keys([fk_object])
        return self

    def enable_counts(self) -> None:
        """
        Set up triggers to update a cache of the count of rows in this table.

        See :ref:`python_api_cached_table_counts` for details.
        """
        sql = (
            textwrap.dedent("""
        {create_counts_table}
        CREATE TRIGGER IF NOT EXISTS {trigger_insert} AFTER INSERT ON {table}
        BEGIN
            INSERT OR REPLACE INTO {counts_table}
            VALUES (
                {table_quoted},
                COALESCE(
                    (SELECT count FROM {counts_table} WHERE "table" = {table_quoted}),
                0
                ) + 1
            );
        END;
        CREATE TRIGGER IF NOT EXISTS {trigger_delete} AFTER DELETE ON {table}
        BEGIN
            INSERT OR REPLACE INTO {counts_table}
            VALUES (
                {table_quoted},
                COALESCE(
                    (SELECT count FROM {counts_table} WHERE "table" = {table_quoted}),
                0
                ) - 1
            );
        END;
        INSERT OR REPLACE INTO _counts VALUES ({table_quoted}, (select count(*) from {table}));
        """)
            .strip()
            .format(
                create_counts_table=_COUNTS_TABLE_CREATE_SQL.format(
                    self.db._counts_table_name
                ),
                counts_table=quote_identifier(self.db._counts_table_name),
                table=quote_identifier(self.name),
                table_quoted=self.db.quote(self.name),
                trigger_insert=quote_identifier(
                    self.name + self.db._counts_table_name + "_insert"
                ),
                trigger_delete=quote_identifier(
                    self.name + self.db._counts_table_name + "_delete"
                ),
            )
        )
        with self.db.atomic():
            self.db._executescript(sql)
        self.db.use_counts_table = True

    @property
    def has_counts_triggers(self) -> bool:
        "Does this table have triggers setup to update cached counts?"
        trigger_names = {
            f"{self.name}{self.db._counts_table_name}_{suffix}"
            for suffix in ["insert", "delete"]
        }
        return trigger_names.issubset(self.triggers_dict.keys())

    def enable_fts(
        self,
        columns: Iterable[str],
        fts_version: str = "FTS5",
        create_triggers: bool = False,
        tokenize: str | None = None,
        replace: bool = False,
    ):
        """
        Enable SQLite full-text search against the specified columns.

        See :ref:`python_api_fts` for more details.

        :param columns: List of column names to include in the search index.
        :param fts_version: FTS version to use - defaults to ``FTS5`` but you may want ``FTS4`` for older SQLite versions.
        :param create_triggers: Should triggers be created to keep the search index up-to-date? Defaults to ``False``.
        :param tokenize: Custom SQLite tokenizer to use, for example ``"porter"`` to enable Porter stemming.
        :param replace: Should any existing FTS index for this table be replaced by the new one?
        """
        # columns is used several times below, so a one-shot iterator
        # would be exhausted after the CREATE VIRTUAL TABLE statement
        columns = list(columns)
        create_fts_sql = (
            textwrap.dedent("""
            CREATE VIRTUAL TABLE {table_fts} USING {fts_version} (
                {columns},{tokenize}
                content={table}
            )
        """)
            .strip()
            .format(
                table=quote_identifier(self.name),
                table_fts=quote_identifier(self.name + "_fts"),
                columns=", ".join(quote_identifier(c) for c in columns),
                fts_version=fts_version,
                tokenize=(
                    f"\n    tokenize={self.db.quote(tokenize)}," if tokenize else ""
                ),
            )
        )
        should_recreate = False
        if replace and self.db[f"{self.name}_fts"].exists():
            # Does the table need to be recreated?
            fts_schema = self.db[f"{self.name}_fts"].schema
            if fts_schema != create_fts_sql:
                should_recreate = True
            trigger_suffixes = ["_ai", "_ad", "_au"]
            if fts_version.upper() == "FTS4":
                trigger_suffixes.append("_bu")
            expected_triggers = {self.name + suffix for suffix in trigger_suffixes}
            known_triggers = {
                self.name + suffix for suffix in ("_ai", "_ad", "_au", "_bu")
            }
            existing_triggers = {t.name for t in self.triggers}
            has_triggers = existing_triggers.issuperset(expected_triggers)
            if (create_triggers and not has_triggers) or (
                not create_triggers and bool(existing_triggers & known_triggers)
            ):
                should_recreate = True
            if not should_recreate:
                # Table with correct configuration already exists
                return self

        if should_recreate:
            self.disable_fts()

        self.db.executescript(create_fts_sql)
        self.populate_fts(columns)

        if create_triggers:
            old_cols = ", ".join(f"old.{quote_identifier(c)}" for c in columns)
            new_cols = ", ".join(f"new.{quote_identifier(c)}" for c in columns)
            columns_quoted = ", ".join(quote_identifier(c) for c in columns)
            table = quote_identifier(self.name)
            table_fts = quote_identifier(self.name + "_fts")
            if fts_version.upper() == "FTS4":
                # FTS4 reads old values from the content table while deleting
                # index entries, so this must run before the content changes.
                triggers = (
                    textwrap.dedent("""
                    CREATE TRIGGER {table_ai} AFTER INSERT ON {table} BEGIN
                      INSERT INTO {table_fts} (rowid, {columns}) VALUES (new.rowid, {new_cols});
                    END;
                    CREATE TRIGGER {table_ad} BEFORE DELETE ON {table} BEGIN
                      DELETE FROM {table_fts} WHERE rowid = old.rowid;
                    END;
                    CREATE TRIGGER {table_bu} BEFORE UPDATE ON {table} BEGIN
                      DELETE FROM {table_fts} WHERE rowid = old.rowid;
                    END;
                    CREATE TRIGGER {table_au} AFTER UPDATE ON {table} BEGIN
                      INSERT INTO {table_fts} (rowid, {columns}) VALUES (new.rowid, {new_cols});
                    END;
                """)
                    .strip()
                    .format(
                        table=table,
                        table_fts=table_fts,
                        table_ai=quote_identifier(self.name + "_ai"),
                        table_ad=quote_identifier(self.name + "_ad"),
                        table_bu=quote_identifier(self.name + "_bu"),
                        table_au=quote_identifier(self.name + "_au"),
                        columns=columns_quoted,
                        new_cols=new_cols,
                    )
                )
            else:
                triggers = (
                    textwrap.dedent("""
                    CREATE TRIGGER {table_ai} AFTER INSERT ON {table} BEGIN
                      INSERT INTO {table_fts} (rowid, {columns}) VALUES (new.rowid, {new_cols});
                    END;
                    CREATE TRIGGER {table_ad} AFTER DELETE ON {table} BEGIN
                      INSERT INTO {table_fts} ({table_fts}, rowid, {columns}) VALUES('delete', old.rowid, {old_cols});
                    END;
                    CREATE TRIGGER {table_au} AFTER UPDATE ON {table} BEGIN
                      INSERT INTO {table_fts} ({table_fts}, rowid, {columns}) VALUES('delete', old.rowid, {old_cols});
                      INSERT INTO {table_fts} (rowid, {columns}) VALUES (new.rowid, {new_cols});
                    END;
                """)
                    .strip()
                    .format(
                        table=table,
                        table_fts=table_fts,
                        table_ai=quote_identifier(self.name + "_ai"),
                        table_ad=quote_identifier(self.name + "_ad"),
                        table_au=quote_identifier(self.name + "_au"),
                        columns=columns_quoted,
                        old_cols=old_cols,
                        new_cols=new_cols,
                    )
                )
            self.db.executescript(triggers)
        return self

    def populate_fts(self, columns: Iterable[str]) -> "Table":
        """
        Update the associated SQLite full-text search index with the latest data from the
        table for the specified columns.

        :param columns: Columns to populate the data for
        """
        columns_quoted = ", ".join(quote_identifier(c) for c in columns)
        sql = (
            textwrap.dedent("""
            INSERT INTO {table_fts} (rowid, {columns})
                SELECT rowid, {columns} FROM {table};
        """)
            .strip()
            .format(
                table=quote_identifier(self.name),
                table_fts=quote_identifier(self.name + "_fts"),
                columns=columns_quoted,
            )
        )
        self.db.executescript(sql)
        return self

    def disable_fts(self) -> "Table":
        "Remove any full-text search index and related triggers configured for this table."
        fts_table = self.detect_fts()
        if fts_table is None:
            return self
        self.db[fts_table].drop()
        # Now delete the triggers that related to that table
        sql = textwrap.dedent("""
            SELECT name FROM sqlite_master
                WHERE type = 'trigger'
                AND (
                    instr(lower(sql), lower(:insert_quoted)) > 0
                    OR instr(lower(sql), lower(:insert_bracket)) > 0
                    OR instr(lower(sql), lower(:delete_quoted)) > 0
                    OR instr(lower(sql), lower(:delete_bracket)) > 0
                )
        """).strip()
        quoted = quote_identifier(fts_table)
        bracketed = f"[{fts_table}]"
        patterns = {
            "insert_quoted": f" INSERT INTO {quoted}",
            "insert_bracket": f" INSERT INTO {bracketed}",
            "delete_quoted": f" DELETE FROM {quoted}",
            "delete_bracket": f" DELETE FROM {bracketed}",
        }
        trigger_names = []
        for row in self.db.execute(sql, patterns).fetchall():
            trigger_names.append(row[0])
        with self.db.atomic():
            for trigger_name in trigger_names:
                self.db.execute(
                    f"DROP TRIGGER IF EXISTS {quote_identifier(trigger_name)}"
                )
        return self

    def rebuild_fts(self) -> "Table":
        "Run the ``rebuild`` operation against the associated full-text search index table."
        fts_table = self.detect_fts()
        if fts_table is None:
            # Assume this is itself an FTS table
            fts_table = self.name
        with self.db.atomic():
            self.db.execute(
                "INSERT INTO {table}({table}) VALUES('rebuild');".format(
                    table=quote_identifier(fts_table)
                )
            )
        return self

    def detect_fts(self) -> str | None:
        "Detect if table has a corresponding FTS virtual table and return it"
        sql = textwrap.dedent("""
            SELECT name FROM sqlite_master
                WHERE rootpage = 0
                AND (
                    sql LIKE :like ESCAPE '\\'
                    OR (
                        sql LIKE :like2 ESCAPE '\\'
                        AND sql NOT LIKE :not_like2 ESCAPE '\\'
                    )
                    OR (
                        tbl_name = :table
                        AND sql LIKE '%VIRTUAL TABLE%USING FTS%'
                    )
                )
        """).strip()
        escaped_name = (
            self.name.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        )
        # A quote followed by another quote is escaped, not the end of the name.
        quoted_name = quote_identifier(escaped_name)
        args = {
            "like": f"%VIRTUAL TABLE%USING FTS%content=[{escaped_name}]%",
            "like2": f"%VIRTUAL TABLE%USING FTS%content={quoted_name}%",
            "not_like2": f'%VIRTUAL TABLE%USING FTS%content={quoted_name}"%',
            "table": self.name,
        }
        rows = self.db.execute(sql, args).fetchall()
        if len(rows) == 0:
            return None
        else:
            return rows[0][0]

    def optimize(self) -> "Table":
        "Run the ``optimize`` operation against the associated full-text search index table."
        fts_table = self.detect_fts()
        if fts_table is not None:
            with self.db.atomic():
                self.db.execute("""
                    INSERT INTO {table} ({table}) VALUES ("optimize");
                """.strip().format(table=quote_identifier(fts_table)))
        return self

    def search_sql(
        self,
        columns: Iterable[str] | None = None,
        order_by: str | None = None,
        limit: int | None = None,
        offset: int | None = None,
        where: str | None = None,
        include_rank: bool = False,
    ) -> str:
        """ "
        Return SQL string that can be used to execute searches against this table.

        :param columns: Columns to search against
        :param order_by: Column or SQL expression to sort by
        :param limit: SQL limit
        :param offset: SQL offset
        :param where: Extra SQL fragment for the WHERE clause
        :param include_rank: Select the search rank column in the final query
        """
        # Pick names for table and rank column that don't clash
        original = "original_" if self.name == "original" else "original"
        original_quoted = quote_identifier(original)
        columns_sql = "*"
        columns_with_prefix_sql = f"{original_quoted}.*"
        columns = list(columns) if columns is not None else None
        if columns:
            columns_sql = ",\n        ".join(quote_identifier(c) for c in columns)
            columns_with_prefix_sql = ",\n    ".join(
                f"{original_quoted}.{quote_identifier(c)}" for c in columns
            )
        fts_table = self.detect_fts()
        if not fts_table:
            raise ValueError(
                f"Full-text search is not configured for table '{self.name}'"
            )
        fts_table_quoted = quote_identifier(fts_table)
        virtual_table_using = self.db.table(fts_table).virtual_table_using
        sql = textwrap.dedent("""
        with {original} as (
            select
                rowid,
                {columns}
            from {dbtable}{where_clause}
        )
        select
            {columns_with_prefix}
        from
            {original}
            join {fts_table} on {original}.rowid = {fts_table}.rowid
        where
            {fts_table} match :query
        order by
            {order_by}
        {limit_offset}
        """).strip()
        if virtual_table_using == "FTS5":
            rank_implementation = f"{fts_table_quoted}.rank"
            if (
                not order_by
                and sqlite3.sqlite_version_info < (3, 30, 0)
                and not fts_table.isidentifier()
            ):
                # Older FTS5 builds its ORDER BY rank query with an unquoted
                # table name. Unary + lets SQLite sort the same ranks instead.
                order_by = f"+{rank_implementation}"
        else:
            self.db.register_fts4_bm25()
            rank_implementation = f"rank_bm25(matchinfo({fts_table_quoted}, 'pcnalx'))"
        if include_rank:
            columns_with_prefix_sql += ",\n    " + rank_implementation + " rank"
        limit_offset = ""
        if limit is not None:
            limit_offset += f" limit {limit}"
        if offset is not None:
            if limit is None:
                limit_offset += " limit -1"
            limit_offset += f" offset {offset}"
        return sql.format(
            dbtable=quote_identifier(self.name),
            where_clause=f"\n    where {where}" if where else "",
            original=original_quoted,
            columns=columns_sql,
            columns_with_prefix=columns_with_prefix_sql,
            fts_table=fts_table_quoted,
            order_by=order_by or rank_implementation,
            limit_offset=limit_offset.strip(),
        ).strip()

    def search(
        self,
        q: str,
        order_by: str | None = None,
        columns: Iterable[str] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        where: str | None = None,
        where_args: Iterable | dict | None = None,
        include_rank: bool = False,
        quote: bool = False,
    ) -> Generator[dict, None, None]:
        """
        Execute a search against this table using SQLite full-text search, returning a sequence of
        dictionaries for each row.

        :param q: Terms to search for
        :param order_by: Defaults to order by rank, or specify a column here.
        :param columns: List of columns to return, defaults to all columns.
        :param limit: Optional integer limit for returned rows.
        :param offset: Optional integer SQL offset.
        :param where: Extra SQL fragment for the WHERE clause
        :param where_args: Arguments to use for :param placeholders in the extra WHERE clause
        :param include_rank: Select the search rank column in the final query
        :param quote: Apply quoting to disable any special characters in the search query

        See :ref:`python_api_fts_search`.
        """
        args = {"query": self.db.quote_fts(q) if quote else q}
        if where_args and "query" in where_args:
            raise ValueError(
                "'query' is a reserved key and cannot be passed to where_args for .search()"
            )
        if where_args:
            args.update(where_args)

        cursor = self.db.execute(
            self.search_sql(
                order_by=order_by,
                columns=columns,
                limit=limit,
                offset=offset,
                where=where,
                include_rank=include_rank,
            ),
            args,
        )
        columns = dedupe_keys(c[0] for c in cursor.description)
        for row in cursor:
            yield dict(zip(columns, row))

    def value_or_default(self, key: str, value: T | Default) -> T:
        if value is DEFAULT:
            return cast(T, self._defaults[key])
        return cast(T, value)

    def delete(self, pk_values: list | tuple | str | float) -> "Table":
        """
        Delete row matching the specified primary key.

        :param pk_values: A single value, or a tuple of values for tables that have a compound primary key
        """
        if not isinstance(pk_values, (list, tuple)):
            pk_values = [pk_values]
        self.get(pk_values)
        wheres = [f"{quote_identifier(pk_name)} = ?" for pk_name in self.pks]
        sql = "delete from {} where {wheres}".format(
            quote_identifier(self.name), wheres=" and ".join(wheres)
        )
        with self.db.atomic():
            self.db.execute(sql, pk_values)
        return self

    def delete_where(
        self,
        where: str | None = None,
        where_args: Sequence | dict[str, Any] | None = None,
        analyze: bool = False,
    ) -> "Table":
        """
        Delete rows matching the specified where clause, or delete all rows in the table.

        See :ref:`python_api_delete_where`.

        :param where: SQL where fragment to use, for example ``id > ?``
        :param where_args: Parameters to use with that fragment - an iterable for ``id > ?``
          parameters, or a dictionary for ``id > :id``
        :param analyze: Set to ``True`` to run ``ANALYZE`` after the rows have been deleted.
        """
        if not self.exists():
            return self
        sql = f"delete from {quote_identifier(self.name)}"
        if where is not None:
            sql += " where " + where
        with self.db.atomic():
            self.db.execute(sql, where_args or [])
        if analyze:
            self.analyze()
        return self

    def update(
        self,
        pk_values: list | tuple | str | float,
        updates: dict | None = None,
        alter: bool = False,
        conversions: dict | None = None,
    ) -> "Table":
        """
        Execute a SQL ``UPDATE`` against the specified row.

        See :ref:`python_api_update`.

        :param pk_values: The primary key of an individual record - can be a tuple if the
          table has a compound primary key.
        :param updates: A dictionary mapping columns to their updated values.
        :param alter: Set to ``True`` to add any missing columns.
        :param conversions: Optional dictionary of SQL functions to apply during the update, for example
          ``{"mycolumn": "upper(?)"}``.
        """
        updates = updates or {}
        conversions = conversions or {}
        if not isinstance(pk_values, (list, tuple)):
            pk_values = [pk_values]
        # Soundness check that the record exists (raises error if not):
        self.get(pk_values)
        if not updates:
            return self
        args = []
        sets = []
        wheres = []
        pks = self.pks
        for key, value in updates.items():
            sets.append(
                "{} = {}".format(quote_identifier(key), conversions.get(key, "?"))
            )
            args.append(jsonify_if_needed(value))
        wheres = [f"{quote_identifier(pk_name)} = ?" for pk_name in pks]
        args.extend(pk_values)
        sql = "update {} set {sets} where {wheres}".format(
            quote_identifier(self.name),
            sets=", ".join(sets),
            wheres=" and ".join(wheres),
        )
        with self.db.atomic():
            try:
                rowcount = self.db.execute(sql, args).rowcount
            except OperationalError as e:
                if alter and (" column" in e.args[0]):
                    # Attempt to add any missing columns, then try again
                    self.add_missing_columns([updates])
                    rowcount = self.db.execute(sql, args).rowcount
                else:
                    raise

            # TODO: Test this works (rolls back) - use better exception:
            assert rowcount == 1
        self.last_pk = pk_values[0] if len(pks) == 1 else pk_values
        return self

    def convert(
        self,
        columns: str | list[str],
        fn: Callable,
        output: str | None = None,
        output_type: Any | None = None,
        drop: bool = False,
        multi: bool = False,
        where: str | None = None,
        where_args: Sequence | dict[str, Any] | None = None,
        show_progress: bool = False,
    ) -> "Table":
        """
        Apply conversion function ``fn`` to every value in the specified columns.

        :param columns: A single column or list of string column names to convert.
        :param fn: A callable that takes a single argument, ``value``, and returns it converted.
        :param output: Optional string column name to write the results to (defaults to the input column).
        :param output_type: If the output column needs to be created, this is the type that will be used
          for the new column.
        :param drop: Should the original column be dropped once the conversion is complete?
        :param multi: If ``True`` the return value of ``fn(value)`` will be expected to be a
          dictionary, and new columns will be created for each key of that dictionary.
        :param where: SQL fragment to use as a ``WHERE`` clause to limit the rows to which the conversion
          is applied, for example ``age > ?`` or ``age > :age``.
        :param where_args: List of arguments (if using ``?``) or a dictionary (if using ``:age``).
        :param show_progress: Should a progress bar be displayed?

        See :ref:`python_api_convert`.
        """
        if isinstance(columns, str):
            columns = [columns]
        columns = [resolve_casing(c, self.columns_dict) for c in columns]

        if multi:
            return self._convert_multi(
                columns[0],
                fn,
                drop=drop,
                where=where,
                where_args=where_args,
                show_progress=show_progress,
            )

        if output is not None:
            if len(columns) != 1:
                raise ValueError("output= can only be used with a single column")
            output = resolve_casing(output, self.columns_dict)
            if output not in self.columns_dict:
                self.add_column(output, output_type or "text")

        todo_count = self.count_where(where, where_args) * len(columns)
        with progressbar(length=todo_count, silent=not show_progress) as bar:

            def convert_value(v):
                bar.update(1)
                return jsonify_if_needed(fn(v))

            fn_name = getattr(fn, "__name__", "fn")
            if fn_name == "<lambda>":
                fn_name = f"lambda_{abs(hash(fn))}"
            # replace=True: a previous .convert() may have registered a
            # different callable under the same name, e.g. two bound methods
            # called "get" or two functools.partial objects
            self.db.register_function(convert_value, name=fn_name, replace=True)
            sql = "update {} set {sets}{where};".format(
                quote_identifier(self.name),
                sets=", ".join(
                    [
                        f"{quote_identifier(output or column)} = {fn_name}({quote_identifier(column)})"
                        for column in columns
                    ]
                ),
                where=f" where {where}" if where is not None else "",
            )
            with self.db.atomic():
                self.db.execute(sql, where_args or [])
                if drop:
                    self.transform(drop=columns)
        return self

    def _convert_multi(
        self, column, fn, drop, show_progress, where=None, where_args=None
    ) -> "Table":
        # First we execute the function
        pk_to_values = {}
        new_column_types: dict[str, set[type]] = {}
        pks = self.pks

        with progressbar(
            length=self.count, silent=not show_progress, label="1: Evaluating"
        ) as bar:
            for row in self.rows_where(
                select=", ".join(
                    quote_identifier(column_name) for column_name in (pks + [column])
                ),
                where=where,
                where_args=where_args,
            ):
                row_pk = tuple(row[pk] for pk in pks)
                if len(row_pk) == 1:
                    row_pk = row_pk[0]
                values = fn(row[column])
                if values is not None and not isinstance(values, dict):
                    raise BadMultiValues(values)
                if values:
                    for key, value in values.items():
                        new_column_types.setdefault(key, set()).add(type(value))
                    pk_to_values[row_pk] = values
                bar.update(1)

        # Add any new columns
        columns_to_create = types_for_column_types(new_column_types)
        for column_name, column_type in columns_to_create.items():
            if column_name not in self.columns_dict:
                self.add_column(column_name, column_type)

        # Run the updates
        with (
            progressbar(
                length=self.count, silent=not show_progress, label="2: Updating"
            ) as bar,
            self.db.atomic(),
        ):
            for pk, updates in pk_to_values.items():
                self.update(pk, updates)
                bar.update(1)
            if drop:
                self.transform(drop=(column,))
        return self

    def _not_null_columns_without_default(self) -> list[str]:
        "Columns an INSERT must supply a value for, used by upsert - see #878"
        return [
            col.name
            for col in self.columns
            if col.notnull and col.default_value is None
        ]

    def build_insert_queries_and_params(
        self,
        extracts,
        chunk,
        all_columns,
        hash_id,
        hash_id_columns,
        upsert,
        pk,
        not_null,
        conversions,
        num_records_processed,
        replace,
        ignore,
        list_mode=False,
        required_columns=None,
    ):
        """
        Given a list ``chunk`` of records that should be written to *this* table,
        return a list of ``(sql, parameters)`` 2-tuples which, when executed in
        order, perform the desired INSERT / UPSERT / REPLACE operation.
        """
        # Dict-mode insert({}) has no explicit columns; SQLite spells that as
        # DEFAULT VALUES. List mode with no columns is a different input shape.
        if not list_mode and not all_columns:
            if upsert:
                raise PrimaryKeyRequired(
                    "upsert() requires a value for the primary key - "
                    "an empty record cannot be upserted"
                )
            or_clause = ""
            if replace:
                or_clause = " OR REPLACE"
            elif ignore:
                or_clause = " OR IGNORE"
            sql = (
                f"INSERT{or_clause} INTO {quote_identifier(self.name)} "
                "DEFAULT VALUES"
            )
            return [(sql, []) for _ in chunk]

        if hash_id_columns and hash_id is None:
            hash_id = "id"

        extracts = resolve_extracts(extracts)

        # Build a row-list ready for executemany-style flattening
        values = []

        if list_mode:
            # In list mode, records are already lists of values. A hash_id
            # column is first in all_columns but is not part of the records.
            record_columns = all_columns[1:] if hash_id else all_columns
            num_columns = len(record_columns)
            has_extracts = bool(extracts)
            for record in chunk:
                # Pad short records with None, truncate long ones
                if hash_id:
                    record = list(record[:num_columns])
                    record += [None] * (num_columns - len(record))
                    record.insert(
                        0,
                        hash_record(dict(zip(record_columns, record)), hash_id_columns),
                    )
                    record_values = [jsonify_if_needed(v) for v in record]
                elif (record_len := len(record)) < num_columns:
                    record_values = [jsonify_if_needed(v) for v in record] + [None] * (
                        num_columns - record_len
                    )
                else:
                    record_values = [jsonify_if_needed(v) for v in record[:num_columns]]
                # Only process extracts if there are any
                if has_extracts:
                    for i, key in enumerate(all_columns):
                        if key in extracts and record_values[i] is not None:
                            record_values[i] = self.db.table(extracts[key]).lookup(
                                {"value": record_values[i]}
                            )
                values.append(record_values)
        else:
            # Dict mode: original logic
            for record in chunk:
                record_values = []
                for key in all_columns:
                    value = jsonify_if_needed(
                        record.get(
                            key,
                            (
                                None
                                if key != hash_id
                                else hash_record(record, hash_id_columns)
                            ),
                        )
                    )
                    if key in extracts and value is not None:
                        extract_table = extracts[key]
                        value = self.db.table(extract_table).lookup({"value": value})
                    record_values.append(value)
                values.append(record_values)

        columns_sql = ", ".join(quote_identifier(c) for c in all_columns)
        placeholder_expr = ", ".join(conversions.get(c, "?") for c in all_columns)
        row_placeholders_sql = ", ".join(f"({placeholder_expr})" for _ in values)
        flat_params = list(itertools.chain.from_iterable(values))

        # replace=True mean INSERT OR REPLACE INTO
        if replace:
            sql = (
                f"INSERT OR REPLACE INTO {quote_identifier(self.name)} "
                f"({columns_sql}) VALUES {row_placeholders_sql}"
            )
            return [(sql, flat_params)]

        # If not an upsert it's an INSERT, maybe with OR IGNORE
        if not upsert:
            or_ignore = ""
            if ignore:
                or_ignore = " OR IGNORE"
            sql = (
                f"INSERT{or_ignore} INTO {quote_identifier(self.name)} "
                f"({columns_sql}) VALUES {row_placeholders_sql}"
            )
            return [(sql, flat_params)]

        # Everything from here on is for upsert=True
        pk_cols = [pk] if isinstance(pk, str) else list(pk)
        # The records may use different casing for the pk columns than pk=
        pk_cols = [resolve_casing(c, all_columns) for c in pk_cols]
        # Every record must provide a value for every primary key column - a
        # NULL primary key never matches ON CONFLICT, so the record would be
        # inserted as a brand new row instead of upserted
        missing_pk_cols = [c for c in pk_cols if c not in all_columns]
        if missing_pk_cols:
            raise PrimaryKeyRequired(
                "upsert() requires a value for the primary key column{}: {}".format(
                    "s" if len(missing_pk_cols) > 1 else "",
                    ", ".join(missing_pk_cols),
                )
            )
        pk_indexes = [all_columns.index(c) for c in pk_cols]
        for record_values in values:
            if any(record_values[i] is None for i in pk_indexes):
                raise PrimaryKeyRequired(
                    "upsert() requires a value for the primary key column{}: {}".format(
                        "s" if len(pk_cols) > 1 else "",
                        ", ".join(pk_cols),
                    )
                )
        conflict_sql = ", ".join(quote_identifier(c) for c in pk_cols)

        # A record should only update the columns it supplied, not every
        # column seen in the batch (#873). Split the chunk into consecutive
        # runs of records that supply the same columns - consecutive so that
        # records are still applied in their original order.
        runs: list[tuple[list[str], list[list[Any]]]] = []
        previous_indexes = None
        for record, record_values in zip(chunk, values):
            indexes = tuple(
                i
                for i, c in enumerate(all_columns)
                if list_mode or c in record or c == hash_id
            )
            run_values = [record_values[i] for i in indexes]
            if runs and indexes == previous_indexes:
                runs[-1][1].append(run_values)
            else:
                runs.append(([all_columns[i] for i in indexes], [run_values]))
            previous_indexes = indexes

        if self.db.supports_on_conflict and not self.db.use_old_upsert:
            # SQLite checks NOT NULL on the row to be inserted before ON
            # CONFLICT kicks in, so a partial upsert of an existing row fails
            # if it omits a NOT NULL column that has no default. Fill those
            # columns from the existing row - for a new row the subquery
            # returns NULL and the constraint still fails, as it should.
            # https://github.com/simonw/sqlite-utils/issues/878
            # insert_all() looks these up once and passes them in, to avoid
            # repeating the schema query for every chunk
            if required_columns is None:
                required_columns = self._not_null_columns_without_default()
            pk_where_sql = " AND ".join(
                f"{quote_identifier(c)} = {conversions.get(c, '?')}" for c in pk_cols
            )
            queries_and_params = []
            for run_columns, run_rows in runs:
                non_pk_cols = [c for c in run_columns if c not in pk_cols]
                if non_pk_cols:
                    # DO UPDATE
                    assignments = []
                    for c in non_pk_cols:
                        c_quoted = quote_identifier(c)
                        assignments.append(f"{c_quoted} = excluded.{c_quoted}")
                    do_clause = "DO UPDATE SET " + ", ".join(assignments)
                else:
                    # All columns are in the PK – nothing to update.
                    do_clause = "DO NOTHING"

                columns_sql = ", ".join(quote_identifier(c) for c in run_columns)
                placeholder_expr = ", ".join(
                    conversions.get(c, "?") for c in run_columns
                )
                provided = {fold_identifier_case(c) for c in run_columns}
                fill_cols = [
                    c
                    for c in required_columns
                    if fold_identifier_case(c) not in provided
                ]
                if fill_cols:
                    columns_sql += ", " + ", ".join(
                        quote_identifier(c) for c in fill_cols
                    )
                    placeholder_expr += ", " + ", ".join(
                        f"(SELECT {quote_identifier(c)} FROM "
                        f"{quote_identifier(self.name)} WHERE {pk_where_sql})"
                        for c in fill_cols
                    )
                    # Each subquery needs this row's primary key values
                    run_pk_indexes = [run_columns.index(c) for c in pk_cols]
                    run_rows = [
                        row + [row[i] for i in run_pk_indexes] * len(fill_cols)
                        for row in run_rows
                    ]
                row_placeholders_sql = ", ".join(
                    f"({placeholder_expr})" for _ in run_rows
                )
                sql = (
                    f"INSERT INTO {quote_identifier(self.name)} ({columns_sql}) "
                    f"VALUES {row_placeholders_sql} "
                    f"ON CONFLICT({conflict_sql}) {do_clause}"
                )
                queries_and_params.append(
                    (sql, list(itertools.chain.from_iterable(run_rows)))
                )
            return queries_and_params

        # At this point we need compatibility UPSERT for SQLite < 3.24.0
        # (INSERT OR IGNORE + second UPDATE stage)
        queries_and_params = []
        pks = pk_cols
        self.last_pk = None
        records = [
            dict(zip(run_columns, row))
            for run_columns, run_rows in runs
            for row in run_rows
        ]
        for record in records:
            placeholders = list(pks)
            # Need to populate not-null columns too, or INSERT OR IGNORE ignores
            # them since it ignores the resulting integrity errors
            if not_null:
                placeholders.extend(not_null)
            sql = (
                "INSERT OR IGNORE INTO {table}({cols}) VALUES({placeholders});".format(
                    table=quote_identifier(self.name),
                    cols=", ".join([quote_identifier(p) for p in placeholders]),
                    placeholders=", ".join(["?" for p in placeholders]),
                )
            )
            queries_and_params.append(
                (sql, [record[col] for col in pks] + ["" for _ in (not_null or [])])
            )
            # UPDATE "book" SET "name" = 'Programming' WHERE "id" = 1001;
            set_cols = [col for col in record if col not in pks]
            if set_cols:
                sql2 = "UPDATE {} SET {pairs} WHERE {wheres}".format(
                    quote_identifier(self.name),
                    pairs=", ".join(
                        "{} = {}".format(
                            quote_identifier(col), conversions.get(col, "?")
                        )
                        for col in set_cols
                    ),
                    wheres=" AND ".join(f"{quote_identifier(pk)} = ?" for pk in pks),
                )
                queries_and_params.append(
                    (
                        sql2,
                        [record[col] for col in set_cols] + [record[pk] for pk in pks],
                    )
                )
            # We can populate .last_pk right here
            if num_records_processed == 1:
                pk_values = tuple(record[pk] for pk in pks)
                if len(pk_values) == 1:
                    self.last_pk = pk_values[0]
                else:
                    self.last_pk = pk_values
        return queries_and_params

    def insert_chunk(
        self,
        alter,
        extracts,
        chunk,
        all_columns,
        hash_id,
        hash_id_columns,
        upsert,
        pk,
        not_null,
        conversions,
        num_records_processed,
        replace,
        ignore,
        list_mode=False,
        required_columns=None,
    ) -> sqlite3.Cursor | None:
        queries_and_params = self.build_insert_queries_and_params(
            extracts,
            chunk,
            all_columns,
            hash_id,
            hash_id_columns,
            upsert,
            pk,
            not_null,
            conversions,
            num_records_processed,
            replace,
            ignore,
            list_mode,
            required_columns,
        )
        result = None
        with self.db.atomic():
            for query, params in queries_and_params:
                try:
                    result = self.db.execute(query, params)
                except OperationalError as e:
                    if alter and (" column" in e.args[0]):
                        # Attempt to add any missing columns, then try again
                        self.add_missing_columns(chunk)
                        result = self.db.execute(query, params)
                    elif e.args[0] == "too many SQL variables":
                        first_half = chunk[: len(chunk) // 2]
                        second_half = chunk[len(chunk) // 2 :]

                        self.insert_chunk(
                            alter,
                            extracts,
                            first_half,
                            all_columns,
                            hash_id,
                            hash_id_columns,
                            upsert,
                            pk,
                            not_null,
                            conversions,
                            num_records_processed,
                            replace,
                            ignore,
                            list_mode,
                            required_columns,
                        )

                        result = self.insert_chunk(
                            alter,
                            extracts,
                            second_half,
                            all_columns,
                            hash_id,
                            hash_id_columns,
                            upsert,
                            pk,
                            not_null,
                            conversions,
                            num_records_processed,
                            replace,
                            ignore,
                            list_mode,
                            required_columns,
                        )

                    else:
                        raise
        return result

    def insert(
        self,
        record: dict[str, Any],
        pk: PrimaryKey | Default | None = DEFAULT,
        foreign_keys: ForeignKeysType | Default | None = DEFAULT,
        column_order: list[str] | Default | None = DEFAULT,
        not_null: Iterable[str] | Default | None = DEFAULT,
        defaults: dict[str, Any] | Default | None = DEFAULT,
        hash_id: str | Default | None = DEFAULT,
        hash_id_columns: Iterable[str] | Default | None = DEFAULT,
        alter: bool | Default | None = DEFAULT,
        ignore: bool | Default | None = DEFAULT,
        replace: bool | Default | None = DEFAULT,
        extracts: dict[str, str] | list[str] | Default | None = DEFAULT,
        conversions: dict[str, str] | Default | None = DEFAULT,
        columns: dict[str, Any] | Default | None = DEFAULT,
        strict: bool | Default | None = DEFAULT,
    ) -> "Table":
        """
        Insert a single record into the table. The table will be created with a schema that matches
        the inserted record if it does not already exist, see :ref:`python_api_creating_tables`.

        - ``record`` - required: a dictionary representing the record to be inserted.

        The other parameters are optional, and mostly influence how the new table will be created if
        that table does not exist yet.

        Each of them defaults to ``DEFAULT``, which indicates that the default setting for the current
        ``Table`` object (specified in the table constructor) should be used.

        :param record: Dictionary record to be inserted
        :param pk: If creating the table, which column should be the primary key.
        :param foreign_keys: See :ref:`python_api_foreign_keys`.
        :param column_order: List of strings specifying a full or partial column order
          to use when creating the table.
        :param not_null: Set of strings specifying columns that should be ``NOT NULL``.
        :param defaults: Dictionary specifying default values for specific columns.
        :param hash_id: Name of a column to create and use as a primary key, where the
          value of that primary key will be derived as a SHA1 hash of the other column values
          in the record. ``hash_id="id"`` is a common column name used for this.
        :param alter: Boolean, should any missing columns be added automatically?
        :param ignore: Boolean, if a record already exists with this primary key, ignore this insert.
        :param replace: Boolean, if a record already exists with this primary key, replace it with this new record.
        :param extracts: A list of columns to extract to other tables, or a dictionary that maps
          ``{column_name: other_table_name}``. See :ref:`python_api_extracts`.
        :param conversions: Dictionary specifying SQL conversion functions to be applied to the data while it
          is being inserted, for example ``{"name": "upper(?)"}``. See :ref:`python_api_conversions`.
        :param columns: Dictionary over-riding the detected types used for the columns, for example
          ``{"age": int, "weight": float}``.
        :param strict: Boolean, apply STRICT mode if creating the table.
        """
        return self.insert_all(
            [record],
            pk=pk,
            foreign_keys=foreign_keys,
            column_order=column_order,
            not_null=not_null,
            defaults=defaults,
            hash_id=hash_id,
            hash_id_columns=hash_id_columns,
            alter=alter,
            ignore=ignore,
            replace=replace,
            extracts=extracts,
            conversions=conversions,
            columns=columns,
            strict=strict,
        )

    def insert_all(
        self,
        records: Iterable[dict[str, Any]] | Iterable[Sequence[Any]],
        pk: PrimaryKey | Default | None = DEFAULT,
        foreign_keys: ForeignKeysType | Default | None = DEFAULT,
        column_order: list[str] | Default | None = DEFAULT,
        not_null: Iterable[str] | Default | None = DEFAULT,
        defaults: dict[str, Any] | Default | None = DEFAULT,
        batch_size: int | Default = DEFAULT,
        hash_id: str | Default | None = DEFAULT,
        hash_id_columns: Iterable[str] | Default | None = DEFAULT,
        alter: bool | Default | None = DEFAULT,
        ignore: bool | Default | None = DEFAULT,
        replace: bool | Default | None = DEFAULT,
        truncate: bool = False,
        extracts: dict[str, str] | list[str] | Default | None = DEFAULT,
        conversions: dict[str, str] | Default | None = DEFAULT,
        columns: dict[str, Any] | Default | None = DEFAULT,
        upsert: bool = False,
        analyze: bool = False,
        strict: bool | Default | None = DEFAULT,
    ) -> "Table":
        """
        Like ``.insert()`` but takes a list of records and ensures that the table
        that it creates (if table does not exist) has columns for ALL of that data.

        Use ``analyze=True`` to run ``ANALYZE`` after the insert has completed.
        """
        pk = self.value_or_default("pk", pk)
        foreign_keys = self.value_or_default("foreign_keys", foreign_keys)
        column_order = self.value_or_default("column_order", column_order)
        not_null = self.value_or_default("not_null", not_null)
        defaults = self.value_or_default("defaults", defaults)
        batch_size = self.value_or_default("batch_size", batch_size)
        hash_id = self.value_or_default("hash_id", hash_id)
        hash_id_columns = self.value_or_default("hash_id_columns", hash_id_columns)
        alter = self.value_or_default("alter", alter)
        ignore = self.value_or_default("ignore", ignore)
        replace = self.value_or_default("replace", replace)
        extracts = self.value_or_default("extracts", extracts)
        conversions = self.value_or_default("conversions", conversions) or {}
        columns = self.value_or_default("columns", columns)
        strict = self.value_or_default("strict", strict)

        if isinstance(hash_id_columns, Iterator):
            hash_id_columns = tuple(hash_id_columns)
        if hash_id_columns and hash_id is None:
            hash_id = "id"

        if upsert and not pk and not hash_id and self.exists():
            existing_pks = [column.name for column in self.columns if column.is_pk]
            if existing_pks:
                pk = existing_pks[0] if len(existing_pks) == 1 else tuple(existing_pks)

        if upsert and (not pk and not hash_id):
            raise PrimaryKeyRequired("upsert() requires a pk")

        if hash_id and pk:
            raise ValueError("Use either pk= or hash_id=")
        if hash_id_columns and (hash_id is None):
            hash_id = "id"
        if hash_id:
            pk = hash_id

        # pk columns missing from an existing table are an error - unless
        # alter=True, where a pk column supplied by the records will be
        # added, so validation waits until the record keys are known
        deferred_invalid_pk_check = None
        if pk and not hash_id and self.exists():
            pk_cols = [pk] if isinstance(pk, str) else list(pk)
            existing_columns = self.columns_dict
            # rowid and its aliases are valid primary keys for a rowid table
            # even though they are not listed among the table's columns
            rowid_aliases = ROWID_ALIASES if self.use_rowid else frozenset()
            missing_pk_cols = [
                col
                for col in pk_cols
                if col.lower() not in rowid_aliases
                and resolve_casing(col, existing_columns) not in existing_columns
            ]
            if missing_pk_cols:
                invalid_pk_error = InvalidColumns(
                    "Invalid primary key column{} {} for table {} with columns {}".format(
                        "s" if len(missing_pk_cols) > 1 else "",
                        missing_pk_cols,
                        self.name,
                        list(existing_columns),
                    )
                )
                if not alter:
                    raise invalid_pk_error
                deferred_invalid_pk_check = (missing_pk_cols, invalid_pk_error)

        if ignore and replace:
            raise ValueError("Use either ignore=True or replace=True, not both")
        all_columns = []
        first = True
        num_records_processed = 0

        # Detect if we're using list-based iteration or dict-based iteration
        list_mode = False
        column_names: list[str] = []

        # Fix up any records with square braces in the column names (only for dict mode)
        # We'll handle this differently for list mode
        records_iter = iter(records)

        # Peek at first record to determine mode:
        try:
            first_record = next(records_iter)
        except StopIteration:
            if truncate:
                return self.delete_where()
            return self  # It was an empty list

        # Check if this is list mode or dict mode
        if isinstance(first_record, (list, tuple)):
            # List/tuple mode: first record should be column names
            list_mode = True
            if not all(isinstance(col, str) for col in first_record):
                raise ValueError(
                    "When using list-based iteration, the first yielded value must be a list of column name strings"
                )
            column_names = list(first_record)
            all_columns = column_names
            num_columns = len(column_names)
            # Get the actual first data record
            try:
                first_record = next(records_iter)
            except StopIteration:
                if truncate:
                    return self.delete_where()
                return self  # Only headers, no data
            if not isinstance(first_record, (list, tuple)):
                raise ValueError(  # noqa: TRY004
                    "After column names list, all subsequent records must also be lists"
                )
        else:
            # Dict mode: traditional behavior
            records_iter = itertools.chain([first_record], records_iter)
            try:
                first_record = next(records_iter)
            except StopIteration:
                return self
            first_record = cast(dict[str, Any], first_record)
            num_columns = len(first_record.keys())

        if num_columns > SQLITE_MAX_VARS:
            raise ValueError(f"Rows can have a maximum of {SQLITE_MAX_VARS} columns")
        batch_size = (
            1
            if num_columns == 0
            else max(1, min(batch_size, SQLITE_MAX_VARS // num_columns))
        )
        self.last_rowid = None
        self.last_pk = None
        if truncate and self.exists():
            with self.db.atomic():
                self.db.execute(f"DELETE FROM {quote_identifier(self.name)};")
        result = None
        required_columns: list[str] | None = None
        for chunk in chunks(itertools.chain([first_record], records_iter), batch_size):
            chunk = list(chunk)
            num_records_processed += len(chunk)
            if first:
                if not self.exists():
                    # Use the first batch to derive the table names
                    if list_mode:
                        # Convert list records to dicts for type detection
                        chunk_as_dicts = [dict(zip(column_names, row)) for row in chunk]
                        column_types = suggest_column_types(chunk_as_dicts)
                    else:
                        dict_chunk = cast(list[dict[str, Any]], chunk)
                        column_types = suggest_column_types(dict_chunk)
                    if extracts:
                        for col in extracts:
                            if col in column_types:
                                column_types[col] = (
                                    int  # This will be an integer foreign key
                                )
                    column_types.update(columns or {})
                    self.create(
                        column_types,
                        pk,
                        foreign_keys,
                        column_order=column_order,
                        not_null=not_null,
                        defaults=defaults,
                        hash_id=hash_id,
                        hash_id_columns=hash_id_columns,
                        extracts=extracts,
                        strict=strict,
                    )
                if list_mode:
                    # In list mode, columns are already known
                    all_columns = list(column_names)
                    if hash_id:
                        all_columns.insert(0, hash_id)
                else:
                    all_columns_set: set[str] = set()
                    for record in cast(list[dict[str, Any]], chunk):
                        all_columns_set.update(record.keys())
                    all_columns = sorted(all_columns_set)
                    if hash_id:
                        all_columns.insert(0, hash_id)
                if deferred_invalid_pk_check is not None:
                    # alter=True - pk columns the table lacks are valid if
                    # the records supply them, otherwise raise the error
                    missing_pk_cols, invalid_pk_error = deferred_invalid_pk_check
                    record_columns = {column: True for column in all_columns}
                    if any(
                        resolve_casing(col, record_columns) not in record_columns
                        for col in missing_pk_cols
                    ):
                        raise invalid_pk_error
            else:
                if not list_mode:
                    for record in cast(list[dict[str, Any]], chunk):
                        all_columns += [
                            column for column in record if column not in all_columns
                        ]

            first = False

            if (
                upsert
                and required_columns is None
                and self.db.supports_on_conflict
                and not self.db.use_old_upsert
            ):
                # Looked up once here, after the table is known to exist,
                # rather than once for every chunk
                required_columns = self._not_null_columns_without_default()

            result = self.insert_chunk(
                alter,
                extracts,
                chunk,
                all_columns,
                hash_id,
                hash_id_columns,
                upsert,
                pk,
                not_null,
                conversions,
                num_records_processed,
                replace,
                ignore,
                list_mode,
                required_columns,
            )

        # If we only handled a single row populate self.last_pk
        if num_records_processed == 1:
            # For an insert we need to use result.lastrowid
            if not upsert and result is not None:
                ignored_insert = ignore and result.rowcount == 0
                if ignored_insert:
                    # The row was not inserted because it conflicts with an
                    # existing row. Point last_pk / last_rowid at that existing
                    # row when we can identify it from the record's primary key
                    # values, rather than leaving them stale or unset.
                    if list_mode:
                        values = cast(Sequence[Any], first_record)
                        if hash_id:
                            # Pad a short record with None, as when it was inserted
                            padded = list(values)
                            padded += [None] * (len(column_names) - len(padded))
                            values = padded
                        first_record_dict = dict(zip(column_names, values))
                    else:
                        first_record_dict = cast(dict[str, Any], first_record)
                    if hash_id:
                        self.last_pk = hash_record(first_record_dict, hash_id_columns)
                    elif isinstance(pk, str):
                        self.last_pk = first_record_dict[
                            resolve_casing(pk, first_record_dict)
                        ]
                    elif pk:
                        self.last_pk = tuple(
                            first_record_dict[resolve_casing(p, first_record_dict)]
                            for p in pk
                        )
                    # Locate the existing conflicting row using its primary key
                    # columns so we can report its rowid (and pk if not already
                    # known). Falls back to leaving them unset if the conflict
                    # cannot be resolved to a pk lookup (e.g. a UNIQUE column).
                    key_cols: list[str] | None = None
                    if isinstance(pk, str):
                        key_cols = [pk]
                    elif pk:
                        key_cols = list(pk)
                    elif not hash_id and not self.use_rowid:
                        key_cols = self.pks
                    if key_cols:
                        try:
                            key_values = [
                                first_record_dict[resolve_casing(c, first_record_dict)]
                                for c in key_cols
                            ]
                        except KeyError:
                            key_values = None
                        if key_values is not None:
                            where = " and ".join(
                                f"{quote_identifier(c)} = ?" for c in key_cols
                            )
                            existing = self.db.execute(
                                f"select rowid from {quote_identifier(self.name)} where {where} limit 1",
                                key_values,
                            ).fetchone()
                            if existing is not None:
                                self.last_rowid = existing[0]
                                # On a primary key conflict the record's pk
                                # values identify the existing row
                                if self.last_pk is None:
                                    self.last_pk = (
                                        key_values[0]
                                        if len(key_cols) == 1
                                        else tuple(key_values)
                                    )
                else:
                    self.last_rowid = result.lastrowid
                    # A rowid-alias pk resolves directly to the rowid, so there
                    # is no separate pk column to look up
                    rowid_pk = isinstance(pk, str) and pk.lower() in ROWID_ALIASES
                    if (hash_id or (pk and not rowid_pk)) and self.last_rowid:
                        # Set self.last_pk to the pk(s) for that rowid
                        row = next(
                            iter(self.rows_where("rowid = ?", [self.last_rowid]))
                        )
                        if hash_id:
                            self.last_pk = row[hash_id]
                        elif isinstance(pk, str):
                            self.last_pk = row[resolve_casing(pk, row)]
                        else:
                            assert pk is not None
                            self.last_pk = tuple(
                                row[resolve_casing(p, row)] for p in pk
                            )
                    else:
                        self.last_pk = self.last_rowid
            else:
                # For an upsert use first_record from earlier
                if list_mode:
                    # In list mode, look up pk value by column index
                    first_record_list = cast(Sequence[Any], first_record)
                    if hash_id:
                        # Pad a short record with None, as when it was inserted
                        values = list(first_record_list)
                        values += [None] * (len(column_names) - len(values))
                        self.last_pk = hash_record(
                            dict(zip(column_names, values)), hash_id_columns
                        )
                    elif isinstance(pk, str):
                        pk_index = column_names.index(resolve_casing(pk, column_names))
                        self.last_pk = first_record_list[pk_index]
                    else:
                        assert pk is not None
                        self.last_pk = tuple(
                            first_record_list[
                                column_names.index(resolve_casing(p, column_names))
                            ]
                            for p in pk
                        )
                else:
                    first_record_dict = cast(dict[str, Any], first_record)
                    if hash_id:
                        self.last_pk = hash_record(first_record_dict, hash_id_columns)
                    else:
                        assert pk is not None
                        self.last_pk = (
                            first_record_dict[resolve_casing(pk, first_record_dict)]
                            if isinstance(pk, str)
                            else tuple(
                                first_record_dict[resolve_casing(p, first_record_dict)]
                                for p in pk
                            )
                        )

        if analyze:
            self.analyze()

        return self

    def upsert(
        self,
        record: dict[str, Any],
        pk: PrimaryKey | Default | None = DEFAULT,
        foreign_keys: ForeignKeysType | Default | None = DEFAULT,
        column_order: list[str] | Default | None = DEFAULT,
        not_null: Iterable[str] | Default | None = DEFAULT,
        defaults: dict[str, Any] | Default | None = DEFAULT,
        hash_id: str | Default | None = DEFAULT,
        hash_id_columns: Iterable[str] | Default | None = DEFAULT,
        alter: bool | Default | None = DEFAULT,
        extracts: dict[str, str] | list[str] | Default | None = DEFAULT,
        conversions: dict[str, str] | Default | None = DEFAULT,
        columns: dict[str, Any] | Default | None = DEFAULT,
        strict: bool | Default | None = DEFAULT,
    ) -> "Table":
        """
        Like ``.insert()`` but performs an ``UPSERT``, where records are inserted if they do
        not exist and updated if they DO exist, based on matching against their primary key.

        See :ref:`python_api_upsert`.
        """
        return self.upsert_all(
            [record],
            pk=pk,
            foreign_keys=foreign_keys,
            column_order=column_order,
            not_null=not_null,
            defaults=defaults,
            hash_id=hash_id,
            hash_id_columns=hash_id_columns,
            alter=alter,
            extracts=extracts,
            conversions=conversions,
            columns=columns,
            strict=strict,
        )

    def upsert_all(
        self,
        records: Iterable[dict[str, Any]] | Iterable[Sequence[Any]],
        pk: PrimaryKey | Default | None = DEFAULT,
        foreign_keys: ForeignKeysType | Default | None = DEFAULT,
        column_order: list[str] | Default | None = DEFAULT,
        not_null: Iterable[str] | Default | None = DEFAULT,
        defaults: dict[str, Any] | Default | None = DEFAULT,
        batch_size: int | Default = DEFAULT,
        hash_id: str | Default | None = DEFAULT,
        hash_id_columns: Iterable[str] | Default | None = DEFAULT,
        alter: bool | Default | None = DEFAULT,
        extracts: dict[str, str] | list[str] | Default | None = DEFAULT,
        conversions: dict[str, str] | Default | None = DEFAULT,
        columns: dict[str, Any] | Default | None = DEFAULT,
        analyze: bool = False,
        strict: bool | Default | None = DEFAULT,
    ) -> "Table":
        """
        Like ``.upsert()`` but can be applied to a list of records.
        """
        return self.insert_all(
            records,
            pk=pk,
            foreign_keys=foreign_keys,
            column_order=column_order,
            not_null=not_null,
            defaults=defaults,
            batch_size=batch_size,
            hash_id=hash_id,
            hash_id_columns=hash_id_columns,
            alter=alter,
            extracts=extracts,
            conversions=conversions,
            columns=columns,
            upsert=True,
            analyze=analyze,
            strict=strict,
        )

    def add_missing_columns(self, records: Iterable[dict[str, Any]]) -> "Table":
        needed_columns = suggest_column_types(records)
        current_columns = {c.lower() for c in self.columns_dict}
        for col_name, col_type in needed_columns.items():
            if col_name.lower() not in current_columns:
                self.add_column(col_name, col_type)
        return self

    def lookup(
        self,
        lookup_values: dict[str, Any],
        extra_values: dict[str, Any] | None = None,
        pk: str | None = "id",
        foreign_keys: ForeignKeysType | None = None,
        column_order: list[str] | None = None,
        not_null: Iterable[str] | None = None,
        defaults: dict[str, Any] | None = None,
        extracts: dict[str, str] | list[str] | None = None,
        conversions: dict[str, str] | None = None,
        columns: dict[str, Any] | None = None,
        strict: bool | None = False,
    ):
        """
        Create or populate a lookup table with the specified values.

        ``db["Species"].lookup({"name": "Palm"})`` will create a table called ``Species``
        (if one does not already exist) with two columns: ``id`` and ``name``. It will
        set up a unique constraint on the ``name`` column to guarantee it will not
        contain duplicate rows.

        It will then insert a new row with the ``name`` set to ``Palm`` and return the
        new integer primary key value.

        An optional second argument can be provided with more ``name: value`` pairs to
        be included only if the record is being created for the first time. These will
        be ignored on subsequent lookup calls for records that already exist.

        All other keyword arguments are passed through to ``.insert()``.

        See :ref:`python_api_lookup_tables` for more details.

        :param lookup_values: Dictionary specifying column names and values to use for the lookup
        :param extra_values: Additional column values to be used only if creating a new record
        :param strict: Boolean, apply STRICT mode if creating the table.
        """
        if not isinstance(lookup_values, dict):
            raise ValueError("lookup_values must be a dictionary")  # noqa: TRY004
        if pk is None:
            raise ValueError("pk cannot be None")
        if extra_values is not None and not isinstance(extra_values, dict):
            raise ValueError("extra_values must be a dictionary")
        combined_values = dict(lookup_values)
        if extra_values is not None:
            combined_values.update(extra_values)
        if self.exists():
            self.add_missing_columns([combined_values])
            unique_column_sets = [
                {fold_identifier_case(c) for c in i.columns} for i in self.indexes
            ]
            if {
                fold_identifier_case(c) for c in lookup_values
            } not in unique_column_sets:
                self.create_index(lookup_values.keys(), unique=True)
            # IS rather than = so that null values are matched correctly
            wheres = [f"{quote_identifier(column)} IS ?" for column in lookup_values]
            rows = list(
                self.rows_where(
                    " and ".join(wheres), [value for _, value in lookup_values.items()]
                )
            )
            try:
                return rows[0][resolve_casing(pk, rows[0])]
            except IndexError:
                return self.insert(
                    combined_values,
                    pk=pk,
                    foreign_keys=foreign_keys,
                    column_order=column_order,
                    not_null=not_null,
                    defaults=defaults,
                    extracts=extracts,
                    conversions=conversions,
                    columns=columns,
                    strict=strict,
                ).last_pk
        else:
            pk = self.insert(
                combined_values,
                pk=pk,
                foreign_keys=foreign_keys,
                column_order=column_order,
                not_null=not_null,
                defaults=defaults,
                extracts=extracts,
                conversions=conversions,
                columns=columns,
                strict=strict,
            ).last_pk
            self.create_index(lookup_values.keys(), unique=True)
            return pk

    def m2m(
        self,
        other_table: Union[str, "Table"],
        record_or_iterable: Iterable[dict[str, Any]] | dict[str, Any] | None = None,
        pk: Any | Default | None = DEFAULT,
        lookup: dict[str, Any] | None = None,
        m2m_table: str | None = None,
        alter: bool = False,
    ):
        """
        After inserting a record in a table, create one or more records in some other
        table and then create many-to-many records linking the original record and the
        newly created records together.

        For example::

            db["dogs"].insert({"id": 1, "name": "Cleo"}, pk="id").m2m(
                "humans", {"id": 1, "name": "Natalie"}, pk="id"
            )

        See :ref:`python_api_m2m` for details.

        :param other_table: The name of the table to insert the new records into.
        :param record_or_iterable: A single dictionary record to insert, or a list of records.
        :param pk: The primary key to use if creating ``other_table``.
        :param lookup: Same dictionary as for ``.lookup()``, to create a many-to-many lookup table.
        :param m2m_table: The string name to use for the many-to-many table, defaults to creating
          this automatically based on the names of the two tables.
        :param alter: Set to ``True`` to add any missing columns on ``other_table`` if that table
          already exists.
        """
        if isinstance(other_table, str):
            other_table = self.db.table(other_table, pk=pk)
        our_id = self.last_pk
        if lookup is not None:
            if record_or_iterable is not None:
                raise ValueError("Provide lookup= or record, not both")
        elif record_or_iterable is None:
            raise ValueError("Provide lookup= or record, not both")
        tables = sorted([self.name, other_table.name])
        columns = [f"{t}_id" for t in tables]
        if m2m_table is not None:
            m2m_table_name = m2m_table
        else:
            # Detect if there is a single, unambiguous option
            candidates = self.db.m2m_table_candidates(self.name, other_table.name)
            if len(candidates) == 1:
                m2m_table_name = candidates[0]
            elif len(candidates) > 1:
                raise NoObviousTable(
                    f"No single obvious m2m table for {self.name}, {other_table.name} - use m2m_table= parameter"
                )
            else:
                # If not, create a new table
                m2m_table_name = m2m_table or "{}_{}".format(*tables)
        m2m_table_obj = self.db.table(m2m_table_name, pk=columns, foreign_keys=columns)
        if lookup is None:
            # if records is only one record, put the record in a list
            if isinstance(record_or_iterable, Mapping):
                records = [record_or_iterable]
            else:
                records = cast(list, record_or_iterable)
            # Ensure each record exists in other table
            for record in records:
                id = other_table.insert(
                    cast(dict, record), pk=pk, replace=True, alter=alter
                ).last_pk
                m2m_table_obj.insert(
                    {
                        f"{other_table.name}_id": id,
                        f"{self.name}_id": our_id,
                    },
                    replace=True,
                )
        else:
            id = other_table.lookup(lookup)
            m2m_table_obj.insert(
                {
                    f"{other_table.name}_id": id,
                    f"{self.name}_id": our_id,
                },
                replace=True,
            )
        return self

    def analyze(self) -> None:
        "Run ANALYZE against this table"
        self.db.analyze(self.name)

    def analyze_column(
        self,
        column: str,
        common_limit: int = 10,
        value_truncate=None,
        total_rows=None,
        most_common: bool = True,
        least_common: bool = True,
    ) -> "ColumnDetails":
        """
        Return statistics about the specified column.

        See :ref:`python_api_analyze_column`.

        :param column: Column to analyze
        :param common_limit: Show this many column values
        :param value_truncate: Truncate display of common values to this many characters
        :param total_rows: Optimization - pass the total number of rows in the table to save running a fresh ``count(*)`` query
        :param most_common: If ``True``, calculate the most common values
        :param least_common: If ``True``, calculate the least common values
        """
        db = self.db
        table = self.name
        if total_rows is None:
            total_rows = db[table].count

        def truncate(value):
            if (
                value_truncate is None
                or value is None
                or isinstance(value, (float, int))
            ):
                return value
            value = str(value)
            if len(value) > value_truncate:
                value = value[:value_truncate] + "..."
            return value

        table_quoted = quote_identifier(table)
        column_quoted = quote_identifier(column)
        num_null = db.execute(
            f"select count(*) from {table_quoted} where {column_quoted} is null"
        ).fetchone()[0]
        num_blank = db.execute(
            f"select count(*) from {table_quoted} where {column_quoted} = ''"
        ).fetchone()[0]
        num_distinct = db.execute(
            f"select count(distinct {column_quoted}) from {table_quoted}"
        ).fetchone()[0]
        most_common_results = None
        least_common_results = None

        def sort_key(pair):
            # Break ties on count using SQLite's ordering of types - null,
            # then numbers, then text, then blobs - so that values of
            # different types never need to be compared with each other
            value, count = pair
            if value is None:
                return (count, 0)
            if isinstance(value, (int, float)):
                return (count, 1, value)
            if isinstance(value, str):
                return (count, 2, value)
            return (count, 3, value)

        # count(distinct) does not count null, but group by gives it a group
        num_groups = num_distinct + (1 if num_null else 0)
        if num_distinct == 1 and num_null == 0:
            value = db.execute(
                f"select {column_quoted} from {table_quoted} limit 1"
            ).fetchone()[0]
            most_common_results = [(truncate(value), total_rows)]
        elif num_distinct != total_rows:
            if most_common:
                # Optimization - if all rows are null, don't run this query
                if num_null == total_rows:
                    most_common_results = [(None, total_rows)]
                else:
                    most_common_results = [
                        (truncate(r[0]), r[1])
                        for r in db.execute(
                            f"select {column_quoted}, count(*) "
                            f"from {table_quoted} group by {column_quoted} "
                            f"order by count(*) desc, {column_quoted} "
                            f"limit {common_limit}"
                        ).fetchall()
                    ]
                    most_common_results.sort(key=sort_key, reverse=True)
            if least_common:
                if num_groups <= common_limit:
                    # No need to run the query if it will just return the results in reverse order
                    least_common_results = None
                else:
                    least_common_results = [
                        (truncate(r[0]), r[1])
                        for r in db.execute(
                            f"select {column_quoted}, count(*) "
                            f"from {table_quoted} group by {column_quoted} "
                            f"order by count(*), {column_quoted} desc "
                            f"limit {common_limit}"
                        ).fetchall()
                    ]
                    least_common_results.sort(key=sort_key)
        return ColumnDetails(
            self.name,
            column,
            total_rows,
            num_null,
            num_blank,
            num_distinct,
            most_common_results,
            least_common_results,
        )

    def add_geometry_column(
        self,
        column_name: str,
        geometry_type: str,
        srid: int = 4326,
        coord_dimension: str = "XY",
        not_null: bool = False,
    ) -> bool:
        """
        In SpatiaLite, a geometry column can only be added to an existing table.
        To do so, use ``table.add_geometry_column``, passing in a geometry type.

        By default, this will add a nullable column using
        `SRID 4326 <https://spatialreference.org/ref/epsg/wgs-84/>`__. This can
        be customized using the ``column_name``, ``srid`` and ``not_null`` arguments.

        Returns ``True`` if the column was successfully added, ``False`` if not.

        .. code-block:: python

            from sqlite_utils.db import Database
            from sqlite_utils.utils import find_spatialite

            db = Database("mydb.db")
            db.init_spatialite(find_spatialite())

            # the table must exist before adding a geometry column
            table = db["locations"].create({"name": str})
            table.add_geometry_column("geometry", "POINT")

        :param column_name: Name of column to add
        :param geometry_type: Type of geometry column, for example ``"GEOMETRY"`` or ``"POINT" or ``"POLYGON"``
        :param srid: Integer SRID, defaults to 4326 for WGS84
        :param coord_dimension: Dimensions to use, defaults to ``"XY"`` - set to ``"XYZ"`` to work in three dimensions
        :param not_null: Should the column be ``NOT NULL``
        """
        cursor = self.db.execute(
            "SELECT AddGeometryColumn(?, ?, ?, ?, ?, ?);",
            [
                self.name,
                column_name,
                srid,
                geometry_type,
                coord_dimension,
                int(not_null),
            ],
        )

        result = cursor.fetchone()
        return result and bool(result[0])

    def create_spatial_index(self, column_name) -> bool:
        """
        A spatial index allows for significantly faster bounding box queries.
        To create one, use ``create_spatial_index`` with the name of an existing geometry column.

        Returns ``True`` if the index was successfully created, ``False`` if not. Calling this
        function if an index already exists is a no-op.

        .. code-block:: python

            # assuming SpatiaLite is loaded, create the table, add the column
            table = db["locations"].create({"name": str})
            table.add_geometry_column("geometry", "POINT")

            # now we can index it
            table.create_spatial_index("geometry")

            # the spatial index is a virtual table, which we can inspect
            print(db["idx_locations_geometry"].schema)
            # outputs:
            # CREATE VIRTUAL TABLE "idx_locations_geometry" USING rtree(pkid, xmin, xmax, ymin, ymax)

        :param column_name: Geometry column to create the spatial index against
        """
        if f"idx_{self.name}_{column_name}" in self.db.table_names():
            return False

        cursor = self.db.execute(
            "select CreateSpatialIndex(?, ?)", [self.name, column_name]
        )
        result = cursor.fetchone()
        return result and bool(result[0])


class View(Queryable):
    def exists(self) -> bool:
        return True

    def __repr__(self) -> str:
        return "<View {} ({})>".format(
            self.name, ", ".join(c.name for c in self.columns)
        )

    def drop(self, ignore: bool = False) -> None:
        """
        Drop this view.

        :param ignore: Set to ``True`` to ignore the error if the view does not exist
        """

        try:
            self.db.execute(f"DROP VIEW {quote_identifier(self.name)}")
        except sqlite3.OperationalError:
            if not ignore:
                raise


def jsonify_if_needed(value: object) -> object:
    if isinstance(value, decimal.Decimal):
        return float(value)
    if np is not None and isinstance(value, (np.integer, np.floating, np.bool_)):
        # sqlite3 would otherwise store the raw buffer as a BLOB
        return cast(Any, value).item()
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, default=repr, ensure_ascii=False)
    elif isinstance(value, (datetime.time, datetime.date, datetime.datetime)):
        return value.isoformat()
    elif isinstance(value, (datetime.timedelta, uuid.UUID)):
        return str(value)
    else:
        return value


def resolve_extracts(
    extracts: dict[str, str] | list[str] | tuple[str] | None,
) -> dict:
    if extracts is None:
        extracts = {}
    if isinstance(extracts, (list, tuple)):
        extracts = {item: item for item in extracts}
    return extracts


def _decode_default_value(value: str) -> object:
    if value.startswith("'") and value.endswith("'"):
        # It's a string; unescape doubled single quotes
        return value[1:-1].replace("''", "'")
    if value.isdigit():
        # It's an integer
        return int(value)
    if value.startswith("X'") and value.endswith("'"):
        # It's a binary string, stored as hex
        to_decode = value[2:-1]
        return binascii.unhexlify(to_decode)
    upper = value.upper()
    if upper == "TRUE":
        return True
    if upper == "FALSE":
        return False
    if upper == "NULL":
        return None
    # If it is a string containing a floating point number:
    try:
        return float(value)
    except ValueError:
        pass
    return value
