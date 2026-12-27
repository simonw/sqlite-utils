import sys
import textwrap

import pytest

from sqlite_utils.migrations import MigrationsFile, indent_block

EXISTING = '''"""Migrations for the creatures database"""
# A comment at the top
from sqlite_utils import Migrations

migrations = Migrations("creatures")


@migrations()
def create_table(db):
    # Hand-written, with a comment
    db["creatures"].create(
        {"id": int, "name": str},
        pk="id",
    )


def helper():
    return 1
'''


def _write(tmp_path, content, name="migrations.py", newline="\n"):
    path = tmp_path / name
    path.write_bytes(content.replace("\n", newline).encode("utf-8"))
    return path


def test_new_file(tmp_path):
    path = tmp_path / "migrations.py"
    file = MigrationsFile(path)
    assert file.is_new
    name = file.add_migration(
        "create_table_creatures",
        ['db.table("creatures").create({"id": "INTEGER"}, pk="id")'],
        migration_set="creatures",
    )
    assert name == "create_table_creatures"
    assert not path.exists()
    file.write()
    assert path.read_text() == textwrap.dedent("""\
        from sqlite_utils import Migrations

        migrations = Migrations("creatures")


        @migrations()
        def create_table_creatures(db):
            db.table("creatures").create({"id": "INTEGER"}, pk="id")
        """)


def test_new_file_requires_set_name(tmp_path):
    file = MigrationsFile(tmp_path / "migrations.py")
    with pytest.raises(ValueError, match="A migration set name is needed"):
        file.add_migration("one", [])


def test_add_to_existing_file_preserves_content(tmp_path):
    path = _write(tmp_path, EXISTING)
    file = MigrationsFile(path)
    file.add_migration(
        "add_weight", ['db.table("creatures").add_column("weight", "float")']
    )
    file.write()
    content = path.read_text()
    assert content.startswith(EXISTING)
    assert content[len(EXISTING) :] == textwrap.dedent("""\


        @migrations()
        def add_weight(db):
            db.table("creatures").add_column("weight", "float")
        """)


def test_scaffold_and_append_replaces_pass(tmp_path):
    path = _write(tmp_path, EXISTING)
    file = MigrationsFile(path)
    file.add_migration("setup", [])
    assert file.source().endswith("def setup(db):\n    pass\n")
    name = file.append_to_last(["db.execute('select 1')"])
    assert name == "setup"
    assert file.source().endswith("def setup(db):\n    db.execute('select 1')\n")
    file.append_to_last(["db.execute('select 2')"], expected_name="setup")
    assert file.source().endswith(
        "def setup(db):\n    db.execute('select 1')\n    db.execute('select 2')\n"
    )


def test_append_after_existing_body(tmp_path):
    path = _write(tmp_path, EXISTING)
    file = MigrationsFile(path)
    file.append_to_last(['db.table("creatures").add_column("weight", "float")'])
    expected = EXISTING.replace(
        '        pk="id",\n    )\n',
        '        pk="id",\n    )\n    db.table("creatures").add_column("weight", "float")\n',
    )
    assert file.source() == expected
    assert file.last_function == "create_table"


def test_append_expected_name_mismatch(tmp_path):
    file = MigrationsFile(_write(tmp_path, EXISTING))
    with pytest.raises(ValueError) as ex:
        file.append_to_last(["pass"], expected_name="other")
    assert str(ex.value) == (
        "The last migration in set 'creatures' is 'create_table', not 'other'"
    )


def test_append_with_no_migrations(tmp_path):
    file = MigrationsFile(
        _write(tmp_path, 'from sqlite_utils import Migrations\nm = Migrations("x")\n')
    )
    with pytest.raises(ValueError, match="has no migrations to append to"):
        file.append_to_last(["pass"])


def test_append_to_single_line_function(tmp_path):
    file = MigrationsFile(
        _write(
            tmp_path,
            'from sqlite_utils import Migrations\nm = Migrations("x")\n\n'
            "@m()\ndef one(db): pass\n",
        )
    )
    with pytest.raises(ValueError, match="same line as the def"):
        file.append_to_last(["pass"])


def test_imports_added_after_last_import(tmp_path):
    path = _write(tmp_path, EXISTING)
    file = MigrationsFile(path)
    imports = ["from sqlite_utils.db import DescIndex"]
    file.add_migration(
        "add_index",
        ['db.table("creatures").create_index([DescIndex("name")])'],
        imports=imports,
    )
    lines = file.source().split("\n")
    assert lines[2:4] == [
        "from sqlite_utils import Migrations",
        "from sqlite_utils.db import DescIndex",
    ]
    # Not added a second time
    file.append_to_last(["pass"], imports=imports)
    assert file.source().count("import DescIndex") == 1
    file.write()


def test_imports_in_file_without_imports(tmp_path):
    file = MigrationsFile(
        _write(
            tmp_path,
            '"""Docstring"""\nimport sqlite_utils\n'
            'm = sqlite_utils.Migrations("x")\n',
        )
    )
    file.add_migration("one", ["pass"], imports=["from os import path"])
    assert file.source().startswith(
        '"""Docstring"""\nimport sqlite_utils\nfrom os import path\n'
    )


def test_name_deduplication(tmp_path):
    file = MigrationsFile(_write(tmp_path, EXISTING))
    assert file.add_migration("create_table", [], deduplicate=True) == "create_table_2"
    assert file.add_migration("create_table", [], deduplicate=True) == "create_table_3"
    # Top-level names that are not migrations are avoided too
    assert file.add_migration("helper", [], deduplicate=True) == "helper_2"
    assert file.migrations() == [
        "create_table",
        "create_table_2",
        "create_table_3",
        "helper_2",
    ]


def test_explicit_duplicate_name_is_error(tmp_path):
    file = MigrationsFile(_write(tmp_path, EXISTING))
    with pytest.raises(ValueError) as ex:
        file.add_migration("create_table", [])
    assert str(ex.value) == (
        "Migration 'create_table' is already registered in set 'creatures'"
    )


def test_empty_name_is_error(tmp_path):
    path = _write(tmp_path, EXISTING)
    file = MigrationsFile(path)
    with pytest.raises(ValueError, match="Migration name cannot be empty"):
        file.add_migration("", [])
    assert file.source() == EXISTING


def test_annotated_migrations_assignment(tmp_path):
    file = MigrationsFile(
        _write(
            tmp_path,
            "from sqlite_utils import Migrations\n\n"
            'migrations: Migrations = Migrations("app")\n',
        )
    )
    assert file.sets == ["app"]
    file.add_migration("one", [])
    assert file.source().endswith("@migrations()\ndef one(db):\n    pass\n")
    assert file.migrations() == ["one"]


def test_explicit_name_clashing_with_helper(tmp_path):
    file = MigrationsFile(_write(tmp_path, EXISTING))
    assert file.add_migration("helper", []) == "helper"
    assert file.source().endswith(
        '@migrations(name="helper")\ndef helper_2(db):\n    pass\n'
    )


@pytest.mark.parametrize(
    "name,decorator,function",
    [
        ("001_create", '@migrations(name="001_create")', "m_001_create"),
        ("add weight", '@migrations(name="add weight")', "m_add_weight"),
        ("add_area_m²", '@migrations(name="add_area_m²")', "m_add_area_m_"),
        ("class", '@migrations(name="class")', "m_class"),
    ],
)
def test_non_identifier_names(tmp_path, name, decorator, function):
    file = MigrationsFile(_write(tmp_path, EXISTING))
    file.add_migration(name, [])
    file.write()
    assert file.source().endswith(f"{decorator}\ndef {function}(db):\n    pass\n")
    assert file.migrations()[-1] == name


def test_non_transactional(tmp_path):
    file = MigrationsFile(_write(tmp_path, EXISTING))
    file.add_migration("compact", ['db.execute("VACUUM")'], transactional=False)
    assert "@migrations(transactional=False)\ndef compact(db):" in file.source()


MULTIPLE_SETS = """from sqlite_utils import Migrations
import sqlite_utils

creatures = Migrations("creatures")
sales = sqlite_utils.Migrations("sales")


@creatures()
def one(db):
    pass


@sales()
def two(db):
    db.execute("select 1")
"""


def test_multiple_sets(tmp_path):
    file = MigrationsFile(_write(tmp_path, MULTIPLE_SETS))
    assert file.sets == ["creatures", "sales"]
    with pytest.raises(ValueError) as ex:
        file.add_migration("three", [])
    assert "contains more than one migration set (creatures, sales)" in str(ex.value)
    with pytest.raises(ValueError, match="Migration set 'nope' not found"):
        file.add_migration("three", [], migration_set="nope")
    file.add_migration("three", [], migration_set="sales")
    assert file.source().endswith("@sales()\ndef three(db):\n    pass\n")
    # Appending targets the last function in the chosen set
    file.append_to_last(['db.execute("select 2")'], migration_set="creatures")
    assert 'def one(db):\n    db.execute("select 2")\n' in file.source()
    assert file.migrations("creatures") == ["one"]
    assert file.migrations("sales") == ["two", "three"]


def test_no_set_found(tmp_path):
    file = MigrationsFile(_write(tmp_path, "x = 1\n"))
    with pytest.raises(ValueError, match="Could not find a Migrations"):
        file.add_migration("one", [], migration_set="x")


@pytest.mark.parametrize("newline", ["\r\n", "\n"])
def test_line_endings_preserved(tmp_path, newline):
    path = _write(tmp_path, EXISTING, newline=newline)
    original = path.read_bytes()
    file = MigrationsFile(path)
    file.add_migration("add_index", ["pass"], imports=["from os import path"])
    file.append_to_last(["db.execute('select 1')"])
    file.write()
    content = path.read_bytes()
    assert content.count(b"\r\n") == (content.count(b"\n") if newline == "\r\n" else 0)
    # Untouched lines are byte-identical
    original_lines = original.split(newline.encode())
    new_lines = content.split(newline.encode())
    # The import goes after line 3, everything else is appended
    assert new_lines[:3] == original_lines[:3]
    assert new_lines[3] == b"from os import path"
    assert new_lines[4 : len(original_lines)] == original_lines[3:-1]


def test_file_without_trailing_newline(tmp_path):
    path = _write(tmp_path, EXISTING.rstrip("\n"))
    file = MigrationsFile(path)
    file.add_migration("two", [])
    assert file.source() == EXISTING + "\n\n@migrations()\ndef two(db):\n    pass\n"


def test_multiline_strings_not_indented(tmp_path):
    file = MigrationsFile(tmp_path / "migrations.py")
    file.add_migration(
        "initial",
        ['db.execute("""\nCREATE TABLE t (\n  id INTEGER\n);\n""")'],
        migration_set="x",
    )
    assert file.source().endswith(
        '    db.execute("""\nCREATE TABLE t (\n  id INTEGER\n);\n""")\n'
    )


@pytest.mark.parametrize(
    "statement",
    [
        # f-strings are tokenized differently on Python 3.12+
        'db.execute(f"""\nselect {1}\nfrom t\n""")',
        "db.execute(f\"\"\"\nselect {f'''\n{1}\n'''}\n\"\"\")",
        'x = f"{1}"\ndb.execute(f"""\nselect\n""")',
    ],
)
def test_indent_block_multiline_fstrings(statement):
    indented = indent_block(statement)
    # Only lines that start a statement are indented
    starts = [line for line in indented if line.startswith("    ")]
    assert starts == [
        "    " + line for line in statement.split("\n") if line.startswith(("db", "x"))
    ]
    # And the indented code means the same thing
    namespace = {}
    source = "def f(db):\n" + "\n".join(indented)
    exec(compile(source, "<test>", "exec"), namespace)


def test_write_refuses_invalid_source(tmp_path):
    path = _write(tmp_path, EXISTING)
    file = MigrationsFile(path)
    file.add_migration("broken", ["if True"])
    with pytest.raises(SyntaxError):
        file.write()
    assert path.read_text() == EXISTING
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.skipif(sys.platform == "win32", reason="No Unix file modes on Windows")
def test_write_preserves_permissions(tmp_path):
    path = _write(tmp_path, EXISTING)
    path.chmod(0o640)
    file = MigrationsFile(path)
    file.add_migration("two", [])
    file.write()
    assert path.stat().st_mode & 0o777 == 0o640


def test_migration_source(tmp_path):
    file = MigrationsFile(_write(tmp_path, EXISTING))
    assert file.migration_source("create_table").startswith(
        "@migrations()\ndef create_table(db):\n"
    )


@pytest.mark.parametrize(
    "statements",
    (
        'db.table("creatures").create({"id": "INTEGER"})',
        "pass",
        "",
    ),
)
def test_add_migration_rejects_a_single_string(tmp_path, statements):
    file = MigrationsFile(tmp_path / "migrations.py")
    with pytest.raises(TypeError, match="statements must be a sequence of statements"):
        file.add_migration("one", statements, migration_set="creatures")
    assert not (tmp_path / "migrations.py").exists()


def test_append_to_last_rejects_a_single_string(tmp_path):
    path = _write(tmp_path, EXISTING)
    file = MigrationsFile(path)
    with pytest.raises(TypeError, match="statements must be a sequence of statements"):
        file.append_to_last('db.table("creatures").add_column("weight", "float")')
    assert path.read_text() == EXISTING
