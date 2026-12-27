"""
Command-line support for migrations: migrate, create-migration and
the --record options for schema commands.
"""

import difflib
import functools
import os
import pathlib
import textwrap
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, cast

import click

import sqlite_utils
from sqlite_utils.db import TransactionError
from sqlite_utils.migrations import (
    MigrationDryRunError,
    MigrationsFile,
    _schema_snapshot,
    dry_run,
    indent_block,
    run_in_dry_run,
    schema_migration_source,
)
from sqlite_utils.recording import Call
from sqlite_utils.utils import _register_db_for_cleanup


@dataclass
class Recorder:
    """
    Settings from the --record options. Commands call record() instead of
    running their operation.
    """

    path: str
    migration_name: str | None
    append: bool
    migration_set: str | None
    no_validate: bool
    # True if path was found by searching, rather than given with --record-to
    found: bool = False

    def record_call(
        self,
        db_path: str,
        call: Call,
        *,
        default_name: str,
        statement: str | None = None,
    ) -> None:
        "Record a single API call, optionally rendered as a custom statement"
        self.record(
            db_path,
            [call.render() if statement is None else statement],
            default_name=default_name,
            imports=call.required_imports(),
        )

    def record(
        self,
        db_path: str,
        statements: list[str],
        *,
        default_name: str,
        imports: Iterable[str] = (),
        transactional: bool = True,
    ) -> None:
        _ensure_directory_exists(self.path)
        file = MigrationsFile(self.path)
        migration_set = self.migration_set
        notes = []
        try:
            if file.is_new:
                if self.append:
                    raise click.ClickException(
                        f"{self.path} has no migrations to append to"
                    )
                if migration_set is None:
                    migration_set = _default_migration_set_name(self.path)
                notes.append(f'Created migration set "{migration_set}" in {self.path}')
            elif self.found:
                notes.extend(_found_file_note(self.path))
            if self.append:
                name = file.append_to_last(
                    statements,
                    migration_set=migration_set,
                    imports=imports,
                    expected_name=self.migration_name,
                )
            else:
                name = file.add_migration(
                    (
                        default_name
                        if self.migration_name is None
                        else self.migration_name
                    ),
                    statements,
                    migration_set=migration_set,
                    transactional=transactional,
                    imports=imports,
                    deduplicate=self.migration_name is None,
                )
        except ValueError as ex:
            raise click.ClickException(str(ex))
        validation = []
        if not self.no_validate:
            validation = _validate_recorded(
                file,
                db_path,
                name=name,
                appended=self.append,
                statements=statements,
                imports=imports,
            )
        file.write()
        _echo_migration_report(
            notes, file.migration_source(cast(str, file.last_function)), validation
        )


def _echo_migration_report(
    notes: list[str], source: str, validation: list[str]
) -> None:
    """
    Report a migration written by --record or create-migration on stderr:
    notes, then the migration's code, then the validation results.
    Dimmed, like reasoning text in llm, so it reads as commentary - click
    strips the styling when stderr is not a terminal.
    """

    def echo(line: str) -> None:
        if line.startswith("Warning:"):
            click.secho(line, fg="yellow", err=True)
        else:
            click.secho(line, dim=True, err=True)

    for line in notes:
        echo(line)
    if notes:
        click.echo(err=True)
    # The file keeps its own line endings, but output always uses \n
    source = source.rstrip().replace("\r\n", "\n").replace("\r", "\n")
    click.secho(textwrap.indent(source, "    "), dim=True, err=True)
    if validation:
        click.echo(err=True)
    for line in validation:
        echo(line)


def _ensure_directory_exists(path: str) -> None:
    "Migrations files are created if missing, but not their directories"
    directory = pathlib.Path(path).parent
    if not directory.is_dir():
        raise click.ClickException(f"Directory {directory} does not exist")


def _found_file_note(path: str) -> list[str]:
    "Say which file was used, if it was found somewhere other than ./migrations.py"
    if os.path.normpath(path) == "migrations.py":
        return []
    return [f"Added to {path}"]


def _default_migration_set_name(path: str) -> str:
    return pathlib.Path(path).resolve().parent.name or "migrations"


def _compile_step(statements: list[str], imports: Iterable[str]):
    source = "\n".join(
        list(imports)
        + ["", "def _recorded_step(db):"]
        + indent_block("\n".join(statements))
    )
    namespace: dict[str, Any] = {}
    exec(compile(source, "<recorded step>", "exec"), namespace)  # noqa: S102
    return namespace["_recorded_step"]


def _validate_recorded(
    file: MigrationsFile,
    db_path: str,
    *,
    name: str,
    appended: bool,
    statements: list[str],
    imports: Iterable[str],
) -> list[str]:
    """
    Dry run the pending migrations in the new file contents against the
    database. Returns lines to report, or raises ClickException.
    """
    namespace: dict[str, Any] = {
        "__file__": str(file.path),
        "__name__": "__sqlite_utils_migration__",
    }
    try:
        exec(compile(file.source(), str(file.path), "exec"), namespace)  # noqa: S102
    except Exception as ex:
        raise click.ClickException(f"Could not load {file.path}: {ex}")
    migration_sets: list[Any] = []
    for obj in namespace.values():
        if _compatible_migration_set(obj) and not any(
            obj is existing for existing in migration_sets
        ):
            migration_sets.append(obj)
    for migration_set in migration_sets:
        if not isinstance(migration_set, sqlite_utils.Migrations):
            raise click.ClickException(
                "Migration set '{}' uses the older sqlite-migrate class - use "
                "--no-validate".format(migration_set.name)
            )
    target = namespace[cast(str, file.last_set_variable)]

    if pathlib.Path(db_path).exists():
        db = sqlite_utils.Database(db_path)
        validated = f"Validated against {db_path}"
        failed = f"Validation against {db_path} failed"
    else:
        # Validation is read-only - don't create the database file
        db = sqlite_utils.Database(memory=True)
        validated = f"{db_path} not found - validated against an empty database"
        failed = f"{db_path} not found - validation against an empty database failed"
    _register_db_for_cleanup(db)

    lines = []
    extra_step = None
    if name in {m.name for m in target.applied(db)}:
        if not appended:
            raise click.ClickException(
                f"Migration '{name}' is already applied to {db_path} - use "
                "--migration-name to pick another name"
            )
        extra_step = _compile_step(statements, imports)
        lines.append(
            f"Warning: migration '{name}' is already applied to {db_path}, so this "
            "step won't run there"
        )

    skipped = []
    try:
        with dry_run(db) as state:
            for migration_set in migration_sets:
                _, skipped_in_set = migration_set._apply_dry_run(db, state)
                skipped.extend(skipped_in_set)
            if extra_step is not None:
                step = extra_step
                run_in_dry_run(db, state, name, lambda: step(db))
    except (MigrationDryRunError, TransactionError) as ex:
        raise click.ClickException(f"{failed}, {file.path} was not changed\n{ex}")
    lines.insert(0, validated)
    for skipped_name in skipped:
        lines.append(f"Skipped (non-transactional): {skipped_name}")
    return lines


def _find_migrations_py(option: str) -> str:
    """
    Find the migrations.py file to write to, the same way the migrate command
    does: in the current directory or any subdirectory. Defaults to creating
    migrations.py in the current directory if there isn't one. ``option`` is
    suggested in the error if more than one file is found.
    """
    found = _find_migration_files([])
    if not found:
        return "migrations.py"
    relative = [os.path.relpath(path) for path in found]
    if len(relative) > 1:
        raise click.ClickException(
            "Found more than one migrations.py file - use {} to choose "
            "one:\n{}".format(option, "\n".join(f"  {path}" for path in relative))
        )
    return relative[0]


def record_options(fn):
    """
    Add --record and related options to a command. The command receives a
    ``recorder`` argument, which is ``None`` unless --record or --record-to
    was used.
    """

    @functools.wraps(fn)
    def wrapped(
        *args,
        record,
        record_to,
        migration_name,
        append_,
        migration_set,
        no_validate,
        **kwargs,
    ):
        if not record and record_to is None:
            used = [
                option
                for option, value in (
                    ("--migration-name", migration_name),
                    ("--append", append_),
                    ("--migration-set", migration_set),
                    ("--no-validate", no_validate),
                )
                # Not "if value", so --migration-name "" counts as used
                if value is not None and value is not False
            ]
            if used:
                raise click.UsageError(
                    "{} can only be used with --record or --record-to".format(
                        ", ".join(used)
                    )
                )
            recorder = None
        else:
            if record and record_to is not None:
                raise click.UsageError(
                    "--record and --record-to cannot be used together"
                )
            if migration_name == "":
                raise click.UsageError("--migration-name cannot be empty")
            if kwargs.get("load_extension"):
                raise click.UsageError("--load-extension cannot be used with --record")
            found = record_to is None
            record_path = _find_migrations_py("--record-to") if found else record_to
            recorder = Recorder(
                record_path,
                migration_name,
                append_,
                migration_set,
                no_validate,
                found=found,
            )
        return fn(*args, recorder=recorder, **kwargs)

    for decorator in reversed(
        (
            click.option(
                "record",
                "-R",
                "--record",
                is_flag=True,
                help="Record as a migration in migrations.py instead of running",
            ),
            click.option(
                "record_to",
                "--record-to",
                type=click.Path(dir_okay=False, allow_dash=False),
                help="Record as a migration in this file instead of running",
            ),
            click.option(
                "--migration-name", help="Name for the recorded migration function"
            ),
            click.option(
                "append_",
                "--append",
                is_flag=True,
                help="With --record, add to the last migration instead of creating a new one",
            ),
            click.option(
                "--migration-set", help="With --record, the migration set to use"
            ),
            click.option(
                "--no-validate",
                is_flag=True,
                help="With --record, don't dry run the migration against the database",
            ),
        )
    ):
        wrapped = decorator(wrapped)
    return wrapped


def _skip_directory_when_searching(parent: str, name: str) -> bool:
    "Directories that never hold a project's own migrations.py"
    return (
        name.startswith(".")
        or name == "node_modules"
        # A Python virtual environment, whatever it is called
        or os.path.exists(os.path.join(parent, name, "pyvenv.cfg"))
    )


def _search_for_migrations_py(root: pathlib.Path) -> list[pathlib.Path]:
    found = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [
            name
            for name in dirnames
            if not _skip_directory_when_searching(dirpath, name)
        ]
        if "migrations.py" in filenames:
            found.append(pathlib.Path(dirpath) / "migrations.py")
    return found


def _find_migration_files(migrations):
    if not migrations:
        migrations = [pathlib.Path.cwd()]
    files = set()
    for path_str in migrations:
        path = pathlib.Path(path_str)
        if path.is_dir():
            # The directory itself is searched even if its name would be
            # skipped, since it was asked for explicitly
            files.update(_search_for_migrations_py(path))
        else:
            files.add(path)
    return sorted(files)


def _compatible_migration_set(obj):
    return isinstance(obj, sqlite_utils.Migrations) or all(
        hasattr(obj, attr) for attr in ("name", "applied", "pending", "apply")
    )


def _load_migration_sets(files):
    migration_sets: list[Any] = []
    for filepath in files:
        code = filepath.read_text(encoding="utf-8-sig")
        namespace = {
            "__file__": str(filepath),
            "__name__": "__sqlite_utils_migration__",
        }
        exec(code, namespace)  # noqa: S102
        migration_sets.extend(
            obj for obj in namespace.values() if _compatible_migration_set(obj)
        )
    return migration_sets


def _display_migration_list(db, migration_sets):
    for migration_set in migration_sets:
        click.echo(f"Migrations for: {migration_set.name}")
        click.echo()
        click.echo("  Applied:")
        for migration in migration_set.applied(db):
            click.echo(f"    {migration.name} - {migration.applied_at}")
        click.echo()
        click.echo("  Pending:")
        output = False
        for migration in migration_set.pending(db):
            output = True
            click.echo(f"    {migration.name}")
        if not output:
            click.echo("    (none)")
        click.echo()


@click.command()
@click.argument(
    "db_path", type=click.Path(dir_okay=False, readable=True, writable=True)
)
@click.argument("migrations", type=click.Path(dir_okay=True, exists=True), nargs=-1)
@click.option(
    "--stop-before",
    multiple=True,
    help="Stop before applying this migration. Use set:name to target a migration set.",
)
@click.option(
    "list_", "--list", is_flag=True, help="List migrations without running them"
)
@click.option(
    "dry_run_",
    "--dry-run",
    is_flag=True,
    help="Apply pending migrations in a transaction that is rolled back",
)
@click.option("-v", "--verbose", is_flag=True, help="Show verbose output")
def migrate(db_path, migrations, stop_before, list_, dry_run_, verbose):
    """
    Apply pending database migrations.

    Usage:

        sqlite-utils migrate database.db

    This will find the migrations.py file in the current directory
    or subdirectories and apply any pending migrations. Directories
    starting with a ".", node_modules and virtual environments are
    skipped.

    Or pass paths to one or more migrations.py files directly:

        sqlite-utils migrate database.db path/to/migrations.py

    Pass --list to see a list of applied and pending migrations
    without applying them.

    Pass --dry-run to apply pending migrations inside a transaction
    that is then rolled back, to check that they apply cleanly.

    Use --stop-before migration_set:name to stop before a
    migration. This option can be used multiple times.
    """
    if list_ and dry_run_:
        raise click.UsageError("--list and --dry-run cannot be used together")
    files = _find_migration_files(migrations)
    migration_sets = _load_migration_sets(files)
    if not migration_sets:
        raise click.ClickException("No migrations.py files found")

    if dry_run_:
        _migrate_dry_run(db_path, migration_sets, stop_before, verbose)
        return

    if list_:
        if pathlib.Path(db_path).exists():
            db = sqlite_utils.Database(db_path)
        else:
            # Listing is read-only - don't create the database file
            db = sqlite_utils.Database(memory=True)
        _register_db_for_cleanup(db)
        # Legacy sqlite-migrate classes create the migrations table from
        # their pending()/applied() methods - run the listing inside a
        # transaction and roll it back so --list stays read-only
        db.begin()
        try:
            _display_migration_list(db, migration_sets)
        finally:
            db.rollback()
        return

    db = sqlite_utils.Database(db_path)
    _register_db_for_cleanup(db)

    prev_schema = db.schema
    if verbose:
        click.echo(f"Migrating {db_path}")
        _echo_schema_before(prev_schema)
    stops = _resolve_stop_before(db, migration_sets, stop_before)
    for migration_set in migration_sets:
        matches = stops.get(migration_set.name, [])
        if isinstance(migration_set, sqlite_utils.Migrations):
            try:
                migration_set.apply(db, stop_before=matches)
            except ValueError as e:
                raise click.ClickException(str(e))
        else:
            # Legacy sqlite-migrate Migrations objects take a single string
            # for stop_before, not a list
            distinct = list(dict.fromkeys(matches))
            if len(distinct) > 1:
                raise click.ClickException(
                    "Migration set '{}' uses the older sqlite-migrate class, "
                    "which only supports a single --stop-before value - "
                    "got: {}".format(migration_set.name, ", ".join(distinct))
                )
            migration_set.apply(db, stop_before=distinct[0] if distinct else None)
    if verbose:
        _echo_schema_after(prev_schema, db.schema)


def _echo_schema_before(prev_schema):
    click.echo("\nSchema before:\n")
    click.echo(textwrap.indent(prev_schema, "  ") or "  (empty)")
    click.echo()


def _echo_schema_after(prev_schema, post_schema):
    click.echo("Schema after:\n")
    if post_schema == prev_schema:
        click.echo("  (unchanged)")
    else:
        click.echo(textwrap.indent(post_schema, "  "))
        click.echo("\nSchema diff:\n")
        diff = list(
            difflib.unified_diff(prev_schema.splitlines(), post_schema.splitlines())
        )
        click.echo("\n".join(diff[3:]))


def _resolve_stop_before(db, migration_sets, stop_before) -> dict[str, list[str]]:
    """
    Resolve --stop-before to local migration names for each set. Check all
    targets before applying any migrations.
    """
    if not stop_before:
        return {}
    unqualified: dict[str, list[tuple[str, str]]] = {}
    qualified: dict[str, list[tuple[str, str]]] = {}
    applied_by_set = []
    for migration_set in migration_sets:
        applied_names = {m.name for m in migration_set.applied(db)}
        applied_by_set.append((migration_set.name, applied_names))
        names = {m.name for m in migration_set.pending(db)} | applied_names
        # Either name can contain colons, so match the complete spelling.
        for name in names:
            target = (migration_set.name, name)
            unqualified.setdefault(name, []).append(target)
            qualified.setdefault(f"{migration_set.name}:{name}", []).append(target)
    stops: dict[str, list[str]] = {}
    unknown = []
    for value in stop_before:
        # Preserve set:name targeting if another set has that literal name.
        targets = qualified.get(value) or unqualified.get(value)
        if not targets:
            unknown.append(value)
            continue
        for set_name, name in targets:
            stops.setdefault(set_name, []).append(name)
    if unknown:
        raise click.ClickException(
            "--stop-before did not match any migrations: {}".format(", ".join(unknown))
        )
    for set_name, applied_names in applied_by_set:
        already_applied = applied_names.intersection(stops.get(set_name, []))
        if already_applied:
            raise click.ClickException(
                "Cannot stop before migration{} {} in set '{}' - already "
                "been applied".format(
                    "s" if len(already_applied) > 1 else "",
                    ", ".join(sorted(already_applied)),
                    set_name,
                )
            )
    return stops


def _migrate_dry_run(db_path, migration_sets, stop_before, verbose):
    for migration_set in migration_sets:
        if not isinstance(migration_set, sqlite_utils.Migrations):
            raise click.ClickException(
                "Migration set '{}' uses the older sqlite-migrate class, which "
                "does not support --dry-run".format(migration_set.name)
            )
    if pathlib.Path(db_path).exists():
        db = sqlite_utils.Database(db_path)
    else:
        # A dry run never creates the database file
        db = sqlite_utils.Database(memory=True)
    _register_db_for_cleanup(db)
    stops = _resolve_stop_before(db, migration_sets, stop_before)
    prev_schema = db.schema
    if verbose:
        click.echo(f"Dry run migrating {db_path}")
        _echo_schema_before(prev_schema)
    applied: list[str] = []
    skipped: list[str] = []
    try:
        with dry_run(db) as state:
            for migration_set in migration_sets:
                matches = stops.get(migration_set.name, [])
                try:
                    stop_before_names = migration_set._stop_before_names(db, matches)
                except ValueError as e:
                    raise click.ClickException(str(e))
                applied_in_set, skipped_in_set = migration_set._apply_dry_run(
                    db, state, stop_before_names
                )
                applied.extend(f"{migration_set.name}: {n}" for n in applied_in_set)
                skipped.extend(f"{migration_set.name}: {n}" for n in skipped_in_set)
            post_schema = db.schema
    except MigrationDryRunError as ex:
        raise click.ClickException(f"Dry run failed: {ex}")
    if verbose:
        _echo_schema_after(prev_schema, post_schema)
        click.echo()
    if applied:
        click.echo("Would apply:")
        for name in applied:
            click.echo(f"  {name}")
    else:
        click.echo("No pending migrations to apply")
    if skipped:
        click.echo("Skipped (non-transactional):")
        for name in skipped:
            click.echo(f"  {name}")
    click.echo(f"Dry run complete - no changes were made to {db_path}")


@click.command(name="create-migration")
@click.argument("name")
@click.option(
    "-f",
    "--file",
    "file_",
    type=click.Path(dir_okay=False, allow_dash=False),
    help="Migrations file to use, created if missing",
)
@click.option("--migration-set", help="Migration set to add the migration to")
@click.option(
    "--no-transactional",
    is_flag=True,
    help="Register the migration with transactional=False",
)
@click.option(
    "--from-schema",
    type=click.Path(exists=True, file_okay=True, dir_okay=False, allow_dash=False),
    help="Create a migration that recreates the schema of this database",
)
@click.option(
    "--no-validate",
    is_flag=True,
    help="With --from-schema, skip checking the generated migration",
)
def create_migration(
    name, file_, migration_set, no_transactional, from_schema, no_validate
):
    """
    Add a new migration function to a migrations.py file.

    The migrations.py file in the current directory or one of its
    subdirectories is used, or created in the current directory if there
    isn't one. Use -f/--file to pick a specific file.

    Create an empty migration to edit by hand:

    \b
        sqlite-utils create-migration add_weight

    Or create a migration that recreates the schema of an existing
    database, using CREATE ... IF NOT EXISTS so it does nothing
    against a database that already has that schema:

    \b
        sqlite-utils create-migration initial --from-schema data.db
    """
    if no_validate and not from_schema:
        raise click.UsageError("--no-validate can only be used with --from-schema")
    statements = []
    source_db = None
    if from_schema:
        source_db = sqlite_utils.Database(from_schema)
        _register_db_for_cleanup(source_db)
        body = schema_migration_source(source_db)
        if not body:
            raise click.ClickException(f"{from_schema} has no schema to recreate")
        statements = [body]

    found = file_ is None
    if found:
        file_ = _find_migrations_py("-f/--file")
    _ensure_directory_exists(file_)
    file = MigrationsFile(file_)
    notes = []
    if file.is_new:
        if migration_set is None:
            migration_set = _default_migration_set_name(file_)
        notes.append(f'Created migration set "{migration_set}" in {file_}')
    elif found:
        notes.extend(_found_file_note(file_))
    try:
        name = file.add_migration(
            name,
            statements,
            migration_set=migration_set,
            transactional=not no_transactional,
        )
    except ValueError as ex:
        raise click.ClickException(str(ex))

    validation = []
    if source_db is not None and not no_validate:
        validation = _validate_schema_migration(
            source_db, from_schema, name, statements
        )

    file.write()
    _echo_migration_report(
        notes, file.migration_source(cast(str, file.last_function)), validation
    )


def _validate_schema_migration(source_db, db_path, name, statements):
    step = _compile_step(statements, ())
    hint = "use --no-validate to skip this check"
    # 1. A no-op against the database it came from
    before = _schema_snapshot(source_db)
    try:
        with dry_run(source_db) as state:
            run_in_dry_run(source_db, state, name, lambda: step(source_db))
            after = _schema_snapshot(source_db)
    except (MigrationDryRunError, TransactionError) as ex:
        raise click.ClickException(f"{ex} - {hint}")
    if after != before:
        raise click.ClickException(
            f"The generated migration would change the schema of {db_path} - {hint}"
        )
    # 2. Recreates the same schema in an empty database
    empty_db = sqlite_utils.Database(memory=True)
    _register_db_for_cleanup(empty_db)
    try:
        with empty_db.atomic():
            step(empty_db)
    except Exception as ex:
        raise click.ClickException(
            f"Generated migration failed against an empty database: {ex} - {hint}"
        )
    if _schema_snapshot(empty_db) != before:
        raise click.ClickException(
            f"The generated migration did not recreate the schema of {db_path} "
            f"exactly - {hint}"
        )
    return [f"Validated against {db_path} and an empty database"]
