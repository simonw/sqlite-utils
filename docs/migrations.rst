.. _migrations:

=====================
 Database migrations
=====================

``sqlite-utils`` includes a migration system for applying repeatable changes to SQLite database files.

A migration is a Python function that receives a :class:`sqlite_utils.Database` instance and then executes Python code to modify that database - creating or transforming tables, adding indexes, inserting rows, or any other operation supported by SQLite.

Migrations are grouped into named sets using the :class:`sqlite_utils.Migrations` class, and each applied migration is recorded in the ``_sqlite_migrations`` table in that database.

This means you can run the migrate operation multiple times and it will only apply migrations that have not previously been recorded.

.. _migrations_define:

Defining migrations
===================

Ordered migration sets are defined by first creating a :class:`sqlite_utils.Migrations` object.

Individual migrations are Python functions that are then registered with that migration set. Each migration function is passed a single argument that is a :ref:`sqlite_utils.Database <reference_db_database>` instance.

The name passed to ``Migrations("creatures")`` identifies that set of migrations. Use a name that is unique for your project, since multiple migration sets can be applied to the same database.

Here is a simple example of a ``migrations.py`` file which creates a table, then adds an extra column to that table in a second migration:

.. code-block:: python

    from sqlite_utils import Migrations

    migrations = Migrations("creatures")

    @migrations()
    def create_table(db):
        db["creatures"].create(
            {"id": int, "name": str, "species": str},
            pk="id",
        )

    @migrations()
    def add_weight(db):
        db["creatures"].add_column("weight", float)

.. _migrations_python:

Applying migrations in Python
=============================

Once you have a ``Migrations(name)`` collection with one or more migrations registered to it, you can execute them in Python code like this:

.. code-block:: python

    from sqlite_utils import Database

    db = Database("creatures.db")
    migrations.apply(db)

Running ``migrations.apply(db)`` repeatedly is safe. Migrations that already have a matching ``migration_set`` and ``name`` row in ``_sqlite_migrations`` will be skipped.

Migration functions are applied in the order that they were registered. The function name is used as the migration name unless you pass one explicitly:

.. code-block:: python

    @migrations(name="001_create_table")
    def create_table(db):
        db["creatures"].create({"id": int, "name": str}, pk="id")

When you apply a set of migrations you can stop part way through by specifying a ``stop_before=`` migration name:

.. code-block:: python

    migrations.apply(db, stop_before="add_weight")

.. _migrations_transactions:

Migrations and transactions
===========================

Each migration runs inside a transaction, together with the ``_sqlite_migrations`` record of it having been applied. If a migration function raises an exception, everything it did is rolled back, no record is written and the migration stays pending - so fixing the error and re-applying will run that migration again from a clean state. Migrations that completed earlier in the same ``apply()`` run stay applied.

When two processes apply migrations to the same database, each transactional migration takes a write lock and checks its record again before calling the migration function. Run migrations registered with ``transactional=False`` from a single process at a time.

Some operations cannot run inside a transaction, for example ``VACUUM`` or changing the journal mode with ``db.enable_wal()``. Register migrations like these with ``transactional=False``:

.. code-block:: python

    @migrations(transactional=False)
    def compact(db):
        db.execute("VACUUM")

A migration registered with ``transactional=False`` runs without a wrapping transaction, so if it fails part way through any changes it already made will not be rolled back, and re-applying will run the whole function again.

Avoid calling ``db.commit()`` or otherwise managing transactions manually inside a transactional migration - register the migration with ``transactional=False`` if it needs to control its own transactions. Using ``with db.atomic():`` blocks inside a migration is fine: they nest as savepoints within the migration's transaction, so the migration as a whole still commits or rolls back as a single unit. See :ref:`python_api_transactions`.

.. _migrations_running:

Applying migrations using the CLI
=================================

Run migrations using the ``sqlite-utils migrate`` command:

.. code-block:: bash

    sqlite-utils migrate creatures.db path/to/migrations.py

The first argument is the database file. The remaining arguments can be paths to migration files or directories containing migration files.

If you omit migration paths, ``sqlite-utils`` searches the current directory and subdirectories for files called ``migrations.py``:

.. code-block:: bash

    sqlite-utils migrate creatures.db

You can also pass a directory. Every ``migrations.py`` file in that directory tree will be considered:

.. code-block:: bash

    sqlite-utils migrate creatures.db path/to/project/

Some subdirectories are skipped when searching, so that ``migrations.py`` files belonging to installed packages are not picked up:

- directories with names starting with a ``.``, such as ``.venv`` and ``.git``
- ``node_modules`` directories
- Python virtual environments with other names, detected by their ``pyvenv.cfg`` file

A directory you pass explicitly is always searched, even if its name would otherwise be skipped.

Running the command repeatedly is safe. Migrations that already have a matching ``migration_set`` and ``name`` row in ``_sqlite_migrations`` will be skipped.

Listing migrations
==================

Use ``--list`` to show applied and pending migrations without running them. This is a read-only operation - it will not create the database file or the ``_sqlite_migrations`` table:

.. code-block:: bash

    sqlite-utils migrate creatures.db --list

Example output:

.. code-block:: output

    Migrations for: creatures

      Applied:
        create_table - 2026-06-09 17:23:12.048092+00:00
        add_weight - 2026-06-09 17:23:12.051249+00:00

      Pending:
        add_age

Stopping before a migration
===========================

When applying migrations using the CLI, you can stop before a named migration:

.. code-block:: bash

    sqlite-utils migrate creatures.db path/to/migrations.py --stop-before add_weight

This applies any pending migrations before ``add_weight`` and leaves ``add_weight`` and later migrations pending. An unqualified migration name matches in any migration set.

You can also target a specific migration set using ``migration_set:migration_name``. This is useful if a migrations file contains more than one migration set, or if multiple sets use the same migration name:

.. code-block:: bash

    sqlite-utils migrate creatures.db path/to/migrations.py \
      --stop-before creatures:add_weight \
      --stop-before sales:drop_index

The ``--stop-before`` option can be passed more than once.

If a ``--stop-before`` value does not match any known migration the command exits with an error, rather than silently applying everything. Naming a migration that has already been applied is also an error - stopping before it is impossible to honor - and no pending migrations are applied.

Verbose output
==============

Use ``--verbose`` or ``-v`` to show the schema before and after migrations are applied, plus a unified diff when the schema changes:

.. code-block:: bash

    sqlite-utils migrate creatures.db --verbose

.. _migrations_dry_run:

Dry runs
========

Use ``--dry-run`` to check that pending migrations apply cleanly, without changing the database:

.. code-block:: bash

    sqlite-utils migrate creatures.db --dry-run

The pending migrations are applied inside a single transaction which is then rolled back. If the database file does not exist the migrations are applied to an in-memory database instead, and no file is created. Example output:

.. code-block:: output

    Would apply:
      creatures: add_weight
    Skipped (non-transactional):
      creatures: compact
    Dry run complete - no changes were made to creatures.db

Migrations registered with ``transactional=False`` cannot be rolled back, so they are skipped and listed. Add ``-v`` to see the schema before and after and the schema diff that a real run would produce.

The command exits with an error if any migration fails, which makes it useful as a check in continuous integration.

While a dry run is in progress, any attempt by a migration to ``BEGIN``, ``COMMIT`` or ``ROLLBACK`` - including calling ``db.conn.commit()`` - is blocked using a SQLite authorizer, and the dry run fails with an error explaining that the migration should be registered with ``transactional=False``. Savepoints, and therefore nested ``with db.atomic():`` blocks, work as normal.

Dry runs have some limits:

- Anything a migration does outside of SQLite, such as writing a file or calling a web service, happens for real.
- A migration that opens its own separate connection to the database file is not covered.
- The dry run holds a write lock on the database for its duration, and does the full work of each migration - such as rewriting a large table with ``transform()`` - before rolling it back.
- Any authorizer previously installed on the connection with ``db.conn.set_authorizer()`` is replaced, then removed when the dry run ends.

In Python, pass ``dry_run=True`` to ``apply()``. This returns a :class:`~sqlite_utils.migrations.DryRunResult` listing the migrations that were applied and rolled back, and those that were skipped:

.. code-block:: python

    result = migrations.apply(db, dry_run=True)
    print(result.applied, result.skipped)

A failing migration raises :class:`~sqlite_utils.migrations.MigrationDryRunError`.

To run your own code inside a transaction that is always rolled back, with the same protection, use the :func:`~sqlite_utils.migrations.dry_run` context manager:

.. code-block:: python

    from sqlite_utils.migrations import dry_run

    with dry_run(db):
        db["creatures"].transform(drop={"species"})
        print(db.schema)
    # The transform has been rolled back

.. _migrations_create:

Creating migrations from the CLI
================================

The ``sqlite-utils create-migration`` command adds an empty migration to a ``migrations.py`` file, ready for you to edit:

.. code-block:: bash

    sqlite-utils create-migration add_weight

This appends the following to ``migrations.py``:

.. code-block:: python

    @migrations()
    def add_weight(db):
        pass

The command looks for a ``migrations.py`` file the same way ``sqlite-utils migrate`` does: in the current directory or any of its subdirectories. If there isn't one, it creates ``migrations.py`` in the current directory, with a migration set named after that directory. Use ``--migration-set name`` to choose a different name.

If more than one ``migrations.py`` file is found the command shows an error listing them. Use ``-f path/to/migrations.py`` to pick a specific file, which will be created if it does not exist. If the file defines more than one migration set, ``--migration-set`` is required.

Pass ``--no-transactional`` to register the new migration with ``transactional=False``.

If the name is not a valid Python function name, the migration is written as ``@migrations(name="001_create")`` above a function called ``m_001_create``.

.. _migrations_record:

Recording commands as migrations
--------------------------------

The commands that change a database's schema can write a migration instead of running. Add ``--record`` (or ``-R``) to ``create-table``, ``add-column``, ``transform``, ``create-index`` or ``drop-table``:

.. code-block:: bash

    sqlite-utils create-table creatures.db creatures id integer name text --pk id -R
    sqlite-utils add-column creatures.db creatures weight float -R
    sqlite-utils migrate creatures.db

``--record`` finds the ``migrations.py`` file the same way as :ref:`create-migration <migrations_create>`: in the current directory or any of its subdirectories, creating ``migrations.py`` in the current directory if there isn't one. If it finds more than one it shows an error listing them.

Use ``--record-to path/to/migrations.py`` instead to write to a specific file, which will be created if it does not exist.

The database is not modified when ``--record`` or ``--record-to`` is used. Each command adds a new migration function containing the equivalent Python API call:

.. code-block:: python

    from sqlite_utils import Migrations

    migrations = Migrations("creatures")


    @migrations()
    def create_table_creatures(db):
        db.table("creatures").create({"id": "INTEGER", "name": "TEXT"}, pk="id")


    @migrations()
    def add_column_creatures_weight(db):
        db.table("creatures").add_column("weight", "float")

Migration names are generated from the command and its arguments, with ``_2``, ``_3`` and so on added if the name is already taken. Use ``--migration-name`` to set the name yourself.

Before the file is written, the new migration is validated against the database named in the command: all pending migrations in the file, including the new one, are applied in a :ref:`dry run <migrations_dry_run>`. If anything fails the command exits with an error and the file is left unchanged. If the database file does not exist the dry run uses an in-memory database, and no file is created. Use ``--no-validate`` to skip this step, in which case the database is not opened at all.

A migration whose name has already been recorded as applied in the database would never run there, so recording a new migration with that name is an error.

``--load-extension`` and ``transform --sql`` cannot be combined with ``--record`` or ``--record-to``.

.. _migrations_record_append:

Adding several steps to one migration
-------------------------------------

Use ``--append`` to add a step to the end of the last migration in the file, instead of creating a new one. A good pattern is to start with an empty migration and then append to it:

.. code-block:: bash

    sqlite-utils create-migration add_measurements
    sqlite-utils add-column creatures.db creatures weight float -R --append
    sqlite-utils add-column creatures.db creatures height float -R --append

The first appended step replaces the ``pass`` in the empty migration:

.. code-block:: python

    @migrations()
    def add_measurements(db):
        db.table("creatures").add_column("weight", "float")
        db.table("creatures").add_column("height", "float")

Pass ``--migration-name`` together with ``--append`` to check you are appending to the migration you expect - the command fails if the last migration has a different name.

``--append`` only looks at the file. Do not append to a migration that has already been shipped and applied elsewhere - databases that have already applied it will never receive the new step. Start a new migration instead. If the database you are validating against has already applied the migration you are appending to, the new step is still validated but a warning is shown.

You can edit recorded migrations by hand. If you do, start a new migration with ``create-migration`` rather than continuing to ``--append`` to the one you edited.

.. _migrations_bootstrap:

Bootstrapping from an existing database
---------------------------------------

To start using migrations with a database that already exists, create a first migration that recreates its schema:

.. code-block:: bash

    sqlite-utils create-migration initial --from-schema creatures.db

This writes a migration that executes the SQL for every table, index, view and trigger in the database, in the order they were created, with ``IF NOT EXISTS`` added to each statement:

.. code-block:: python

    @migrations()
    def initial(db):
        db.execute("""
    CREATE TABLE IF NOT EXISTS "creatures" (
       "id" INTEGER PRIMARY KEY,
       "name" TEXT
    );
    """)
        db.execute("""
    CREATE INDEX IF NOT EXISTS "idx_creatures_name"
        ON "creatures" ("name");
    """)

The SQL is copied exactly from the database's ``sqlite_master`` table, which is why it is not indented. The migration does nothing against the original database, and builds the full schema against an empty one. Only the schema is copied, not rows - a full-text search index created this way starts empty.

Internal ``sqlite_`` tables, the ``_sqlite_migrations`` table and the shadow tables that SQLite creates for virtual tables such as FTS indexes are skipped.

The generated migration is checked in two ways: it is dry run against the source database, where it must not change the schema, and it is applied to an empty in-memory database, where it must recreate the schema exactly. A database that needs an extension such as SpatiaLite will fail the second check - use ``--no-validate`` to skip validation.

The Python equivalent is :func:`~sqlite_utils.migrations.schema_migration_source`, which returns the body of the migration function.

.. _migrations_file:

Editing migration files in Python
---------------------------------

The :class:`~sqlite_utils.migrations.MigrationsFile` class used by these commands can be used directly. It adds code to a migrations file without changing any of the existing lines:

.. code-block:: python

    from sqlite_utils.migrations import MigrationsFile

    file = MigrationsFile("migrations.py")
    file.add_migration(
        "add_weight",
        ['db["creatures"].add_column("weight", float)'],
        migration_set="creatures",  # needed if the file does not exist yet
    )
    file.write()

Migrating from sqlite-migrate
=============================

This system uses the same migration table format as the older `sqlite-migrate <https://github.com/simonw/sqlite-migrate>`__ package. To use existing migration files directly with ``sqlite-utils``, update their import from ``sqlite_migrate`` to ``sqlite_utils``:

.. code-block:: python

    from sqlite_utils import Migrations

    migration = Migrations("creatures")

    @migration()
    def create_table(db):
        db["creatures"].create({"id": int, "name": str}, pk="id")

Python API
==========

.. autoclass:: sqlite_utils.migrations.Migrations
   :members:
   :undoc-members:
   :exclude-members: _Migration, _AppliedMigration

.. autoclass:: sqlite_utils.migrations.DryRunResult
   :members:

.. autofunction:: sqlite_utils.migrations.dry_run

.. autoclass:: sqlite_utils.migrations.DryRun
   :members:

.. autoclass:: sqlite_utils.migrations.MigrationDryRunError

.. autofunction:: sqlite_utils.migrations.schema_migration_source

.. autoclass:: sqlite_utils.migrations.MigrationsFile
   :members: add_migration, append_to_last, source, write, sets, migrations, is_new
