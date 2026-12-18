.. _plugin_directory:

Plugin directory
================

These plugins add commands and SQL functions to sqlite-utils. They are
distributed separately; see each plugin's documentation for supported
versions and any platform-specific dependencies.

Install and inspect a plugin
----------------------------

For example, install the date utility plugin and run a query against an
in-memory database:

.. code-block:: bash

    sqlite-utils install sqlite-utils-dateutil
    sqlite-utils plugins
    sqlite-utils memory "select dateutil_parse('2024-01-02') as parsed"

See :ref:`plugins` for how plugins are loaded and how to build your own.

Interactive shells
------------------

* `sqlite-utils-litecli <https://github.com/simonw/sqlite-utils-litecli>`__
  adds a SQL shell with highlighting and autocompletion.
* `sqlite-utils-shell <https://github.com/simonw/sqlite-utils-shell>`__
  opens a simple interactive shell for a database file or an in-memory database.

Database operations
-------------------

* `sqlite-migrate <https://github.com/simonw/sqlite-migrate>`__ manages schema
  changes through the ``sqlite-utils migrate`` command.
* `sqlite-utils-fast-fks <https://github.com/simonw/sqlite-utils-fast-fks>`__
  adds a command for the legacy, faster foreign-key update method.
* `sqlite-utils-move-tables <https://github.com/simonw/sqlite-utils-move-tables>`__
  moves selected tables from one database to another.

Data analysis and SQL functions
-------------------------------

* `sqlite-utils-dateutil <https://github.com/simonw/sqlite-utils-dateutil>`__
  makes date parsing available in SQL.
* `sqlite-utils-jq <https://github.com/simonw/sqlite-utils-jq>`__
  runs jq expressions against JSON values inside SQL queries.
* `sqlite-utils-ml <https://github.com/rclement/sqlite-utils-ml>`__
  trains models and runs predictions from SQLite.

Alex Garcia's `SQLite extension ecosystem <https://github.com/asg017/sqlite-ecosystem>`__
also provides sqlite-utils packages:

* `sqlite-utils-sqlite-regex <https://pypi.org/project/sqlite-utils-sqlite-regex/>`__: regular expressions.
* `sqlite-utils-sqlite-path <https://pypi.org/project/sqlite-utils-sqlite-path/>`__: filesystem path operations.
* `sqlite-utils-sqlite-url <https://pypi.org/project/sqlite-utils-sqlite-url/>`__: URL parsing.
* `sqlite-utils-sqlite-ulid <https://pypi.org/project/sqlite-utils-sqlite-ulid/>`__: ULID functions.
* `sqlite-utils-sqlite-lines <https://pypi.org/project/sqlite-utils-sqlite-lines/>`__: line-oriented text.
* `sqlite-utils-sqlite-jsonschema <https://pypi.org/project/sqlite-utils-sqlite-jsonschema/>`__: JSON Schema validation.
* `sqlite-utils-sqlite-tg <https://pypi.org/project/sqlite-utils-sqlite-tg/>`__: geospatial queries.
