# flake8: noqa
import pytest
import sys
import weakref
import gc
from unittest.mock import MagicMock, call
from sqlite_utils.utils import sqlite3


def test_register_function(fresh_db):
    @fresh_db.register_function
    def reverse_string(s):
        return "".join(reversed(list(s)))

    result = fresh_db.execute('select reverse_string("hello")').fetchone()[0]
    assert result == "olleh"


def test_register_function_custom_name(fresh_db):
    @fresh_db.register_function(name="revstr")
    def reverse_string(s):
        return "".join(reversed(list(s)))

    result = fresh_db.execute('select revstr("hello")').fetchone()[0]
    assert result == "olleh"


def test_register_function_multiple_arguments(fresh_db):
    @fresh_db.register_function
    def a_times_b_plus_c(a, b, c):
        return a * b + c

    result = fresh_db.execute("select a_times_b_plus_c(2, 3, 4)").fetchone()[0]
    assert result == 10


def test_register_function_deterministic(fresh_db):
    @fresh_db.register_function(deterministic=True)
    def to_lower(s):
        return s.lower()

    result = fresh_db.execute("select to_lower('BOB')").fetchone()[0]
    assert result == "bob"


def test_register_function_deterministic_tries_again_if_exception_raised(fresh_db):
    # Save the original connection so we can close it later
    original_conn = fresh_db.conn
    fresh_db.conn = MagicMock()
    fresh_db.conn.create_function = MagicMock()

    try:

        @fresh_db.register_function(deterministic=True)
        def to_lower_2(s):
            return s.lower()

        fresh_db.conn.create_function.assert_called_with(
            "to_lower_2", 1, to_lower_2, deterministic=True
        )

        first = True

        def side_effect(*args, **kwargs):
            # Raise exception only first time this is called
            nonlocal first
            if first:
                first = False
                raise sqlite3.NotSupportedError()

        # But if sqlite3.NotSupportedError is raised, it tries again
        fresh_db.conn.create_function.reset_mock()
        fresh_db.conn.create_function.side_effect = side_effect

        @fresh_db.register_function(deterministic=True)
        def to_lower_3(s):
            return s.lower()

        # Should have been called once with deterministic=True and once without
        assert fresh_db.conn.create_function.call_args_list == [
            call("to_lower_3", 1, to_lower_3, deterministic=True),
            call("to_lower_3", 1, to_lower_3),
        ]
    finally:
        # Close the original connection that was replaced with the mock
        original_conn.close()


def test_register_function_replace(fresh_db):
    @fresh_db.register_function()
    def one():  # pyright: ignore[reportRedeclaration]
        return "one"

    assert "one" == fresh_db.execute("select one()").fetchone()[0]

    # This will silently fail to replaec the function
    @fresh_db.register_function()
    def one():  # pyright: ignore[reportRedeclaration]
        return "two"

    assert "one" == fresh_db.execute("select one()").fetchone()[0]

    # This will replace it
    @fresh_db.register_function(replace=True)
    def one():  # pyright: ignore[reportRedeclaration]
        return "two"

    assert "two" == fresh_db.execute("select one()").fetchone()[0]


def test_unregister_function(fresh_db):
    def increment(x):
        return x + 1

    callback = weakref.ref(increment)
    fresh_db.register_function(increment)
    del increment
    assert callback() is not None
    fresh_db.register_function(lambda x, y: x + y, name="increment")
    assert fresh_db.execute("select increment(10)").fetchone()[0] == 11
    fresh_db.unregister_function("increment", 1)
    fresh_db.unregister_function("increment", 1)
    # SQLite must release the callback even if no replacement is registered.
    gc.collect()
    assert callback() is None
    assert fresh_db.execute("select increment(10, 5)").fetchone()[0] == 15
    fresh_db.register_function(lambda x: x + 2, name="increment")
    assert fresh_db.execute("select increment(10)").fetchone()[0] == 12


def test_unregister_ignores_external_function(fresh_db):
    fresh_db.conn.create_function("external", 0, lambda: 42)
    fresh_db.unregister_function("external", 0)
    assert fresh_db.execute("select external()").fetchone()[0] == 42
