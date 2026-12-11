import sqlite3
from collections.abc import Callable, Iterable, Mapping, Sequence

import click
from pluggy import HookimplMarker, HookspecMarker

from .utils import RowValue

hookspec = HookspecMarker("sqlite_utils")
hookimpl = HookimplMarker("sqlite_utils")

OutputRenderer = Callable[[list[str], Iterable[Sequence[RowValue]]], Iterable[str]]


@hookspec
def register_commands(cli: click.Group) -> None:
    """Register additional CLI commands, e.g. 'sqlite-utils mycommand ...'"""


@hookspec
def prepare_connection(conn: sqlite3.Connection) -> None:
    """Modify SQLite connection in some way e.g. register custom SQL functions"""


@hookspec
def register_output_formats() -> Mapping[str, OutputRenderer]:
    """Return named renderers for the query command's --format option."""
    return {}
