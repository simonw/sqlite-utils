"""
Describe a Python API call once, so it can either be run or rendered as
Python source for a migration. Used by ``sqlite-utils ... --record``.
"""

import inspect
import math
import re
from dataclasses import dataclass, field
from typing import Any

from sqlite_utils.db import Database, DescIndex, Table, View
from sqlite_utils.migrations import _render_str

DESC_INDEX_IMPORT = "from sqlite_utils.db import DescIndex"

# Leaves room for the four spaces of a migration function body
DEFAULT_WIDTH = 84

_RECEIVER_CLASSES: dict[str, type] = {
    "db": Database,
    "db.table": Table,
    "db.view": View,
}


class UnrecordableValue(TypeError):
    "A value that cannot be rendered as a Python literal"


def render_value(value: Any) -> str:
    """
    Render a value as Python source.

    Supports ``str``, ``int``, ``float``, ``bool``, ``None``, ``bytes``,
    ``DescIndex`` and lists, tuples, dicts and sets of those.

    :raises UnrecordableValue: for any other type
    """
    if isinstance(value, DescIndex):
        return f"DescIndex({_render_str(str(value))})"
    if value is None or isinstance(value, bool):
        return repr(value)
    if type(value) is int or type(value) is bytes:
        return repr(value)
    if type(value) is float:
        if not math.isfinite(value):
            raise UnrecordableValue(f"Cannot record non-finite float {value!r}")
        return repr(value)
    if type(value) is str:
        return _render_str(value)
    if isinstance(value, list):
        return "[" + ", ".join(render_value(v) for v in value) + "]"
    if isinstance(value, tuple):
        if len(value) == 1:
            return "(" + render_value(value[0]) + ",)"
        return "(" + ", ".join(render_value(v) for v in value) + ")"
    if isinstance(value, dict):
        return (
            "{"
            + ", ".join(
                f"{render_value(k)}: {render_value(v)}" for k, v in value.items()
            )
            + "}"
        )
    if isinstance(value, (set, frozenset)):
        if not value:
            return "set()"
        return "{" + ", ".join(sorted(render_value(v) for v in value)) + "}"
    raise UnrecordableValue(
        f"Cannot record a value of type {type(value).__name__}: {value!r}"
    )


def _contains_desc_index(value: Any) -> bool:
    if isinstance(value, DescIndex):
        return True
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(_contains_desc_index(v) for v in value)
    if isinstance(value, dict):
        return any(
            _contains_desc_index(k) or _contains_desc_index(v) for k, v in value.items()
        )
    return False


def _is_default(value: Any, default: Any) -> bool:
    if default is inspect.Parameter.empty:
        return False
    if value is default:
        return True
    return type(value) is type(default) and value == default


@dataclass
class Call:
    """
    A single call to the sqlite-utils Python API, for example
    ``db.table("creatures").add_column("weight", "float")``.
    """

    #: ``"db"``, ``"db.table"`` or ``"db.view"``
    receiver: str
    #: Arguments for the receiver, e.g. ``("creatures",)`` for ``db.table("creatures")``
    receiver_args: tuple = ()
    method: str = ""
    args: tuple = ()
    kwargs: dict = field(default_factory=dict)
    imports: frozenset[str] = frozenset()
    transactional: bool = True

    def target(self, db: Database) -> Any:
        if self.receiver == "db":
            return db
        _, attr = self.receiver.split(".", 1)
        return getattr(db, attr)(*self.receiver_args)

    def run(self, db: Database) -> Any:
        "Execute this call against a database"
        return getattr(self.target(db), self.method)(*self.args, **self.kwargs)

    def rendered_kwargs(self) -> dict[str, Any]:
        "Keyword arguments that differ from the defaults in the method signature"
        cls = _RECEIVER_CLASSES[self.receiver]
        parameters = inspect.signature(getattr(cls, self.method)).parameters
        return {
            key: value
            for key, value in self.kwargs.items()
            if key not in parameters or not _is_default(value, parameters[key].default)
        }

    def required_imports(self) -> frozenset[str]:
        "Import statements the rendered source needs"
        imports = set(self.imports)
        if _contains_desc_index(self.args) or _contains_desc_index(self.kwargs):
            imports.add(DESC_INDEX_IMPORT)
        return frozenset(imports)

    def render(self, width: int = DEFAULT_WIDTH) -> str:
        """
        Python source for this call. Calls longer than ``width`` characters
        are split one argument per line.
        """
        receiver = self.receiver
        if self.receiver != "db":
            receiver += "({})".format(
                ", ".join(render_value(a) for a in self.receiver_args)
            )
        arguments = [render_value(a) for a in self.args] + [
            f"{key}={render_value(value)}"
            for key, value in self.rendered_kwargs().items()
        ]
        prefix = f"{receiver}.{self.method}("
        one_line = prefix + ", ".join(arguments) + ")"
        if len(one_line) <= width or not arguments:
            return one_line
        return prefix + "\n" + "".join(f"    {a},\n" for a in arguments) + ")"


def migration_name(*parts: str) -> str:
    """
    Build a default migration name from parts, for example
    ``migration_name("add_column", "creatures", "weight")``.
    """
    name = "_".join(parts).lower()
    name = re.sub(r"\W+", "_", name).strip("_")
    return name or "migration"
