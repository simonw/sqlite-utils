import csv
import io

import pytest

from sqlite_utils import utils


@pytest.mark.parametrize(
    "input,expected,should_be_is",
    [
        ({}, None, True),
        ({"foo": "bar"}, None, True),
        (
            {"content": {"$base64": True, "encoded": "aGVsbG8="}},
            {"content": b"hello"},
            False,
        ),
    ],
)
def test_decode_base64_values(input, expected, should_be_is):
    actual = utils.decode_base64_values(input)
    if should_be_is:
        assert actual is input
    else:
        assert actual == expected


@pytest.mark.parametrize(
    "size,expected",
    (
        (1, [["a"], ["b"], ["c"], ["d"]]),
        (2, [["a", "b"], ["c", "d"]]),
        (3, [["a", "b", "c"], ["d"]]),
        (4, [["a", "b", "c", "d"]]),
    ),
)
def test_chunks(size, expected):
    input = ["a", "b", "c", "d"]
    chunks = list(map(list, utils.chunks(input, size)))
    assert chunks == expected


def test_hash_record():
    expected = "d383e7c0ba88f5ffcdd09be660de164b3847401a"
    assert utils.hash_record({"name": "Cleo", "twitter": "CleoPaws"}) == expected
    assert (
        utils.hash_record(
            {"name": "Cleo", "twitter": "CleoPaws", "age": 7}, keys=("name", "twitter")
        )
        == expected
    )
    assert (
        utils.hash_record({"name": "Cleo", "twitter": "CleoPaws", "age": 7}) != expected
    )


def test_maximize_csv_field_size_limit():
    # Reset to default in case other tests have changed it
    csv.field_size_limit(utils.ORIGINAL_CSV_FIELD_SIZE_LIMIT)
    long_value = "a" * 131073
    long_csv = f"id,text\n1,{long_value}"
    fp = io.BytesIO(long_csv.encode("utf-8"))
    # Using rows_from_file should error
    with pytest.raises(csv.Error):
        rows, _ = utils.rows_from_file(fp, utils.Format.CSV)
        list(rows)
    # But if we call maximize_csv_field_size_limit() first it should be OK:
    utils.maximize_csv_field_size_limit()
    fp2 = io.BytesIO(long_csv.encode("utf-8"))
    rows2, _ = utils.rows_from_file(fp2, utils.Format.CSV)
    rows_list2 = list(rows2)
    assert len(rows_list2) == 1
    assert rows_list2[0]["id"] == "1"
    assert rows_list2[0]["text"] == long_value


@pytest.mark.parametrize(
    "input,expected",
    (
        ({"foo": {"bar": 1}}, {"foo_bar": 1}),
        ({"foo": {"bar": [1, 2, {"baz": 3}]}}, {"foo_bar": [1, 2, {"baz": 3}]}),
        ({"foo": {"bar": 1, "baz": {"three": 3}}}, {"foo_bar": 1, "foo_baz_three": 3}),
    ),
)
def test_flatten(input, expected):
    assert utils.flatten(input) == expected


@pytest.mark.parametrize(
    "input,expected",
    (
        ([], []),
        (["id", "name"], ["id", "name"]),
        (["id", "id"], ["id", "id_2"]),
        (["id", "id", "id"], ["id", "id_2", "id_3"]),
        # A renamed duplicate must not clobber a real column called id_2
        (["id", "id", "id_2"], ["id", "id_3", "id_2"]),
        (["id_2", "id", "id"], ["id_2", "id", "id_3"]),
        (["id", "id", "id_2", "id_2"], ["id", "id_3", "id_2", "id_2_2"]),
    ),
)
def test_dedupe_keys(input, expected):
    assert utils.dedupe_keys(input) == expected


def test_type_tracker_instantiates_value_tracker_once_per_column(monkeypatch):
    created = 0
    orig_init = utils.ValueTracker.__init__

    def counting_init(self):
        nonlocal created
        created += 1
        orig_init(self)

    monkeypatch.setattr(utils.ValueTracker, "__init__", counting_init)
    tracker = utils.TypeTracker()
    rows = [{"id": str(i), "name": f"row {i}", "score": f"{i}.5"} for i in range(50)]
    assert list(tracker.wrap(rows)) == rows
    assert created == 3
    assert tracker.types == {"id": "integer", "name": "text", "score": "float"}


def test_jsonify_if_needed_primitives_and_subclasses():
    import datetime
    import decimal
    import enum
    import uuid
    from sqlite_utils.db import jsonify_if_needed

    class CustomStr(str):
        pass

    class Priority(enum.IntEnum):
        HIGH = 1

    assert jsonify_if_needed("abc") == "abc"
    assert jsonify_if_needed(42) == 42
    assert jsonify_if_needed(3.5) == 3.5
    assert jsonify_if_needed(None) is None
    assert jsonify_if_needed(True) is True
    assert jsonify_if_needed(CustomStr("x")) == "x"
    assert jsonify_if_needed(Priority.HIGH) == 1
    assert jsonify_if_needed(decimal.Decimal("1.25")) == 1.25
    assert jsonify_if_needed({"a": 1}) == '{"a": 1}'
    assert jsonify_if_needed([1, 2]) == "[1, 2]"
    assert jsonify_if_needed((1, 2)) == "[1, 2]"
    assert jsonify_if_needed(datetime.date(2026, 1, 2)) == "2026-01-02"
    assert jsonify_if_needed(datetime.timedelta(seconds=5)) == "0:00:05"
    u = uuid.UUID("12345678-1234-5678-1234-567812345678")
    assert jsonify_if_needed(u) == "12345678-1234-5678-1234-567812345678"
