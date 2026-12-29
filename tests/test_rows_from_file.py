import io
import json
from io import BytesIO, StringIO

import pytest

from sqlite_utils.utils import Format, RowError, rows_from_file


@pytest.mark.parametrize(
    "input,expected_format",
    (
        (b"id,name\n1,Cleo", Format.CSV),
        (b"id\tname\n1\tCleo", Format.TSV),
        (b'[{"id": "1", "name": "Cleo"}]', Format.JSON),
        (b'\xef\xbb\xbf[{"id": "1", "name": "Cleo"}]', Format.JSON),
        (b'\xef\xbb\xbf{"id": "1", "name": "Cleo"}', Format.JSON),
        (b'\xef\xbb\xbf  \n [{"id": "1", "name": "Cleo"}]', Format.JSON),
        (b"\xef\xbb\xbfid,name\n1,Cleo", Format.CSV),
        (b"\xef\xbb\xbfid\tname\n1\tCleo", Format.TSV),
    ),
)
def test_rows_from_file_detect_format(input, expected_format):
    rows, format = rows_from_file(BytesIO(input))
    assert format == expected_format
    rows_list = list(rows)
    assert rows_list == [{"id": "1", "name": "Cleo"}]


@pytest.mark.parametrize(
    "input",
    (
        b"",
        b" \n\t",
        b"\xef\xbb\xbf",
        b"\xef\xbb\xbf \n\t",
    ),
)
def test_rows_from_file_empty_input(input):
    rows, format = rows_from_file(BytesIO(input))
    assert format == Format.CSV
    assert list(rows) == []


def test_rows_from_file_utf8_bom_multiline_json():
    data = b'\xef\xbb\xbf[\n  {"id": 1, "name": "Cleo"},\n  {"id": 2, "name": "Pancakes"}\n]\n'
    rows, format_used = rows_from_file(BytesIO(data))
    assert format_used == Format.JSON
    assert list(rows) == [{"id": 1, "name": "Cleo"}, {"id": 2, "name": "Pancakes"}]


@pytest.mark.parametrize(
    "input,expected_rows",
    (
        (b'\xef\xbb\xbf{"id": 1}\n{"id": 2}\n', [{"id": 1}, {"id": 2}]),
        (b'\xef\xbb\xbf\n{"id": 1}\n', [{"id": 1}]),
        (b"\xef\xbb\xbf   \r\n" + b'{"id": 1}\r\n', [{"id": 1}]),
        (b"\xef\xbb\xbf", []),
    ),
)
def test_rows_from_file_nl_utf8_bom(input, expected_rows):
    rows, format_used = rows_from_file(BytesIO(input), format=Format.NL)
    assert format_used == Format.NL
    assert list(rows) == expected_rows


def test_rows_from_file_non_utf8_preserves_leading_bytes():
    # In latin-1, 0xef 0xbb 0xbf are literal characters ("ï»¿"), not a BOM
    data = b"\xef\xbb\xbfid,name\n1,Cleo\n"
    rows, format_used = rows_from_file(BytesIO(data), encoding="latin-1")
    assert format_used == Format.CSV
    assert list(rows) == [{"ï»¿id": "1", "name": "Cleo"}]


@pytest.mark.parametrize(
    "ignore_extras,extras_key,expected",
    (
        (True, None, [{"id": "1", "name": "Cleo"}]),
        (False, "_rest", [{"id": "1", "name": "Cleo", "_rest": ["oops"]}]),
        # expected of None means expect an error:
        (False, False, None),
    ),
)
def test_rows_from_file_extra_fields_strategies(ignore_extras, extras_key, expected):
    try:
        rows, _format = rows_from_file(
            BytesIO(b"id,name\r\n1,Cleo,oops"),
            format=Format.CSV,
            ignore_extras=ignore_extras,
            extras_key=extras_key,
        )
        list_rows = list(rows)
    except RowError:
        if expected is None:
            # This is fine,
            return
        else:
            # We did not expect an error
            raise
    assert list_rows == expected


def _ragged_file(delimiter):
    # One row has an extra value. Enough regular rows follow it that
    # csv.Sniffer still detects the delimiter when the format is omitted.
    lines = ["id{d}value", "1{d}10{d}oops"]
    lines.extend(f"{i}{{d}}{i * 10}" for i in range(2, 30))
    return "".join(line.format(d=delimiter) + "\n" for line in lines).encode()


_REGULAR_ROWS = [{"id": str(i), "value": str(i * 10)} for i in range(2, 30)]


@pytest.mark.parametrize(
    "delimiter,format,expected_format",
    (
        (",", Format.CSV, Format.CSV),
        ("\t", Format.TSV, Format.TSV),
        (",", None, Format.CSV),
        ("\t", None, Format.TSV),
    ),
)
@pytest.mark.parametrize(
    "ignore_extras,extras_key,expected_first_row",
    (
        (True, None, {"id": "1", "value": "10"}),
        (False, "_rest", {"id": "1", "value": "10", "_rest": ["oops"]}),
        # expected_first_row of None means expect an error:
        (False, None, None),
    ),
)
def test_rows_from_file_extra_fields_strategies_all_formats(
    delimiter,
    format,
    expected_format,
    ignore_extras,
    extras_key,
    expected_first_row,
):
    rows, format_used = rows_from_file(
        BytesIO(_ragged_file(delimiter)),
        format=format,
        ignore_extras=ignore_extras,
        extras_key=extras_key,
    )
    assert format_used == expected_format
    if expected_first_row is None:
        with pytest.raises(RowError) as ex:
            list(rows)
        assert ex.value.args == (
            "Row {'id': '1', 'value': '10'} contained these extra values: ['oops']",
        )
    else:
        assert list(rows) == [expected_first_row] + _REGULAR_ROWS


@pytest.mark.parametrize(
    "delimiter,format",
    ((",", Format.CSV), ("\t", Format.TSV), (",", None), ("\t", None)),
)
def test_rows_from_file_extras_key_matches_column(delimiter, format):
    # https://github.com/simonw/sqlite-utils/issues/1059
    rows, _ = rows_from_file(
        BytesIO(_ragged_file(delimiter)), format=format, extras_key="value"
    )
    with pytest.raises(RowError) as ex:
        list(rows)
    assert ex.value.args == (
        "extras_key 'value' is already a column name, so the extra values "
        "['oops'] in row {'id': '1', 'value': '10'} cannot be stored under it. "
        "Use a different extras_key.",
    )


@pytest.mark.parametrize(
    "delimiter,format",
    ((",", Format.CSV), ("\t", Format.TSV), (",", None), ("\t", None)),
)
def test_rows_from_file_extras_key_matches_column_no_extras(delimiter, format):
    # A matching extras_key is fine if no row has extra values
    lines = ["id{d}value"] + [f"{i}{{d}}{i * 10}" for i in range(2, 30)]
    content = "".join(line.format(d=delimiter) + "\n" for line in lines).encode()
    rows, _ = rows_from_file(BytesIO(content), format=format, extras_key="value")
    assert list(rows) == _REGULAR_ROWS


@pytest.mark.parametrize(
    "input,format",
    (
        (b"id,name\n1,Cleo", Format.CSV),
        (b"id\tname\n1\tCleo", Format.TSV),
        (b"id,name\n1,Cleo", None),
        (b'[{"id": "1"}]', Format.JSON),
        (b'{"id": "1"}\n', Format.NL),
    ),
)
def test_rows_from_file_ignore_extras_and_extras_key_together(input, format):
    with pytest.raises(ValueError) as ex:
        rows_from_file(
            BytesIO(input), format=format, ignore_extras=True, extras_key="_rest"
        )
    assert ex.value.args == ("Cannot use ignore_extras= and extras_key= together",)


@pytest.mark.parametrize(
    "input,format",
    (
        (b'[{"id": "1", "name": "Cleo"}]', Format.JSON),
        (b'[{"id": "1", "name": "Cleo"}]', None),
        (b'{"id": "1", "name": "Cleo"}\n', Format.NL),
    ),
)
@pytest.mark.parametrize(
    "ignore_extras,extras_key", ((True, None), (False, "_rest"), (False, None))
)
def test_rows_from_file_extra_fields_options_ignored_for_json(
    input, format, ignore_extras, extras_key
):
    # JSON objects have no header row, so there are no extra values to handle
    rows, _ = rows_from_file(
        BytesIO(input),
        format=format,
        ignore_extras=ignore_extras,
        extras_key=extras_key,
    )
    assert list(rows) == [{"id": "1", "name": "Cleo"}]


def test_rows_from_file_error_on_string_io():
    with pytest.raises(TypeError) as ex:
        rows_from_file(StringIO("id,name\r\n1,Cleo"))  # type: ignore[arg-type]
    assert ex.value.args == (
        "rows_from_file() requires a file-like object that supports peek(), such as io.BytesIO",
    )


@pytest.fixture
def buffered_readers(monkeypatch):
    # Keep wrappers alive so these checks cannot pass due to garbage collection.
    readers = []
    original = io.BufferedReader

    def buffered_reader(*args, **kwargs):
        reader = original(*args, **kwargs)
        readers.append(reader)
        return reader

    monkeypatch.setattr(io, "BufferedReader", buffered_reader)
    yield readers
    for reader in readers:
        reader.close()


@pytest.mark.parametrize(
    "content, expected_format, expected_rows",
    [
        (b'[{"id": 1}]', Format.JSON, [{"id": 1}]),
        (b'{"id": 1}', Format.JSON, [{"id": 1}]),
        (b'\xef\xbb\xbf[{"id": 1}]', Format.JSON, [{"id": 1}]),
        (b"[]", Format.JSON, []),
        (b"", Format.CSV, []),
        (b" \n\t", Format.CSV, []),
        (b"\xef\xbb\xbf", Format.CSV, []),
    ],
)
def test_detect_format_closes_eager_reader(
    tmp_path, buffered_readers, content, expected_format, expected_rows
):
    path = tmp_path / "input"
    path.write_bytes(content)
    with path.open("rb") as fp:
        rows, detected = rows_from_file(fp)
        assert detected == expected_format
        assert list(rows) == expected_rows
        assert len(buffered_readers) == 1
        assert buffered_readers[0].closed


@pytest.mark.parametrize("content", [b"[", b'{"id":'])
def test_detect_format_closes_reader_on_invalid_json(
    tmp_path, buffered_readers, content
):
    path = tmp_path / "input.json"
    path.write_bytes(content)
    with path.open("rb") as fp:
        with pytest.raises(json.JSONDecodeError):
            rows_from_file(fp)
        assert len(buffered_readers) == 1
        assert buffered_readers[0].closed


@pytest.mark.parametrize(
    "delimiter, expected_format", [(b",", Format.CSV), (b"\t", Format.TSV)]
)
def test_detect_format_keeps_streaming_reader_open(
    buffered_readers, delimiter, expected_format
):
    content = b"id" + delimiter + b"name\n" + (b"1" + delimiter + b"Cleo\n") * 2000
    rows, detected = rows_from_file(BytesIO(content))
    assert detected == expected_format
    assert len(buffered_readers) == 1
    assert not buffered_readers[0].closed
    assert len(list(rows)) == 2000
    assert buffered_readers[0].closed


@pytest.mark.parametrize(
    "file_bytes,expected_format,expected_rows",
    [
        (
            b'id,v\r\n1,"line1\r\nline2"\r\n',
            Format.CSV,
            [{"id": "1", "v": "line1\r\nline2"}],
        ),
        (
            b'id\tv\r\n1\t"tab1\r\ntab2"\r\n',
            Format.TSV,
            [{"id": "1", "v": "tab1\r\ntab2"}],
        ),
        (
            b'id,v\r\n1,"isolated\rreturn"\r\n',
            Format.CSV,
            [{"id": "1", "v": "isolated\rreturn"}],
        ),
    ],
)
def test_rows_from_file_preserves_carriage_returns_in_quoted_fields(
    file_bytes, expected_format, expected_rows
):
    rows, detected_format = rows_from_file(BytesIO(file_bytes), format=expected_format)
    assert detected_format == expected_format
    assert list(rows) == expected_rows
