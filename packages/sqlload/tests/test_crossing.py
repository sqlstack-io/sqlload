"""The crossing from table generators into Arrow, through the `sqlload._native.cross` test hook."""

import dataclasses
import enum
import json as stdlib_json
import random
import string
import threading
import time
from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import orjson
import pyarrow as pa
import pytest

import sqlload as sl
from sqlload import _native
from sqlload_api import JsonData

CROSSINGS = ["walk", "serialise"]
TEXT = string.ascii_letters + " \"\\\n\t/é😀"


def random_table(seed: int) -> tuple[list[dict[str, Any]], pa.Schema]:
	"""Random API-shaped rows and the Arrow schema their columns infer to; every column has a value in row 0."""
	rnd = random.Random(seed)
	start = datetime(2026, 1, 1, tzinfo=timezone.utc)
	kinds = {
		"id": (pa.int64(), lambda i: i),
		"score": (pa.float64(), lambda i: rnd.uniform(-1e6, 1e6)),
		"ok": (pa.bool_(), lambda i: rnd.random() < 0.5),
		"name": (pa.string(), lambda i: "".join(rnd.choice(TEXT) for _ in range(rnd.randint(0, 12)))),
		"at": (pa.timestamp("us", tz="UTC"), lambda i: start + timedelta(microseconds=rnd.randint(0, 10**12))),
		"customer": (
			pa.struct([("country", pa.string()), ("tier", pa.int64())]),
			lambda i: {"country": rnd.choice(["GB", "FR"]), "tier": rnd.randint(0, 3)},
		),
		"tags": (pa.list_(pa.string()), lambda i: rnd.sample(["a", "b", "c", "d"], k=rnd.randint(0, 3))),
	}
	columns = list(kinds)[: rnd.randint(3, len(kinds))]
	rows = []
	for i in range(rnd.randint(1, 60)):
		rows.append(
			{
				column: (kinds[column][1](i) if i == 0 or rnd.random() > 0.3 else None)
				for column in columns
			}
		)
	schema = pa.schema([(column, kinds[column][0]) for column in columns])
	return rows, schema


def as_json_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
	"""Rows as an API's JSON would carry them: timestamps as ISO text."""
	return [{key: (value.isoformat() if isinstance(value, datetime) else value) for key, value in row.items()} for row in rows]


def read(source: Any, **options: Any) -> pa.Table:
	return _native.cross(source, **options).read_all()


@pytest.mark.parametrize("seed", range(25))
@pytest.mark.parametrize("crossing", CROSSINGS)
def test_given_the_same_rows_when_yielded_as_each_kind_then_the_tables_are_identical(seed: int, crossing: str) -> None:
	rows, schema = random_table(seed)
	api_rows = as_json_rows(rows)
	batch_rows = random.Random(seed).randint(1, 20)

	def single() -> Iterator[Any]:
		yield from api_rows

	def pages() -> Iterator[Any]:
		for start in range(0, len(api_rows), 7):
			yield api_rows[start : start + 7]

	forms = {
		"dicts": single(),
		"lists": pages(),
		"json": iter([sl.json(stdlib_json.dumps({"items": api_rows}, indent=2), path="items")]),
		"ndjson": iter([sl.ndjson(b"\n".join(orjson.dumps(row) for row in api_rows))]),
		"arrow": iter([pa.Table.from_pylist(rows, schema=schema)]),
	}
	tables = {name: read(form, batch_rows=batch_rows, crossing=crossing) for name, form in forms.items()}

	expected = tables["dicts"]
	for name, table in tables.items():
		assert table.schema.equals(expected.schema, check_metadata=True), name
		assert table.to_pylist() == expected.to_pylist(), name


def test_given_python_values_when_crossed_then_types_follow_the_files_rules() -> None:
	rows = [
		{"i": 1, "f": 1.5, "b": True, "t": "2026-01-02T03:04:05Z", "s": "x", "n": {"z": [1, "a"]}, "big": 2**70, "nan": float("nan"), "inf": float("inf")},
		{"i": 2, "f": 2, "b": None, "t": None, "s": None, "n": None, "big": 1, "nan": None, "inf": float("-inf")},
	]
	for crossing in CROSSINGS:
		table = read(iter(rows), crossing=crossing)
		assert [str(field.type) for field in table.schema] == [
			"int64", "double", "bool", "timestamp[us, tz=UTC]", "string", "string", "string", "double", "double",
		], crossing
		nan, missing = table.column("nan").to_pylist()
		assert nan != nan and missing is None, crossing
		assert table.column("inf").to_pylist() == [float("inf"), float("-inf")], crossing
		assert table.schema.field("n").metadata == {b"sqlload.type": b"json"}
		assert table.column("n").to_pylist() == ['{"z":[1,"a"]}', None]
		assert table.column("big").to_pylist() == [str(2**70), "1"]


def test_given_nan_inside_a_nested_value_when_crossed_then_the_read_fails_naming_the_column_and_row() -> None:
	rows = [{"id": 1, "n": {"z": [1.5]}}, {"id": 2, "n": {"z": [float("nan")]}}]
	for crossing in CROSSINGS:
		with pytest.raises(Exception, match=r"column n: row 2 of a batch holds NaN inside a nested value, which json can't hold") as raised:
			read(iter(rows), crossing=crossing)
		assert 'on_nonfinite = "null"' in str(raised.value), crossing


def test_given_many_single_dicts_when_crossed_then_they_arrive_in_batches_of_batch_rows() -> None:
	for crossing in CROSSINGS:
		sizes = [batch.num_rows for batch in _native.cross(({"a": i} for i in range(1050)), batch_rows=100, crossing=crossing)]
		assert sizes == [100] * 10 + [50]


def test_given_large_pages_and_bytes_when_crossed_then_pages_cross_whole_and_bytes_split_by_batch_rows() -> None:
	pages = [[{"a": i} for i in range(300)]]
	assert [batch.num_rows for batch in _native.cross(iter(pages), batch_rows=100)] == [300]
	data = sl.ndjson(b"\n".join(b'{"a":%d}' % i for i in range(250)))
	assert [batch.num_rows for batch in _native.cross(iter([data]), batch_rows=100)] == [100, 100, 50]


def test_given_a_slow_consumer_when_the_generator_runs_ahead_then_it_pauses() -> None:
	produced = [0]

	def endless() -> Iterator[dict[str, int]]:
		while True:
			produced[0] += 1
			yield {"a": produced[0]}

	stream = _native.cross(endless(), batch_rows=10, max_queued=1, parse_threads=1)
	next(stream)
	time.sleep(0.5)
	ahead = produced[0]
	time.sleep(0.2)
	assert ahead == produced[0]
	assert ahead < 1_000


def test_given_large_bytes_when_rust_parses_them_then_another_python_thread_keeps_running() -> None:
	data = sl.ndjson(b"\n".join(orjson.dumps({"id": i, "name": f"row {i}", "meta": {"k": i}}) for i in range(300_000)))
	ticks = [0]
	stop = threading.Event()

	def tick() -> None:
		while not stop.is_set():
			ticks[0] += 1

	ticker = threading.Thread(target=tick)
	ticker.start()
	started = time.perf_counter()
	table = read(iter([data]), parse_threads=1)
	elapsed = time.perf_counter() - started
	stop.set()
	ticker.join()
	assert table.num_rows == 300_000
	assert ticks[0] / elapsed > 100_000


def test_given_a_generator_that_raises_when_crossed_then_its_exception_propagates() -> None:
	class SourceDown(Exception):
		pass

	def failing() -> Iterator[dict[str, int]]:
		yield {"a": 1}
		raise SourceDown("the API returned 503")

	for crossing in CROSSINGS:
		with pytest.raises(SourceDown, match="503"):
			read(failing(), crossing=crossing)


@pytest.mark.parametrize(
	("items", "error", "message"),
	[
		([b'{"a":1}'], TypeError, r"yielded a bytes.*sl\.json"),
		([42], TypeError, "yielded a int"),
		([[{"a": 1}, 2]], TypeError, "row 1 of a yielded batch is a int"),
		([{1: "a"}], TypeError, "dict keys must be str"),
		([sl.ndjson(b'{"a":1}\n{"a":')], ValueError, "line 2"),
		([sl.json(b'{"data":{}}', path="data.items")], ValueError, 'data has no key "items"'),
	],
)
def test_given_bad_items_when_crossed_then_the_error_says_what_and_where(items: list[Any], error: type[Exception], message: str) -> None:
	with pytest.raises(error, match=message):
		read(iter(items), crossing="walk")


def test_given_json_data_when_constructed_then_ndjson_takes_no_path() -> None:
	assert sl.json("[]", path="items").path == "items"
	assert sl.ndjson(memoryview(b"{}")).lines
	with pytest.raises(ValueError, match="NDJSON"):
		JsonData(b"", lines=True, path="items")


def test_given_polars_and_pandas_frames_when_crossed_then_they_match_pyarrow() -> None:
	polars = pytest.importorskip("polars")
	pandas = pytest.importorskip("pandas")
	data = {"id": [1, 2, 3], "name": ["a", None, "c"], "score": [0.5, 1.5, None]}
	expected = read(iter([pa.table(data)]))
	assert read(iter([polars.DataFrame(data)])).equals(expected)
	assert read(iter([pandas.DataFrame(data)])).to_pylist() == expected.to_pylist()
	assert read(iter([pa.record_batch(data)])).equals(expected)


class Colour(enum.Enum):
	RED = "red"
	NESTED = {"code": 7}


@dataclasses.dataclass
class Point:
	x: int
	label: Colour
	_hidden: int = 0


def numpy_rows() -> list[dict[str, Any]]:
	"""Rows of values orjson has its own rules for: numpy scalars, enums, dataclasses, dates and decimals, also nested."""
	np = pytest.importorskip("numpy")
	london = timezone(timedelta(hours=1))
	return [
		{
			"i": np.int64(i),
			"f": np.float64(i + 0.5),
			"f32": np.float32(0.1),
			"b": np.bool_(i % 2 == 0),
			"u": np.uint64(2**64 - 1),
			"colour": Colour.RED,
			"point": Point(i, Colour.NESTED),
			"at": datetime(2026, 1, 2, 3, 4, 5, 123, tzinfo=london),
			"naive": datetime(2026, 1, 2, 3, 4, 5),
			"day": date(2026, 1, 2),
			"price": Decimal("1.10"),
			"nested": {"n": np.int64(i), "c": Colour.RED, "d": date(2026, 1, 2), "p": Decimal("2.50"), "a": np.array([1.5, 2.0], dtype=np.float32)},
			"inf": np.float64("-inf"),
			"when": np.datetime64("2021-01-01T00:00:00.123456789"),
		}
		for i in range(5)
	]


def test_given_orjson_typed_values_when_walked_or_serialised_then_the_tables_are_identical() -> None:
	rows = numpy_rows()
	walked = read(iter(rows), crossing="walk")
	assert read(iter(rows), crossing="serialise").equals(walked, check_metadata=True)
	types = {field.name: str(field.type) for field in walked.schema}
	assert types["i"] == "int64" and types["f"] == "double" and types["b"] == "bool"
	assert types["at"] == "timestamp[us, tz=UTC]"
	assert walked.column("f32").to_pylist()[0] == 0.1
	assert types["inf"] == "double" and walked.column("inf").to_pylist()[0] == float("-inf")
	assert walked.column("colour").to_pylist()[0] == "red"
	assert walked.column("point").to_pylist()[0] == '{"x":0,"label":{"code":7}}'
	assert walked.column("price").to_pylist()[0] == Decimal("1.10")
	assert types["price"] == "decimal128(21, 2)" and types["day"] == "date32[day]" and types["naive"] == "timestamp[us]"
	assert walked.column("day").to_pylist()[0] == date(2026, 1, 2)
	assert walked.column("naive").to_pylist()[0] == datetime(2026, 1, 2, 3, 4, 5)
	assert walked.column("nested").to_pylist()[0] == '{"n":0,"c":"red","d":"2026-01-02","p":"2.50","a":[1.5,2.0]}'


def test_given_a_batch_orjson_refuses_when_serialised_then_the_stream_types_as_if_walked() -> None:
	rows = numpy_rows()
	rows[3]["huge"] = 2**65
	options = {"batch_rows": 2, "parse_threads": 1}
	serialised = read(iter(rows), crossing="serialise", **options)
	assert serialised.equals(read(iter(rows), crossing="walk", **options), check_metadata=True)
	assert serialised.column("huge").to_pylist() == [None, None, None, str(2**65), None]


@pytest.mark.parametrize("crossing", CROSSINGS)
def test_given_one_dict_reused_for_every_row_when_crossed_then_each_row_keeps_its_values(crossing: str) -> None:
	def reused() -> Iterator[dict[str, int]]:
		row: dict[str, int] = {}
		for i in range(25):
			row["a"] = i
			yield row

	assert read(reused(), batch_rows=10, crossing=crossing).column("a").to_pylist() == list(range(25))


@pytest.mark.parametrize("crossing", CROSSINGS)
def test_given_the_same_dicts_refilled_for_every_page_when_crossed_then_each_row_keeps_its_values(crossing: str) -> None:
	def pages() -> Iterator[list[dict[str, int]]]:
		page: list[dict[str, int]] = [{}, {}, {}]
		for number in range(4):
			for position, row in enumerate(page):
				row["a"] = number * 3 + position
			yield page

	assert read(pages(), batch_rows=10, crossing=crossing).column("a").to_pylist() == list(range(12))


class Cursor:
	"""An iterator that is its own iterator, like a database cursor."""

	def __init__(self) -> None:
		self.rows = iter([{"a": 1}, {"a": 2}])
		self.closed = threading.Event()

	def __iter__(self) -> "Cursor":
		return self

	def __next__(self) -> dict[str, int]:
		return next(self.rows)

	def close(self) -> None:
		self.closed.set()


def test_given_an_iterator_passed_directly_when_the_read_ends_then_it_is_closed() -> None:
	cursor = Cursor()
	assert read(cursor).column("a").to_pylist() == [1, 2]
	assert cursor.closed.wait(2)


@pytest.mark.parametrize("site", ["producer", "parser"])
@pytest.mark.parametrize("crossing", CROSSINGS)
def test_given_a_crossing_thread_that_panics_when_read_then_the_read_fails(site: str, crossing: str) -> None:
	rows = ({"a": i} for i in range(100))
	with pytest.raises(ValueError, match=f"panicked: injected {site} panic"):
		read(rows, batch_rows=10, crossing=crossing, panic_at=site)


@pytest.mark.parametrize(("max_queued", "parse_threads"), [(1, 1), (4, 1), (2, 3), (4, 4)])
def test_given_a_slow_consumer_when_the_generator_runs_ahead_then_queued_batches_stay_within_the_bound(max_queued: int, parse_threads: int) -> None:
	yielded = [0]

	def endless() -> Iterator[dict[str, int]]:
		while True:
			yielded[0] += 1
			yield {"a": yielded[0]}

	stream = _native.cross(endless(), batch_rows=10, max_queued=max_queued, parse_threads=parse_threads)
	consumed = next(stream).num_rows
	time.sleep(0.5)
	bound = max_queued + parse_threads
	assert stream.stats()["batches"] - 1 <= bound
	assert yielded[0] - consumed <= (bound + 1) * 10


def test_given_a_consumer_that_stops_early_when_dropped_then_the_generator_is_closed() -> None:
	closed = threading.Event()

	def endless() -> Iterator[dict[str, int]]:
		try:
			while True:
				yield {"a": 1}
		finally:
			closed.set()

	stream = _native.cross(endless(), batch_rows=10, max_queued=1, parse_threads=1)
	next(stream)
	del stream
	assert closed.wait(2)


def test_given_a_generator_that_finishes_when_read_then_the_stream_ends_and_stays_ended() -> None:
	stream = _native.cross(iter([{"a": 1}]))
	assert [batch.num_rows for batch in stream] == [1]
	assert list(stream) == []


@pytest.mark.parametrize("crossing", CROSSINGS)
@pytest.mark.parametrize(
	("values", "expected_type", "expected_values"),
	[
		pytest.param([Decimal("12.50"), Decimal("-3.125")], "decimal128(22, 3)", [Decimal("12.500"), Decimal("-3.125")], id="the larger scale"),
		pytest.param([Decimal("1.5"), 7], "decimal128(20, 1)", [Decimal("1.5"), Decimal("7.0")], id="an int joins a decimal"),
		pytest.param([Decimal("1." + "1" * 37), Decimal("123")], "string", ["1." + "1" * 37, "123"], id="wider than 38 digits is text"),
		pytest.param([Decimal("NaN"), Decimal("2")], "decimal128(19, 0)", [None, Decimal("2")], id="NaN is NULL"),
		pytest.param([Decimal("0.12345678901234567890")], "decimal128(38, 20)", [Decimal("0.12345678901234567890")], id="a large scale keeps 38 digits"),
	],
)
def test_given_decimals_when_crossed_then_the_column_holds_every_value_exactly(crossing: str, values: list[Any], expected_type: str, expected_values: list[Any]) -> None:
	table = read(iter([{"v": value} for value in values]), crossing=crossing)
	assert str(table.schema.field("v").type) == expected_type
	assert table.column("v").to_pylist() == expected_values


@pytest.mark.parametrize("crossing", CROSSINGS)
def test_given_bytes_when_crossed_then_they_load_as_binary_or_base64_text(crossing: str) -> None:
	rows = [
		{"blob": b"\x00\xffhi", "mixed": b"\x01", "nested": {"b": b"\x02"}},
		{"blob": bytearray(b"\x7f"), "mixed": "text", "nested": None},
		{"blob": memoryview(b"ab"), "mixed": None, "nested": None},
		{"blob": None, "mixed": None, "nested": None},
	]
	table = read(iter(rows), crossing=crossing)
	assert str(table.schema.field("blob").type) == "binary"
	assert table.column("blob").to_pylist() == [b"\x00\xffhi", b"\x7f", b"ab", None]
	assert table.column("mixed").to_pylist() == ["AQ==", "text", None, None]
	assert table.column("nested").to_pylist() == ['{"b":"Ag=="}', None, None, None]


def test_given_fields_when_json_and_ndjson_cross_then_only_those_values_load_renamed() -> None:
	rows = [{"id": 1, "code": "A1", "address": {"city": "Leeds"}, "updated-at": "2026-01-02T03:04:05Z", "noise": True}, {"id": 2, "code": "B2"}]
	fields = {"id": "$.id", "account_code": "$.code", "city": "$.address.city", "updated_at": sl.field("$.updated-at")}
	forms = {
		"json": sl.json(stdlib_json.dumps({"data": {"items": rows}}), path="data.items", fields=fields, keep_record="raw"),
		"ndjson": sl.ndjson(b"\n".join(orjson.dumps(row) for row in rows), fields=fields, keep_record="raw"),
	}
	for name, data in forms.items():
		table = read(iter([data]))
		assert table.column_names == ["id", "account_code", "city", "updated_at", "raw"], name
		assert str(table.schema.field("updated_at").type) == "timestamp[us, tz=UTC]", name
		assert [stdlib_json.loads(raw) for raw in table.column("raw").to_pylist()] == rows, name
		assert table.drop_columns(["raw", "updated_at"]).to_pylist() == [
			{"id": 1, "account_code": "A1", "city": "Leeds"},
			{"id": 2, "account_code": "B2", "city": None},
		], name


@pytest.mark.parametrize(
	("make", "expected_text"),
	[
		(lambda: sl.ndjson(b"", keep_record="raw"), "keep_record needs fields"),
		(lambda: sl.json(b"[]", fields={"id": 1}), "takes a path such as"),
		(lambda: sl.json(b"[]", fields={1: "$.id"}), "names columns with text"),
		(lambda: sl.json(b"[]", fields={"id": sl.field("$.id", required="yes")}), "required takes True or False"),
		(lambda: sl.json(b"[]", fields=[("id", "$.id")]), "fields takes a mapping"),
	],
	ids=["keep-record-alone", "path-not-text", "name-not-text", "required-not-bool", "fields-not-a-mapping"],
)
def test_given_bad_fields_when_building_json_data_then_it_fails_at_once(make: Any, expected_text: str) -> None:
	with pytest.raises((ValueError, TypeError), match=expected_text):
		make()


@pytest.mark.parametrize(
	("item", "expected_text"),
	[
		(sl.json(b"[]", fields={"id": "id"}), 'field path "id" is not a path'),
		(sl.ndjson(b"{}", fields={"items": "$.items[*]"}), "uses the wildcard"),
	],
	ids=["path-without-root", "wildcard"],
)
def test_given_a_field_path_the_engine_refuses_when_its_json_data_crosses_then_the_read_fails_naming_it(item: Any, expected_text: str) -> None:
	with pytest.raises(ValueError, match=expected_text):
		read(iter([item]))


def test_given_a_required_field_when_a_row_lacks_it_then_the_read_fails_naming_the_row() -> None:
	with pytest.raises(ValueError, match="row 2: field id needs a value at \\$.id"):
		read(iter([sl.ndjson(b'{"id":1}\n{"other":2}', fields={"id": sl.field("$.id", required=True)})]))


@pytest.mark.parametrize(
	"columns",
	[
		{"id": [1, 2, 3], "empty": [None, None, None]},
		{"id": [1, 2], "nested": [{"a": None, "b": 1}, {"a": None, "b": 2}]},
		{"id": [1, 2], "items": [[None], [None, None]]},
	],
	ids=["top-level", "in a struct", "in a list"],
)
def test_given_a_polars_frame_with_an_all_null_column_when_crossed_then_it_matches_arrow_cpp(columns: dict[str, Any]) -> None:
	polars = pytest.importorskip("polars")
	frame = polars.DataFrame(columns)
	assert "Null" in str(frame.schema), frame.schema
	assert read(iter([frame])).equals(read(iter([pa.table(frame)])))


def test_given_a_table_whose_list_items_are_declared_non_nullable_but_hold_nulls_when_crossed_then_it_loads_as_given() -> None:
	items = pa.list_(pa.field("item", pa.int64(), nullable=False))
	table = pa.table({"items": pa.array([[1, None], [2]], type=items)})
	assert read(iter([table])).column("items").to_pylist() == ["[1,null]", "[2]"]


@pytest.mark.parametrize(
	("method", "capsules", "expected_text"),
	[
		("__arrow_c_stream__", lambda batch: batch.schema.__arrow_c_schema__(), "Expected __arrow_c_stream__ to return a arrow_array_stream capsule"),
		("__arrow_c_array__", lambda batch: batch.__arrow_c_array__()[::-1], "Expected __arrow_c_array__ to return a arrow_schema capsule"),
	],
	ids=["stream", "array"],
)
def test_given_an_object_exporting_the_wrong_capsule_when_crossed_then_the_read_fails_with_a_type_error(method: str, capsules: Any, expected_text: str) -> None:
	batch = pa.record_batch({"id": [1]})
	item = type("WrongCapsule", (), {method: lambda self: capsules(batch)})()
	with pytest.raises(TypeError, match=expected_text):
		read(iter([item]))
