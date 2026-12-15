from datetime import date, datetime, timedelta, timezone

import alopex as ap
import pytest

pl = pytest.importorskip("polars")


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
@pytest.mark.parametrize("zone", [None, "UTC", "America/New_York"])
def test_timestamp_public_values_and_schema_round_trip(unit, zone, tmp_path):
    # Include a negative subsecond, epoch, null and the repeated local hour.
    scale = {"ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}[unit]
    ticks = [-1, 0, None, 1636263000 * scale, 1636266600 * scale]
    ref = pl.DataFrame({"ts": ticks}, schema={"ts": pl.Datetime(unit, zone)})
    path = tmp_path / "timestamps.parquet"
    ref.write_parquet(path)
    source = ap.LazyFrame.scan_parquet(str(path)).collect()
    expected = ref.to_dict(as_series=False)
    for frame in (source, ap.DataFrame({"ts": ticks}, schema=source.schema),
                  ap.DataFrame(expected, schema=source.schema)):
        assert frame.schema["ts"] == ap.Datetime(unit, zone)
        values = frame.to_dict(as_series=False)
        assert values == expected
        assert frame.to_dict()["ts"].to_list() == expected["ts"]
        for value, reference in zip(values["ts"], expected["ts"]):
            if value is not None:
                assert type(value) is datetime
                if zone is not None:
                    assert value.tzinfo.key == reference.tzinfo.key == zone
                assert value.fold == reference.fold
                assert value.utcoffset() == reference.utcoffset()


@pytest.mark.parametrize("value", [datetime(1969, 12, 31, 23, 59, 59, 999999),
                                   datetime(2024, 1, 1, tzinfo=timezone(timedelta(hours=3)))])
def test_inferred_timestamp_values(value):
    data = {"ts": [None, value]}
    actual, reference = ap.DataFrame(data), pl.DataFrame(data)
    assert str(actual.schema["ts"]) == str(reference.schema["ts"])
    assert actual.to_dict(as_series=False) == reference.to_dict(as_series=False)


@pytest.mark.parametrize("first", [True, False])
@pytest.mark.parametrize("lazy", [False, True])
def test_false_filter_short_circuits_unresolved_expression(first, lazy):
    for api in (ap, pl):
        frame = api.DataFrame({"x": [1, 2]})
        missing = api.col("missing")
        args = (False, missing) if first else (missing, False)
        filtered = frame.lazy().filter(*args).collect() if lazy else frame.filter(*args)
        assert filtered.schema == frame.schema
        assert filtered.to_dict(as_series=False) == {"x": []}


def test_false_filter_order_for_invalid_python_objects():
    for api in (ap, pl):
        frame = api.DataFrame({"x": [1]})
        assert frame.filter(False, object()).height == 0
        with pytest.raises((TypeError, ValueError)):
            frame.filter(object(), False)


@pytest.mark.parametrize("values", [[], [None], [date.min, None, date(2024, 2, 29), date.max]])
def test_date32_constructor_schema_and_values(values):
    for explicit in ([True, False] if any(values) else [True]):
        reference = pl.DataFrame({"d": values}, schema={"d": pl.Date} if explicit else None)
        actual = ap.DataFrame({"d": values}, schema={"d": ap.Date} if explicit else None)
        assert str(actual.schema["d"]) == str(reference.schema["d"])
        assert actual.to_dict(as_series=False) == reference.to_dict(as_series=False)
