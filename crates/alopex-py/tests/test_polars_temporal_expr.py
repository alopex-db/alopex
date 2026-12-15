from datetime import datetime, timezone

import alopex as ap
import pytest

pl = pytest.importorskip("polars")


def projection(p, data, expression, schema=None):
    return p.DataFrame(data, schema=schema).lazy().select(expression(p.col("ts"))).collect()


def assert_matches(actual, expected):
    assert str(actual.schema["ts"]) == str(expected.schema["ts"])
    assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)


def test_parse_naive_dates_and_year():
    data = {"ts": ["1969-12-31 23:59:59.999999", None, "2024-02-29 00:00:00.123456"]}
    for expression in (lambda e: e.str.to_datetime(), lambda e: e.str.to_datetime().dt.year()):
        assert_matches(projection(ap, data, expression), projection(pl, data, expression))


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
@pytest.mark.parametrize("zone", ["Asia/Tokyo", "America/New_York"])
def test_zone_preserves_instants_and_formats_local_time(unit, zone):
    # Instants straddle New York's 2021 fall-back and a UTC year boundary.
    scale = {"ms": 1000, "us": 1000000, "ns": 1000000000}[unit]
    data = {"ts": [None, -1, 1609459200 * scale, 1636263000 * scale, 1636266600 * scale]}
    expressions = [
        lambda e: e.dt.convert_time_zone(zone),
        lambda e: e.dt.convert_time_zone(zone).dt.to_string("%Y-%m-%d %H:%M:%S %:z"),
        lambda e: e.dt.convert_time_zone(zone).dt.year(),
    ]
    for expr in expressions:
        actual = projection(ap, data, expr, {"ts": ap.Datetime(unit, "UTC")})
        expected = projection(pl, data, expr, {"ts": pl.Datetime(unit, "UTC")})
        assert_matches(actual, expected)


@pytest.mark.parametrize("provider", [pl, ap])
def test_invalid_parse_and_zone_fail(provider):
    with pytest.raises(Exception):
        projection(provider, {"ts": ["2023-02-29 00:00:00"]}, lambda e: e.str.to_datetime())
    with pytest.raises(Exception):
        projection(provider, {"ts": [datetime(2024, 2, 29, tzinfo=timezone.utc)]},
                   lambda e: e.dt.convert_time_zone("Invalid/Zone"))
