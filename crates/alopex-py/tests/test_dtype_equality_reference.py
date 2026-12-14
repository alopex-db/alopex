import alopex as ap
import pytest


def dtype_pairs(api):
    return [
        (api.Datetime("ns", "UTC"), api.Datetime),
        (api.Datetime(), api.Datetime("us")),
        (api.Datetime("ns"), api.Datetime("ms")),
        (api.Datetime("ns", "UTC"), api.Datetime("ns")),
        (api.List(api.String), api.List),
        (api.List(api.String), api.List(api.String())),
        (api.List(api.String), api.List(api.Int64)),
        (api.List(api.Datetime), api.List(api.Datetime("ms"))),
        (api.List(api.List), api.List(api.List(api.String))),
        (api.Datetime(), api.List),
        (api.List(api.String), None),
    ]


@pytest.mark.requires_polars
def test_parameterized_dtype_comparisons_and_hash_lookup():
    import polars as pl

    def outcomes(left, right):
        return (left == right, right == left, left != right, right != left,
                hash(left) == hash(right), right in {left}, left in {right})

    for actual, reference in zip(dtype_pairs(ap), dtype_pairs(pl)):
        assert outcomes(*actual) == outcomes(*reference), actual
    for api in (ap, pl):
        assert api.List(api.Datetime).inner is api.Datetime


@pytest.mark.requires_polars
def test_schema_dtypes_match_their_public_families(tmp_path):
    import polars as pl

    path = tmp_path / "typed.parquet"
    pl.DataFrame({"time": [0], "items": [["x"]]},
                 schema={"time": pl.Datetime("us", "UTC"), "items": pl.List(pl.String)}).write_parquet(path)
    for api, frame in ((pl, pl.read_parquet(path)),
                       (ap, ap.LazyFrame.scan_parquet(str(path)).collect())):
        schema = frame.schema
        for dtype, family in [(schema["time"], api.Datetime), (schema["items"], api.List)]:
            assert dtype == family
            assert family == dtype


@pytest.mark.requires_polars
def test_parquet_string_schema_and_values_round_trip(tmp_path):
    import polars as pl

    data = {"text": ["", "é", None, "x" * 40],
            "items": [["", None, "x" * 40], [], None, ["東京"]]}
    path = tmp_path / "strings.parquet"
    pl.DataFrame(data).write_parquet(path)
    frame = ap.LazyFrame.scan_parquet(str(path)).collect()
    assert frame.schema["text"] == ap.String
    assert frame.schema["items"] == ap.List(ap.String)
    assert frame.to_dict(as_series=False) == pl.read_parquet(path).to_dict(as_series=False)
    assert frame.to_dict()["items"].to_list() == data["items"]
