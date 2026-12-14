import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("value", [0, -1, 2**32])
@pytest.mark.parametrize("match", [True, False])
def test_integer_fill_selects_columns_and_preserves_values(value, match):
    import alopex as ap
    import polars as pl

    def result(api):
        data = {"i": [1, None], "f": [None, 1.25], "s": [None, "三"], "b": [None, True],
                "items": [None, ["a"]], "all_null": [None, None]}
        frame = api.DataFrame(data, schema={
            "i": api.Int64, "f": api.Float64, "s": api.String, "b": api.Boolean,
            "items": api.List(api.String), "all_null": api.Null,
        })
        filled = frame.fill_null(value, matches_supertype=match)
        assert frame.to_dict(as_series=False) == data
        return [(k, str(t)) for k, t in filled.schema.items()], filled.to_dict(as_series=False)

    assert result(ap) == result(pl)


def test_integer_fill_preserves_chunk_order_and_empty_schema():
    import alopex as ap
    import polars as pl

    def observe(api):
        make = lambda vals: api.DataFrame({"x": vals}, schema={"x": api.Int64})
        multi = api.concat([make([2, None]), make([None, 3])]).fill_null(-1)
        empty = make([]).fill_null(1)
        return multi.to_dict(as_series=False), [(k, str(t)) for k, t in empty.schema.items()]

    assert observe(ap) == observe(pl)


def test_invalid_integer_fill_options():
    import alopex as ap

    frame = ap.DataFrame({"x": [1, None]})
    for keywords in [{}, {"value": 1, "strategy": "zero"}, {"value": 1, "limit": 2}]:
        with pytest.raises(ValueError):
            frame.fill_null(**keywords)
    for value in [True, 1.5, "value"]:
        with pytest.raises(NotImplementedError):
            frame.fill_null(value)


@pytest.mark.parametrize("value", [-1, 2**33])
@pytest.mark.parametrize("match", [False, True])
def test_integer_fill_promotes_parquet_columns(tmp_path, value, match):
    import alopex as ap
    import polars as pl

    path = tmp_path / "typed.parquet"
    pl.DataFrame({
        "unsigned": pl.Series([None, 2], dtype=pl.UInt64),
        "signed": pl.Series([3, None], dtype=pl.Int32),
        "real": pl.Series([None, 0.5], dtype=pl.Float64),
    }).write_parquet(path)
    frames = [ap.LazyFrame.scan_parquet(str(path)).collect(), pl.read_parquet(path)]
    outputs = [f.fill_null(value, matches_supertype=match) for f in frames]
    assert outputs[0].to_dict(as_series=False) == outputs[1].to_dict(as_series=False)
    assert [(k, str(t)) for k, t in outputs[0].schema.items()] == [
        (k, str(t)) for k, t in outputs[1].schema.items()
    ]


def test_negative_fill_rejects_unrepresentable_unsigned_input(tmp_path):
    import alopex as ap
    import polars as pl

    path = tmp_path / "wide.parquet"
    pl.DataFrame({"x": pl.Series([2**63, None], dtype=pl.UInt64)}).write_parquet(path)
    with pytest.raises(pl.exceptions.InvalidOperationError):
        pl.read_parquet(path).fill_null(-1)
    with pytest.raises(ap.AlopexError):
        ap.LazyFrame.scan_parquet(str(path)).collect().fill_null(-1)
