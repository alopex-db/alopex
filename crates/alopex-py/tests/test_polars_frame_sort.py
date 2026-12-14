import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("descending", [False, True])
@pytest.mark.parametrize("nulls_last", [False, True])
@pytest.mark.parametrize("keys", [[], [2, None, 1, 2, None]])
def test_named_column_sort_matches_polars(keys, descending, nulls_last):
    import alopex as ap
    import polars as pl

    def observe(api):
        columns = {"key": keys, "position": list(range(len(keys)))}
        frame = api.DataFrame(columns, schema={"key": api.Int64, "position": api.Int64})
        result = frame.sort("key", descending=descending, nulls_last=nulls_last, maintain_order=True)
        assert frame.to_dict(as_series=False) == columns
        return [(k, str(t)) for k, t in result.schema.items()], result.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


def test_sort_named_column_across_batches():
    import alopex as ap
    import polars as pl

    def observe(api):
        frame = api.concat([api.DataFrame({"k": [3, None]}), api.DataFrame({"k": [2, 1]})])
        return frame.sort("k").to_dict(as_series=False)

    assert observe(ap) == observe(pl)


def test_string_sort_on_parquet_and_missing_key_on_empty(tmp_path):
    import alopex as ap
    import polars as pl

    path = tmp_path / "strings.parquet"
    pl.DataFrame({"name": ["三", None, "a", "三"], "i": [0, 1, 2, 3]}).write_parquet(path)
    frames = [ap.LazyFrame.scan_parquet(str(path)).collect(), pl.read_parquet(path)]
    assert frames[0].sort("name", maintain_order=True).to_dict(as_series=False) == (
        frames[1].sort("name", maintain_order=True).to_dict(as_series=False)
    )
    with pytest.raises(ap.AlopexError, match="missing"):
        ap.DataFrame({"k": []}).sort("missing")


@pytest.mark.parametrize("descending", [False, True])
def test_float_tie_order_matches_polars(descending):
    import alopex as ap
    import polars as pl

    keys = [float("nan"), -0.0, 0.0, -float("nan"), -1.0, 1.0, None]

    def rows(api):
        frame = api.DataFrame({"key": keys, "row": list(range(len(keys)))})
        return frame.sort("key", descending=descending, maintain_order=True).to_dict(as_series=False)["row"]

    assert rows(ap) == rows(pl)
