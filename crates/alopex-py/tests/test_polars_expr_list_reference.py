import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("source", ["memory", "parquet"])
def test_list_expr_values_nulls_types_and_names(tmp_path, source):
    import alopex as ap
    import polars as pl

    data = {"items": [["a", None, "b"], [], None, [None], ["三", "a"], [""]]}
    path = tmp_path / "lists.parquet"
    pl.DataFrame(data).write_parquet(path, row_group_size=2)

    def evaluate(api):
        plan = api.DataFrame(data).lazy() if source == "memory" else api.scan_parquet(path)
        items = api.col("items").list
        frame = plan.select(
            items.len(), items.contains("a").alias("contains"),
            items.contains(None).alias("has_null"),
            items.contains(None, nulls_equal=False).alias("unknown"),
            items.get(0, null_on_oob=True).alias("first"),
            items.get(-1, null_on_oob=True).alias("last"),
            items.get(-10, null_on_oob=True).alias("missing"),
            items.join("::").alias("joined"),
            items.join("", ignore_nulls=False).alias("strict"),
        ).collect()
        return frame.to_dict(as_series=False), [str(dtype) for dtype in frame.dtypes]

    assert evaluate(ap) == evaluate(pl)


def test_list_get_rejects_missing_index_in_strict_mode():
    import alopex as ap
    import polars as pl

    for api, error in [(ap, ap.AlopexError), (pl, pl.exceptions.ComputeError)]:
        frame = api.DataFrame({"items": [["a"], []]}).lazy()
        with pytest.raises(error, match="out of bounds"):
            frame.select(api.col("items").list.get(0)).collect()


def test_list_length_reads_offsets_independently_of_element_type(tmp_path):
    import alopex as ap
    import polars as pl

    path = tmp_path / "numbers.parquet"
    pl.DataFrame({"n": [[1, None], [], None]}).write_parquet(path)
    for api in [ap, pl]:
        frame = api.scan_parquet(path).select(api.col("n").list.len()).collect()
        assert frame.to_dict(as_series=False) == {"n": [2, 0, None]}
        assert frame.schema["n"] == api.UInt32
