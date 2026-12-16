import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("source", ["frame", "parquet"])
def test_polars_string_expr_projection(source, tmp_path):
    import alopex as ap
    import polars as pl

    data = {"text": ["One", None, "三", "ß", "", "BANANA"]}
    path = tmp_path / "strings.parquet"
    pl.DataFrame(data).write_parquet(path)

    def results(api):
        plan = api.DataFrame(data).lazy() if source == "frame" else api.scan_parquet(path)
        text = api.col("text").str
        return plan.select(
            text.to_lowercase(), text.to_uppercase().alias("upper"),
            text.contains("(?i)one|三").alias("contains"),
        ).collect().to_dict(as_series=False)

    assert results(ap) == results(pl)


@pytest.mark.parametrize("source", ["frame", "parquet"])
def test_string_replace_split_length(source, tmp_path):
    import alopex as ap
    import polars as pl

    values = ["aba", "é漢🙂", "", "ab__b_", None, "e\u0301", "a" * 65537]
    path = tmp_path / "text.parquet"
    pl.DataFrame({"text": values}).write_parquet(path)

    def evaluate(api):
        frame = api.DataFrame({"text": values}).lazy() if source == "frame" else api.scan_parquet(path)
        text = api.col("text").str
        return frame.select(
            text.replace("(a)", "${1}X"), text.split("_").alias("parts"),
            text.split("").alias("scalars"), text.len_chars().alias("length"),
        ).collect()

    actual, reference = evaluate(ap), evaluate(pl)
    assert actual.to_dict(as_series=False) == reference.to_dict(as_series=False)
    assert [str(dtype) for dtype in actual.dtypes] == [str(dtype) for dtype in reference.dtypes]
    assert actual.schema["length"] == ap.UInt32


def test_uint32_string_length_type_boundaries():
    import alopex as ap
    import polars as pl

    for api in [ap, pl]:
        frame = api.DataFrame({"n": [0, 2**32 - 1, None]}, schema={"n": api.UInt32})
        assert frame.to_dict(as_series=False)["n"] == [0, 2**32 - 1, None]
        for overflow in [-1, 2**32]:
            with pytest.raises((OverflowError, TypeError, ValueError)):
                api.DataFrame({"n": [overflow]}, schema={"n": api.UInt32})
