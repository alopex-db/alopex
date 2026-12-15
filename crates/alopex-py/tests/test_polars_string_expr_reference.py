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
