import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("offset", [-5, -1, 0, 1, 9])
@pytest.mark.parametrize("minimum", [1, 2])
def test_row_windows_across_inputs(offset, minimum):
    import alopex as ap
    import polars as pl

    def observe(api):
        parts = [api.DataFrame({"x": [1, None, 4]}), api.DataFrame({"x": [6, 8]})]
        source = api.concat(parts).lazy()
        out = source.select(api.col("x").shift(offset).alias("s"),
                            api.col("x").rolling_mean(2, min_samples=minimum).alias("r")).collect()
        filtered = source.with_columns(api.col("x").shift(1).alias("s")).filter(api.col("x").gt(4)).collect()
        return [(k, str(t)) for k, t in out.schema.items()], out.to_dict(as_series=False), filtered.to_dict(as_series=False)

    assert observe(ap) == observe(pl)
