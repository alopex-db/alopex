import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("values,target,strict", [
    ([1, None, -2], "Float64", True),
    (["1", "bad", None, "-2", " 1 ", "\t3"], "Int64", False),
    ([1.5, -2.5, None], "Int64", True),
    (["2.5", None, "bad", " 1.5"], "Float64", False),
])
def test_numeric_cast_preserves_values_name_dtype(values, target, strict):
    import alopex as ap
    import polars as pl

    def observe(api):
        expr = api.col("x").cast(getattr(api, target), strict=strict)
        frame = api.DataFrame({"x": values}).lazy().select(expr).collect()
        return [(n, str(t)) for n, t in frame.schema.items()], frame.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


def test_strict_rejects_invalid_integer():
    import alopex as ap

    expr = ap.col("x").cast(ap.Int64())
    with pytest.raises(ap.InvalidOperationError, match="bad") as failure:
        ap.DataFrame({"x": ["bad"]}).lazy().select(expr).collect()
    assert isinstance(failure.value, ap.AlopexError)
    assert failure.value.code == "ALOPEX-PY999"
