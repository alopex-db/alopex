import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("value,target", [
    (1, "Int64"), (None, "Int64"), (-3.5, "Int64"), (2, "Float64"),
    (None, "Float64"), ("123", "Int64"), ("4.125", "Float64"),
])
def test_typed_literals_match_polars(value, target):
    import alopex as ap
    import polars as pl

    def observed(api):
        expr = api.lit(value, dtype=getattr(api, target))
        result = api.select(expr, other=expr)
        return result.shape, result.to_dict(as_series=False), [
            (name, str(dtype)) for name, dtype in result.schema.items()
        ]

    assert observed(ap) == observed(pl)


def test_projection_has_no_input_columns():
    import alopex as ap

    assert ap.select().shape == (0, 0)
    with pytest.raises(ap.AlopexError, match="missing"):
        ap.select(ap.col("missing"))
