import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("dtype,values", [
    ("Int64", []), ("Int64", [None, None]), ("Int64", [1, None, 4]),
    ("String", ["a", None, ""]), ("Boolean", [False, None, True]),
])
def test_implode_projection(dtype, values):
    import alopex as ap
    import polars as pl

    def observe(p):
        df = p.DataFrame({"x": values}, schema={"x": getattr(p, dtype)})
        plan = df.lazy().select(p.col("x").implode().alias("items"))
        result = plan.collect()
        return str(plan.collect_schema()["items"]), result.to_dict(as_series=False)

    assert observe(ap) == observe(pl)
