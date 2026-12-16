import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("dtype,values", [
    ("Int64", []), ("Int64", [None, None]), ("Int64", [4, None, 6]),
    ("Int64", [2**63-1, 2**63-1]), ("Int32", [1, None]),
    ("UInt32", [2, None]), ("UInt64", [3, None]), ("Float64", [1.5, None, 2.5]),
    ("Boolean", [True, False, None]), ("Null", [None, None]),
])
def test_projection_reduces_entire_input(dtype, values):
    import alopex as ap
    import polars as pl

    def observe(p):
        frame = p.DataFrame({"x": values}, schema={"x": getattr(p, dtype)})
        plan = frame.lazy().select(p.col("x").sum(), p.col("x").mean().alias("m"),
                                   p.col("x").count().alias("n"))
        schema = [(name, str(dt)) for name, dt in plan.collect_schema().items()]
        actual = plan.collect()
        assert schema == [(name, str(dt)) for name, dt in actual.schema.items()]
        return schema, actual.to_dict(as_series=False), actual.shape
    assert observe(ap) == observe(pl)


def test_stream_rejects_global_reductions_before_returning_per_batch_results():
    import alopex as ap

    plan = ap.DataFrame({"x": [1, 2, None]}).lazy().select(ap.col("x").sum())
    with pytest.raises(Exception, match="(?i)(stream|support|materializ)"):
        list(plan.collect_batches(chunk_size=1))
