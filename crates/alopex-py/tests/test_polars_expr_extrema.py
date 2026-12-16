import math

import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("dtype,values", [
    ("Int64", [None, -2, 6]), ("Int32", []), ("UInt32", [None, 2, 7]),
    ("UInt64", [8, 0, None]), ("Float64", [float("nan"), None, -2.0, 7.0]),
    ("Float64", [float("nan"), None]), ("Float64", [None, None]),
    ("Boolean", [False, None, True]), ("String", ["乙", None, "a"]),
    ("Null", [None, None]),
])
def test_whole_input_extrema(dtype, values):
    import alopex as ap
    import polars as pl

    def observe(api):
        frame = api.DataFrame({"x": values}, schema={"x": getattr(api, dtype)})
        result = frame.lazy().select(api.col("x").min(), api.col("x").max().alias("hi")).collect()
        def normalize(value):
            return "NaN" if isinstance(value, float) and math.isnan(value) else value
        return ([(n, str(t)) for n, t in result.schema.items()],
                {n: [normalize(v) for v in vs] for n, vs in result.to_dict(as_series=False).items()})

    assert observe(ap) == observe(pl)
