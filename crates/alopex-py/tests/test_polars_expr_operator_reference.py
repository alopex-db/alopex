import math
import operator

import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("op", [
    operator.add, operator.sub, operator.mul, operator.truediv,
    operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge,
])
@pytest.mark.parametrize("reverse", [False, True])
def test_expression_operator_values_names_and_types(op, reverse):
    import alopex as ap
    import polars as pl

    def evaluate(api):
        frame = api.DataFrame({"x": [-2, None, 0, 5]}).lazy()
        x = api.col("x")
        expression = op(2, x) if reverse else op(x, 2)
        result = frame.select(expression).collect()
        return result.to_dict(as_series=False), [str(dtype) for dtype in result.dtypes]

    assert evaluate(ap) == evaluate(pl)


def test_expression_kleene_logic_names_and_zero_division():
    import alopex as ap
    import polars as pl

    def evaluate(api):
        frame = api.DataFrame({"x": [1, -1, 0, None], "y": [1, None, 0, 1]}).lazy()
        positive = api.col("x") > 0
        y = api.col("y") > 0
        plan = frame.select(~positive, (positive & y).alias("and"),
                            (positive | y).alias("or"), (api.col("x") / 0).alias("div"))
        data = plan.collect().to_dict(as_series=False)
        assert math.isnan(data["div"][2])
        data["div"][2] = "nan"
        with pytest.raises(TypeError):
            bool(positive)
        return data

    assert evaluate(ap) == evaluate(pl)
