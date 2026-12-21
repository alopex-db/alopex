"""Untyped Python integer literals materialize with Polars 1.43.2 result types."""

import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]

I32_MIN, I32_MAX = -(2**31), 2**31 - 1


def observed(result):
    return result.shape, result.to_dict(as_series=False), [
        (name, str(dtype)) for name, dtype in result.schema.items()
    ]


@pytest.mark.parametrize("build", [
    pytest.param(lambda p: p.select(p.lit(2).add(1).alias("x")), id="module-select"),
    pytest.param(lambda p: p.select(p.lit(2)), id="bare-literal-name"),
    pytest.param(lambda p: p.select(p.lit(I32_MIN)), id="int32-min"),
    pytest.param(lambda p: p.select(p.lit(I32_MAX)), id="int32-max"),
    pytest.param(lambda p: p.select(p.lit(I32_MAX + 1)), id="int64-above"),
    pytest.param(lambda p: p.select(p.lit(I32_MIN - 1)), id="int64-below"),
    pytest.param(lambda p: p.select(p.lit(I32_MAX).add(1)), id="sum-leaves-int32"),
    pytest.param(lambda p: p.select(p.lit(2).mul(2**40)), id="product-int64"),
    pytest.param(lambda p: p.select(p.lit(2**40).sub(2**40 - 3)), id="difference-int32"),
    pytest.param(lambda p: p.select(p.lit(2).gt(1)), id="comparison-boolean"),
    pytest.param(lambda p: p.select(p.lit(1, dtype=p.Int64)), id="explicit-dtype"),
    pytest.param(lambda p: p.select(p.lit(1, dtype=p.Int64).add(1)), id="explicit-dtype-operand"),
    pytest.param(lambda p: p.select(x=5), id="keyword-python-int"),
    pytest.param(
        lambda p: p.select(p.lit(1).alias("a"), p.lit(2**40).alias("b")), id="per-output"
    ),
    pytest.param(
        lambda p: p.DataFrame({"a": [1, None]}).select(p.col("a").add(1)), id="column-operand"
    ),
    pytest.param(
        lambda p: p.DataFrame({"a": [1, None]}).with_columns(p.lit(7).alias("k")),
        id="eager-with-columns",
    ),
    pytest.param(
        lambda p: p.DataFrame({"a": [1, None]}).with_columns(p.lit(7)), id="eager-unnamed"
    ),
    pytest.param(
        lambda p: p.DataFrame({"a": [1, None]}).lazy().select(
            p.col("a"), p.lit(3).alias("k")
        ).collect(),
        id="lazy-select",
    ),
    pytest.param(
        lambda p: p.DataFrame({"a": [1, None]}).lazy().with_columns(k=p.lit(2**40)).collect(),
        id="lazy-with-columns-int64",
    ),
])
def test_untyped_integer_literals_match_polars(build):
    import alopex as ap
    import polars as pl

    assert observed(build(ap)) == observed(build(pl))


def test_unnamed_literal_outputs_conflict_like_polars():
    import alopex as ap
    import polars as pl

    with pytest.raises(pl.exceptions.DuplicateError):
        pl.select(pl.lit(1), pl.lit(2**40))
    with pytest.raises(ap.AlopexError, match="duplicate"):
        ap.select(ap.lit(1), ap.lit(2**40))


def test_literal_overflow_is_rejected_instead_of_wrapping():
    import alopex as ap

    # Polars widens to Int128 here; Alopex has no Int128 result and must not wrap.
    with pytest.raises(ap.AlopexError, match="[Oo]verflow"):
        ap.select(ap.lit(2**62).mul(4))
