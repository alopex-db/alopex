import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("subset", [None, "a", ["b", "a"], [], ("b",)])
def test_drop_nulls_preserves_order_and_schema(subset):
    import alopex as ap
    import polars as pl

    data = {"a": [2, None, 1, None], "b": [None, "x", "y", None]}
    expected = pl.DataFrame(data).drop_nulls(subset)
    actual = ap.DataFrame(data).drop_nulls(subset)
    assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)
    assert [(n, str(t)) for n, t in actual.schema.items()] == [
        (n, str(t)) for n, t in expected.schema.items()
    ]
