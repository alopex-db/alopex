import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("selector", [
    lambda p: p.all(), lambda p: p.all(ignore_nulls=False), lambda p: p.col("*"), lambda p: "*",
])
@pytest.mark.parametrize("data", [{"z": [None, "東"], "*": [2, 1]}, {"empty": []}])
def test_wildcard_projection(lazy, selector, data):
    import alopex as ap
    import polars as pl

    def observe(api):
        frame = api.DataFrame(data)
        result = frame.lazy().select(selector(api)).collect() if lazy else frame.select(selector(api))
        return [(k, str(t)) for k, t in result.schema.items()], result.to_dict(as_series=False)

    assert observe(ap) == observe(pl)
