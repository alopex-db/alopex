import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("values", [
    [1, 2.5], [2.5, 1], [None, True, 2], [2, False, None],
    [True, 2.5, None], [True, None], [None, None], [],
])
def test_nonstrict_numeric_mapping(lazy, values):
    import alopex as ap
    import polars as pl

    def observe(api):
        if lazy:
            frame = api.LazyFrame({"x": values}, strict=False).collect()
        else:
            frame = api.DataFrame({"x": values}, strict=False)
        return [(name, str(dtype)) for name, dtype in frame.schema.items()], frame.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


def test_lazy_schema_and_empty_mapping():
    import alopex as ap
    import polars as pl

    for api in (ap, pl):
        frame = api.LazyFrame(schema={"x": api.Int64}).collect()
        assert frame.shape == (0, 1)
        assert str(frame.schema["x"]) == "Int64"
