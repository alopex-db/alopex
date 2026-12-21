import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("values", [[], [None, None], [None, 3, 4], ["日", None]])
@pytest.mark.parametrize("named", [False, True])
def test_series_projection(values, named):
    import alopex as ap
    import polars as pl

    def observe(api):
        source = api.DataFrame({"x": values})
        column = source["x"]
        result = api.select(renamed=column) if named else api.select(column)
        return (
            column.name, str(column.dtype), column.to_list(),
            [(key, str(dtype)) for key, dtype in result.schema.items()],
            result.to_dict(as_series=False),
        )

    assert observe(ap) == observe(pl)
