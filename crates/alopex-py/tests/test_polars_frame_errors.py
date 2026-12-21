import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("columns", [
    {"a": [1], "b": [1, 2]},
    {"a": [], "b": [1]},
    {"a": [1], "b": []},
])
def test_unequal_column_lengths(columns):
    import alopex as ap
    import polars as pl

    with pytest.raises(pl.exceptions.ShapeError) as reference:
        pl.DataFrame(columns)
    for construct in (ap.DataFrame, ap.DataFrame.from_columns):
        with pytest.raises(ap.AlopexError) as actual:
            construct(columns)
        assert type(actual.value) is ap.ShapeError
        assert type(actual.value).__name__ == type(reference.value).__name__
        assert actual.value.code == "ALOPEX-PY999"


def test_missing_column_projection():
    import alopex as ap
    import polars as pl

    def project(api):
        return api.DataFrame({"a": [1]}).lazy().select(api.col("absent")).collect()

    with pytest.raises(pl.exceptions.ColumnNotFoundError) as reference:
        project(pl)
    with pytest.raises(ap.AlopexError, match="absent") as actual:
        project(ap)
    assert type(actual.value) is ap.ColumnNotFoundError
    assert type(actual.value).__name__ == type(reference.value).__name__
    assert actual.value.code == "ALOPEX-PY999"
