import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("data", [
    {"v": [], "k": []},
    {"v": [None, None], "k": [0, 1]},
    {"v": [[None], None, []], "k": [None, "a", "b"]},
    {"v": [float("nan"), None], "k": [True, None]},
])
@pytest.mark.parametrize("expression", [False, True])
def test_null_counts(data, expression):
    import alopex as ap
    import polars as pl

    def observe(api):
        frame = api.DataFrame(data)
        if expression:
            result = frame.lazy().select(api.col("v").null_count().alias("n")).collect()
        else:
            result = frame.null_count()
        return [(k, str(t)) for k, t in result.schema.items()], result.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


def test_empty_schema_count_has_one_row():
    import alopex as ap
    import polars as pl

    assert ap.DataFrame({}).null_count().shape == pl.DataFrame({}).null_count().shape == (1, 0)
