import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("replacement", [0, -2.5, float("inf")])
def test_fill_nan_keeps_nulls_and_other_columns(replacement):
    import alopex as ap
    import polars as pl

    data = {"x": [float("nan"), None, 1.0, -float("inf")], "id": [1, None, 3, 4]}
    def observe(api):
        frame = api.DataFrame(data).fill_nan(replacement)
        return frame.to_dict(as_series=False), [(name, str(dtype)) for name, dtype in frame.schema.items()]
    assert observe(ap) == observe(pl)
