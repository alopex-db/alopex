import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("empty_as_null", [True, False])
@pytest.mark.parametrize("keep_nulls", [True, False])
@pytest.mark.parametrize("items", [
    [["a", None], [], None, [None], ["z"], []],
    [[], None],
    [],
])
def test_explode_row_policies_match_polars(items, empty_as_null, keep_nulls):
    import alopex as ap
    import polars as pl

    def observed(api):
        data = {"row": list(range(len(items))), "items": items}
        schema = {"row": api.Int64, "items": api.List(api.String)}
        frame = api.DataFrame(data, schema=schema).explode(
            "items", empty_as_null=empty_as_null, keep_nulls=keep_nulls,
        )
        return frame.to_dict(as_series=False), [(n, str(t)) for n, t in frame.schema.items()]

    assert observed(ap) == observed(pl)
