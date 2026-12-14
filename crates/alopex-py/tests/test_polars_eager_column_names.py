import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("op", [
    lambda f: f.drop("a"),
    lambda f: f.drop(["b"], "a"),
    lambda f: f.drop("a", "a", "unknown", strict=False),
    lambda f: f.drop(),
    lambda f: f.rename({"b": "a", "a": "b"}),
    lambda f: f.rename({"missing": "z"}, strict=False),
    lambda f: f.rename(str.upper),
])
@pytest.mark.parametrize("empty", [False, True])
def test_column_name_operations_preserve_schema_order_and_rows(op, empty):
    import alopex as ap
    import polars as pl

    def observe(api):
        values = {"a": [1, None], "b": [None, "y"]}
        if empty:
            values = {name: [] for name in values}
        frame = op(api.DataFrame(values, schema={"a": api.Int64, "b": api.String}))
        return frame.shape, list((n, str(t)) for n, t in frame.schema.items()), frame.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


@pytest.mark.parametrize("op,detail", [
    (lambda f: f.drop("missing"), "missing"),
    (lambda f: f.rename({"missing":"z"}), "missing"),
    (lambda f: f.rename({"a":"b"}), "duplicate"),
])
def test_invalid_column_names_raise(op,detail):
    import alopex as ap
    with pytest.raises(ValueError, match=detail):
        op(ap.DataFrame({"a":[1], "b":[2]}))
