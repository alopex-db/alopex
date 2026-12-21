import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("index,on", [
    ("id", ["y", "x"]), (["id"], "x"), (None, None), ("id", None),
    ([], []), ("id", []), ("id", ["x", "x"]), ("id", ["id", "y"]),
])
@pytest.mark.parametrize("empty", [False, True])
def test_named_unpivot(index, on, empty):
    import alopex as ap
    import polars as pl

    def observe(api):
        schema = {k: api.Int64 for k in ("id", "x", "y")}
        parts = [
            api.DataFrame({"id": [1, 2], "x": [None, 4], "y": [7, 8]}, schema=schema),
            api.DataFrame({"id": [3], "x": [5], "y": [None]}, schema=schema),
        ]
        if empty:
            frame = api.DataFrame({k: [] for k in schema}, schema=schema)
        else:
            frame = api.concat(parts)
        result = frame.unpivot(on, index=index, variable_name="metric", value_name="reading")
        return [(k, str(t)) for k, t in result.schema.items()], result.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


def test_unpivot_rejects_missing_and_duplicate_output_columns():
    import alopex as ap

    frame = ap.DataFrame({"id": [1], "x": [2]})
    for kwargs in [{"index": "absent"}, {"on": ["absent"]}]:
        with pytest.raises(ap.AlopexError, match="absent"):
            frame.unpivot(**kwargs)
    for kwargs in [{"index": ["id", "id"]}, {"index": "id", "value_name": "id"}]:
        with pytest.raises(ValueError, match="duplicate"):
            frame.unpivot(**kwargs)


def test_unpivot_null_column_adopts_common_value_type():
    import alopex as ap
    import polars as pl

    def observe(api):
        frame = api.DataFrame(
            {"id": [1, 2], "empty": [None, None], "label": [None, "三"]},
            schema={"id": api.Int64, "empty": api.Null, "label": api.String},
        )
        out = frame.unpivot(index="id")
        return [(k, str(t)) for k, t in out.schema.items()], out.to_dict(as_series=False)

    assert observe(ap) == observe(pl)
