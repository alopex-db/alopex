import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("sort_columns", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_pivot_sum_matches_polars(sort_columns, empty):
    import alopex as ap
    import polars as pl

    def observe(api):
        schema = {"i": api.Int64, "g": api.String, "v": api.Int64}
        parts = [
            {"i": [2, None, 1, 2], "g": ["三", None, "a", "三"], "v": [2**63-1, 3, None, 1]},
            {"i": [1, 2, None], "g": ["三", "a", None], "v": [4, -5, None]},
        ]
        if empty:
            frame = api.DataFrame({k: [] for k in schema}, schema=schema)
        else:
            frame = api.concat([api.DataFrame(p, schema=schema) for p in parts])
        out = frame.pivot(on="g", index="i", values="v", aggregate_function="sum", sort_columns=sort_columns)
        return [(k, str(t)) for k, t in out.schema.items()], out.to_dict(as_series=False)
    assert observe(ap) == observe(pl)


@pytest.mark.parametrize("labels", [["i"], [None, "null"]])
def test_duplicate_rendered_output_names_are_rejected(labels):
    import alopex as ap
    import polars as pl

    for api, error in [(ap, ValueError), (pl, pl.exceptions.DuplicateError)]:
        f = api.DataFrame({"i": list(range(len(labels))), "g": labels, "v": [1]*len(labels)})
        with pytest.raises(error):
            f.pivot(on="g", index="i", values="v", aggregate_function="sum")


def test_unsupported_pivot_aggregation_cannot_silently_sum():
    import alopex as ap

    f = ap.DataFrame({"i": [1], "g": ["a"], "v": [2]})
    with pytest.raises(NotImplementedError):
        f.pivot(on="g", index="i", values="v", aggregate_function="mean")
    with pytest.raises(ap.AlopexError, match="missing"):
        f.pivot(on="missing", index="i", values="v", aggregate_function="sum")
