import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_grouped_reductions(lazy, empty):
    import alopex as ap
    import polars as pl

    def observe(api):
        data = {"k": ["z", None, "a", "z", None], "x": [2**53, None, None, 1, 4]}
        frame = api.DataFrame(data)
        if empty:
            frame = frame.filter(api.col("x").lt(0))
        src = frame.lazy() if lazy else frame
        group = src.group_by("k", maintain_order=True)
        out = group.agg(api.col("x").sum(), mean=api.col("x").mean(), count=api.col("x").count())
        if lazy:
            out = out.collect()
        return [(k, str(t)) for k, t in out.schema.items()], out.to_dict(as_series=False)

    assert observe(ap) == observe(pl)
