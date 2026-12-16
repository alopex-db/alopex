import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("rows, minimum", [(0, 0), (3, 5), (8200, 8189)])
def test_streaming_collect_matches_polars_after_filter(rows, minimum):
    import alopex as ap
    import polars as pl

    def observe(api):
        frame = api.DataFrame({"x": list(range(rows))}, schema={"x": api.Int64})
        result = frame.lazy().filter(api.col("x").gt(minimum)).collect(engine="streaming")
        return [(k, str(t)) for k, t in result.schema.items()], result.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


def test_explicit_streaming_does_not_accept_unrelated_options():
    import alopex as ap

    frame = ap.DataFrame({"x": [1]}).lazy()
    with pytest.raises(NotImplementedError):
        frame.collect(engine="gpu")
    with pytest.raises(NotImplementedError):
        frame.collect(engine="streaming", background=True)
    with pytest.raises(NotImplementedError):
        frame.collect(streaming=True)
