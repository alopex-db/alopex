import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("size", [0, 1, 6])
def test_row_selection_matches_values_and_schema(size):
    import alopex as ap
    import polars as pl

    def frame(p):
        return p.DataFrame({"text": [None, "", "三", "é", "a", None][:size],
                            "i": [None, 2, 0, None, -4, 8][:size]},
                           schema={"text": p.String, "i": p.Int64})

    def observe(df):
        return (df.shape, [(k, str(v)) for k, v in df.schema.items()],
                df.to_dict(as_series=False))

    actual, reference = frame(ap), frame(pl)
    selections = [(op, args) for op in ("head", "tail")
                  for args in [(), (-2**200,), (-10,), (-3,), (-1,), (0,), (1,), (10,), (2**64-1,), (2**64,)]]
    selections += [("slice", (offset, length)) for offset in range(-9, 10)
                   for length in [None, -12, -4, -1, 0, 1, 4, 10, 2**40]]
    selections += [("slice", args) for args in [(-2**63, 2**63), (2**63, 0), (0, -2**70)]]
    for op, args in selections:
        try:
            want = getattr(reference, op)(*args)
        except OverflowError:
            with pytest.raises(OverflowError):
                getattr(actual, op)(*args)
        else:
            assert observe(getattr(actual, op)(*args)) == observe(want), (op, args)
    assert observe(actual) == observe(reference)
