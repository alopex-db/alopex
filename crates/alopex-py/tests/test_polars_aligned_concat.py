import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("how,inputs", [
    ("horizontal", [{"a": [1]}, {"b": ["x", None]}, {"c": [False, True, None]}]),
    ("horizontal", [{"a": []}, {"b": [4]}]),
    ("diagonal", [{"b": [1]}, {"a": ["x"], "b": [2]}, {"c": [False, None]}]),
    ("diagonal", [{"a": []}, {"b": ["x"]}]),
    ("diagonal", [{}, {"b": [3]}]),
])
def test_alignment_matches_polars(how, inputs):
    import alopex as ap
    import polars as pl

    def observe(api):
        result = api.concat([api.DataFrame(frame) for frame in inputs], how=how)
        return [(k, str(v)) for k, v in result.schema.items()], result.to_dict(as_series=False)

    assert observe(ap) == observe(pl)


@pytest.mark.parametrize("how,inputs", [
    ("horizontal", [{"a": [1]}, {"a": [2]}]),
    ("diagonal", [{"a": [1]}, {"a": ["x"]}]),
])
def test_incompatible_inputs_fail(how, inputs):
    import alopex as ap
    import polars as pl

    with pytest.raises(pl.exceptions.PolarsError):
        pl.concat([pl.DataFrame(frame) for frame in inputs], how=how)
    with pytest.raises(ap.AlopexError):
        ap.concat([ap.DataFrame(frame) for frame in inputs], how=how)
