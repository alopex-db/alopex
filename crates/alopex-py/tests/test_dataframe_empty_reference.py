"""D0 row emptiness contract against the pinned independent Polars reference."""
import pytest
import alopex
import polars

@pytest.mark.parametrize('data', [{}, {'a': []}, {'a': [None]}, {'a': [1]}, {'a': [1, 2]}])
def test_dataframe_is_empty_matches_polars(data):
    actual = alopex.DataFrame(data)
    reference = polars.DataFrame(data)
    before = actual.to_dict(as_series=False)
    assert type(actual.is_empty()) is bool
    assert actual.is_empty() == reference.is_empty()
    assert actual.to_dict(as_series=False) == before

def test_dataframe_is_empty_has_no_arguments():
    with pytest.raises(TypeError):
        alopex.DataFrame().is_empty(True)
