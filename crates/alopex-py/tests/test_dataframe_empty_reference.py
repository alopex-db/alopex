"""D0 row emptiness and its independent Polars reference contract."""
import pytest
import alopex

CASES = [({}, True), ({'a': []}, True), ({'a': [None]}, False),
         ({'a': [1]}, False), ({'a': [1, 2]}, False)]

@pytest.mark.parametrize('data, expected', CASES)
def test_dataframe_is_empty_row_contract(data, expected):
    actual = alopex.DataFrame(data)
    before = actual.to_dict(as_series=False)
    assert type(actual.is_empty()) is bool
    assert actual.is_empty() is expected
    assert actual.to_dict(as_series=False) == before

@pytest.mark.requires_polars
@pytest.mark.parametrize('data, expected', CASES)
def test_dataframe_is_empty_matches_polars(data, expected):
    import polars
    assert alopex.DataFrame(data).is_empty() == polars.DataFrame(data).is_empty()

def test_dataframe_is_empty_has_no_arguments():
    with pytest.raises(TypeError):
        alopex.DataFrame().is_empty(True)
