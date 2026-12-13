import alopex
import pytest


CASES = [
    ({}, (0, 0)),
    ({"x": [], "y": []}, (0, 2)),
    ({"x": [None]}, (1, 1)),
    ({"x": [1, 2, 3], "y": [None, 4, None]}, (3, 2)),
]


@pytest.mark.parametrize("data, expected", CASES)
def test_shape_contract(data, expected):
    frame = alopex.DataFrame(data)
    before = frame.to_dict(as_series=False)
    assert type(frame.shape) is tuple
    assert all(type(value) is int for value in frame.shape)
    assert frame.shape == expected
    with pytest.raises(AttributeError):
        frame.shape = expected
    assert frame.to_dict(as_series=False) == before


@pytest.mark.requires_polars
@pytest.mark.parametrize("data, expected", CASES)
def test_shape_reference(data, expected):
    import polars

    assert alopex.DataFrame(data).shape == polars.DataFrame(data).shape == expected
