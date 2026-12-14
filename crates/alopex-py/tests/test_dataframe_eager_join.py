import pytest
import alopex


@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
@pytest.mark.parametrize("nulls_equal", [False, True])
def test_eager_join_against_polars(how, nulls_equal):
    pl = pytest.importorskip("polars")
    left = {"k": [1, 2, 2, None], "g": ["x", "y", "y", "z"], "v": [1, 2, 3, 4]}
    right = {"k": [2, 3, None, 2], "g": ["y", "x", "z", "y"], "v": [5, 6, 7, 8]}
    kwargs = dict(on=["k", "g"], how=how, nulls_equal=nulls_equal, maintain_order="left_right")
    expected = pl.DataFrame(left).join(pl.DataFrame(right), **kwargs)
    actual = alopex.DataFrame(left).join(alopex.DataFrame(right), **kwargs)
    assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)
    assert list(actual.to_dict(as_series=False)) == expected.columns


def test_default_join_does_not_match_null_keys():
    left = alopex.DataFrame({"k": [1, None], "v": [10, 11]})
    right = alopex.DataFrame({"k": [1, None], "v": [20, 21]})
    assert left.join(right, "k").to_dict(as_series=False) == {
        "k": [1], "v": [10], "v_right": [20]
    }
