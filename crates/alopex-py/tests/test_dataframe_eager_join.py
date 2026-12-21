import pytest
import alopex


@pytest.mark.requires_polars
@pytest.mark.polars_reference
@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
@pytest.mark.parametrize("nulls_equal", [False, True])
def test_eager_join_against_polars(how, nulls_equal):
    import polars as pl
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

@pytest.fixture
def string_frames(tmp_path):
    import polars as pl

    source = {"k": ["東京", None, "é", "東京"], "v": [1, 2, 3, 4]}
    path = tmp_path / "large-offset.parquet"
    expected = pl.DataFrame(source)
    expected.write_parquet(path)
    narrow = alopex.DataFrame(source)
    wide = alopex.LazyFrame.scan_parquet(str(path)).collect()
    for frame in (narrow, wide):
        assert str(frame.schema["k"]) == str(expected.schema["k"]) == "String"
        assert frame.to_dict(as_series=False) == expected.to_dict(as_series=False)
    return narrow, wide, expected


@pytest.mark.requires_polars
@pytest.mark.polars_reference
@pytest.mark.parametrize("how", ["inner", "left", "right", "full", "semi", "anti"])
@pytest.mark.parametrize("nulls_equal", [False, True])
def test_join_string_offset_widths(string_frames, how, nulls_equal):
    narrow, wide, expected = string_frames
    kwargs = dict(on="k", how=how, nulls_equal=nulls_equal, maintain_order="left_right")
    reference = expected.join(expected, **kwargs)
    for left, right in ((narrow, wide), (wide, narrow), (wide, wide)):
        result = left.join(right, **kwargs)
        assert result.to_dict(as_series=False) == reference.to_dict(as_series=False)
        assert list(map(str, result.dtypes)) == list(map(str, reference.dtypes))


@pytest.mark.requires_polars
@pytest.mark.polars_reference
def test_vertical_concat_string_offset_widths(string_frames):
    import polars as pl

    narrow, wide, expected = string_frames
    reference = pl.concat([expected, expected, expected])
    for frames in ((narrow, wide, narrow), (wide, narrow, wide)):
        result = alopex.concat(frames)
        assert result.to_dict(as_series=False) == reference.to_dict(as_series=False)
        assert list(map(str, result.dtypes)) == list(map(str, reference.dtypes))
