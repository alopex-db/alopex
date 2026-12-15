import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("keys", [["a", None, "a", None, "b"], [1, None, 1, None, 2]])
def test_partition_sum_preserves_input_rows(keys):
    import alopex as ap
    import polars as pl

    def observe(api):
        first = api.DataFrame({"k": keys[:2], "v": [10, 7]})
        second = api.DataFrame({"k": keys[2:], "v": [20, None, None]})
        frame = api.concat([first, second]).lazy()
        window = api.col("v").sum().over("k").alias("s")
        result = frame.with_columns(window).collect()
        filtered = frame.with_columns(window).filter(api.col("v").gt(8)).collect()
        empty = frame.filter(api.col("v").gt(100)).select(window).collect()
        return (result.to_dict(as_series=False), filtered.to_dict(as_series=False),
                empty.to_dict(as_series=False), str(empty.schema["s"]))

    assert observe(ap) == observe(pl)
