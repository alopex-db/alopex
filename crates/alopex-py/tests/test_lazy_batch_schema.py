import alopex


def test_lazy_schema_is_preserved_without_any_output_batches():
    frame = alopex.DataFrame({"k": [1], "v": ["row"]})
    plan = frame.lazy().filter(alopex.col("k").ge(2)).select("v", "k")
    assert list(plan.collect_batches(chunk_size=1)) == []
    assert list(plan.collect_schema().items()) == [
        ("v", alopex.String), ("k", alopex.Int64)
    ]


def test_binary_projection_uses_left_name_and_respects_alias():
    plan = alopex.DataFrame({"k": [1, 2]}).lazy().select(
        alopex.col("k").add(1), alopex.col("k").add(2).alias("other")
    )
    assert list(plan.collect_schema()) == ["k", "other"]
    assert [f.to_dict(as_series=False) for f in plan.collect_batches(chunk_size=1)] == [
        {"k": [2], "other": [3]}, {"k": [3], "other": [4]}
    ]
