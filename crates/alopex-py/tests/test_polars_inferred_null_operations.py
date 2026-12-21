import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


def snapshot(frame):
    return frame.to_dict(as_series=False), [str(dtype) for dtype in frame.dtypes]


@pytest.mark.parametrize("ignore", [False, True])
@pytest.mark.parametrize("first", ["n", "s"])
def test_null_concat_string(ignore, first):
    import alopex as ap
    import polars as pl

    def run(module):
        frame = module.DataFrame({"n": [None, None, None], "s": ["日本", None, ""]})
        columns = [first, "s" if first == "n" else "n"]
        expr = module.concat_str(columns, separator="|", ignore_nulls=ignore)
        return snapshot(frame.lazy().select(expr.alias("out")).collect())

    assert run(ap) == run(pl)


@pytest.mark.parametrize("left,right", [("n", "n"), ("n", "i"), ("s", "n"), ("b", "n")])
@pytest.mark.parametrize("method", ["eq", "ne", "lt", "le", "gt", "ge"])
def test_null_comparison(left, right, method):
    import alopex as ap
    import polars as pl

    def run(module):
        frame = module.DataFrame({"n": [None, None], "i": [1, 2], "s": ["a", ""], "b": [True, False]})
        op = "neq" if module is ap and method == "ne" else method
        expr = getattr(module.col(left), op)(module.col(right))
        return snapshot(frame.lazy().select(expr.alias("out")).collect())

    assert run(ap) == run(pl)


def test_null_string_namespace_requires_string_dtype():
    import alopex as ap
    import polars as pl

    for module, exc in [(pl, pl.exceptions.SchemaError), (ap, ap.SchemaError)]:
        def lower(frame):
            if module is pl:
                return frame.with_columns(module.col("n").str.to_lowercase())
            return frame.str("n").to_lowercase()

        with pytest.raises(exc):
            lower(module.DataFrame({"n": [None, None]}))
        assert snapshot(lower(module.DataFrame({"n": [None, None]}, schema={"n": module.String}))) == (
            {"n": [None, None]}, ["String"]
        )


@pytest.mark.parametrize("values", [["日本", ""], [1, 2], [True, False]])
def test_vertical_concat_resolves_only_trailing_null_dtype(values):
    import alopex as ap
    import polars as pl

    def run(module):
        null = module.DataFrame({"v": [None, None]})
        typed = module.DataFrame({"v": values})
        with pytest.raises(pl.exceptions.SchemaError if module is pl else ap.SchemaError):
            module.concat([null, typed])
        return snapshot(module.concat([typed, null, typed]))

    assert run(ap) == run(pl)
