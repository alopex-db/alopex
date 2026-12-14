"""Reference checks for inferred columns containing both Python ints and floats."""
import pytest

import alopex as ap
import polars as pl


@pytest.mark.parametrize("api", ["Series", "DataFrame", "LazyFrame"])
@pytest.mark.parametrize("options", [{}, {"strict": True}, {"strict": False}], ids=["default", "strict", "nonstrict"])
@pytest.mark.parametrize("values", [[None, 1, 2.5, None], [None, 1.5, 2, None]], ids=["int-first", "float-first"])
@pytest.mark.parametrize("container", [list, tuple])
def test_mixed_numeric_inference(api, options, values, container):
    def result(module, source):
        data = container(source)
        if api == "Series":
            series = module.Series("n", data, **options)
        else:
            frame = getattr(module, api)({"n": data}, **options)
            if api == "LazyFrame":
                frame = frame.collect()
            series = frame.to_dict()["n"]
        return series.name, str(series.dtype), series.to_list()

    if type(values[1]) is int and options.get("strict", True):
        for module in (pl, ap):
            assert result(module, [1, 2]) == ("n", "Int64", [1, 2])
            with pytest.raises(TypeError):
                result(module, values)
    else:
        assert result(ap, values) == result(pl, values) == ("n", "Float64", values)
