import struct

import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


@pytest.mark.parametrize("values", [
    [None, "x", "a", None, "a"],
    [True, False, True, None],
    [None, None],
    [],
    [0.0, -0.0, float("nan"), struct.unpack(">d", bytes.fromhex("7ff8000000000001"))[0], None],
])
def test_distinct_keys(values):
    import alopex as ap
    import polars as pl

    def observe(api):
        frame = api.DataFrame({"key": values, "id": list(range(len(values)))})
        first = frame.unique(subset=["key"], keep="first", maintain_order=True)
        n = frame.lazy().select(api.col("key").n_unique().alias("n")).collect()
        return first.to_dict(as_series=False)["id"], n.to_dict(as_series=False), str(n.schema["n"])

    assert observe(ap) == observe(pl)
