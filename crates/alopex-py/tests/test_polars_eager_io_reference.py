import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


def observed(frame):
    return list((n, str(t)) for n, t in frame.schema.items()), frame.to_dict(as_series=False)


@pytest.mark.parametrize("format", ["csv", "parquet"])
def test_eager_file_cross_reads_real_reference(tmp_path, format):
    import alopex as ap
    import polars as pl

    data = {"id": [1, 2, 3, 4], "label": ["quoted, text", None, 'a"b', "三\n行"]}
    expected = pl.DataFrame(data)
    for writer in (ap, pl):
        path = tmp_path / f"{writer.__name__}.{format}"
        getattr(writer.DataFrame(data), f"write_{format}")(path)
        for reader in (ap, pl):
            result = getattr(reader, f"read_{format}")(path)
            assert observed(result) == observed(expected)
            if format == "parquet":
                projected = reader.read_parquet(path, columns=["label", "id"])
                assert observed(projected) == observed(expected.select("label", "id"))


def test_csv_schema_overrides_precede_parsing(tmp_path):
    import alopex as ap
    import polars as pl

    path = tmp_path / "options.csv"
    path.write_text("id;label\n001;one\n010;NA\n011;missing\n", encoding="utf-8")
    def read(p):
        return p.read_csv(path, separator=";", null_values=["NA", "missing"],
                          schema_overrides={"id": p.String})
    assert observed(read(ap)) == observed(read(pl))
    assert read(ap).to_dict(as_series=False)["id"] == ["001", "010", "011"]


def test_empty_files_retain_requested_schema_and_order(tmp_path):
    import alopex as ap
    import polars as pl

    df = pl.DataFrame(schema={"x": pl.Int64, "y": pl.String})
    path = tmp_path / "empty.parquet"
    df.write_parquet(path)
    assert observed(ap.read_parquet(path, columns=["y", "x"])) == observed(df.select("y", "x"))
    path = tmp_path / "empty.csv"
    path.write_text("x,y\n", encoding="utf-8")
    for reader in [ap, pl]:
        result = reader.read_csv(path, schema_overrides={"x": reader.Int64, "y": reader.String})
        assert observed(result) == observed(df)
