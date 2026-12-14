import pytest

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


def observed(frame):
    return list((n, str(t)) for n, t in frame.schema.items()), frame.to_dict(as_series=False)


@pytest.mark.parametrize("format", ["csv", "parquet"])
def test_eager_file_cross_reads_real_reference(tmp_path, format):
    import alopex as ap
    import polars as pl

    labels = ["quoted, text", None, 'a"b', "三\n行", "", "\0", "\0leading", 'comma,"quote"']
    data = {"id": list(range(len(labels))), "label": labels}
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


def test_csv_single_column_quoted_empty_and_null(tmp_path):
    import alopex as ap
    import polars as pl

    for writer in [ap, pl]:
        path = tmp_path / f"one-{writer.__name__}.csv"
        writer.DataFrame({"v": [None, "", "\0", None, '"', None]}).write_csv(path)
        for null_values in [None, "", "\0"]:
            assert observed(ap.read_csv(path, null_values=null_values)) == observed(
                pl.read_csv(path, null_values=null_values)
            )


@pytest.mark.parametrize("contents", ["a,b\n", "a,b\n,\n", "a\n\n"])
def test_csv_infers_string_without_non_null_rows(tmp_path, contents):
    import alopex as ap
    import polars as pl

    path = tmp_path / "nulls.csv"
    path.write_text(contents, encoding="utf-8")
    assert observed(ap.read_csv(path)) == observed(pl.read_csv(path))
