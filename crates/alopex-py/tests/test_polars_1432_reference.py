import inspect

import pytest
from alopex import AlopexError, DataFrame, LazyFrame, Series, col, concat, concat_str, lit

pytestmark = [pytest.mark.requires_polars, pytest.mark.polars_reference]


def _signature_shape(callable):
    def default_value(parameter):
        value = parameter.default
        if value is inspect.Parameter.empty or isinstance(
            value, (type(None), bool, int, float, str, bytes, tuple)
        ):
            return value
        return None

    return [
        (parameter.name, parameter.kind, default_value(parameter))
        for parameter in list(inspect.signature(callable).parameters.values())
        if parameter.name != "self"
    ]


def test_signature_shape_compares_default_values():
    def alopex_api(*, enabled=True):
        pass

    def reference_api(*, enabled=False):
        pass

    assert _signature_shape(alopex_api) != _signature_shape(reference_api)


def test_public_dataframe_schema_and_series_dtype():
    import alopex as ap
    import polars as pl

    data = {"i": [2, None], "text": ["三", None], "items": [["a", None], []],
            "nothing": [None, None], "measure": [1.5, None]}
    actual, expected = ap.DataFrame(data), pl.DataFrame(data)
    assert isinstance(actual.schema, ap.Schema)
    assert actual.schema.names() == expected.schema.names()
    assert actual.dtypes == [ap.Int64, ap.String, ap.List(ap.String), ap.Null, ap.Float64]
    assert list(map(str, actual.schema.dtypes())) == list(map(str, expected.schema.dtypes()))
    assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)
    for name, series in actual.to_dict().items():
        assert str(series.dtype) == str(expected[name].dtype)
        assert series.dtype == actual.schema[name]
        assert series.to_list() == expected[name].to_list()
    assert actual.schema["items"].inner == ap.String
    snapshot = actual.schema
    snapshot.pop("i")
    assert actual.schema.names() == list(data)
    with pytest.raises(AttributeError):
        actual.schema = {}


def test_explicit_native_numeric_types_can_round_trip():
    import math
    import alopex as ap
    import polars as pl

    data = {"small": [-2, None, 0], "large": [2**63 + 3, None, 0],
            "float": [float("nan"), None, float("inf")]}
    actual = ap.DataFrame(data, schema={"small": ap.Int32, "large": ap.UInt64, "float": ap.Float64})
    expected = pl.DataFrame(data, schema={"small": pl.Int32, "large": pl.UInt64, "float": pl.Float64})
    copied = ap.DataFrame(actual.to_dict(as_series=False), schema=actual.schema)
    assert actual.schema == copied.schema
    assert list(map(str, actual.dtypes)) == list(map(str, expected.dtypes))
    for name in ("small", "large"):
        assert copied.to_dict()[name].to_list() == expected[name].to_list()
    values = copied.to_dict()["float"].to_list()
    assert math.isnan(values[0]) and math.isnan(expected["float"][0])
    assert values[1:] == expected["float"].to_list()[1:]


def test_empty_and_explicit_schema_preserve_types_and_order():
    import alopex as ap
    import polars as pl

    for actual, expected in (
        (ap.DataFrame(), pl.DataFrame()),
        (ap.DataFrame({"a": []}), pl.DataFrame({"a": []})),
        (ap.DataFrame(schema={"z": ap.Int64, "a": ap.List(ap.String)}),
         pl.DataFrame(schema={"z": pl.Int64, "a": pl.List(pl.String)})),
        (ap.DataFrame({"x": [None]}, schema={"x": ap.Int64()}),
         pl.DataFrame({"x": [None]}, schema={"x": pl.Int64()})),
    ):
        assert actual.schema.names() == expected.schema.names()
        assert list(map(str, actual.dtypes)) == list(map(str, expected.dtypes))
        assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)


def test_parquet_arrow_logical_dtypes(tmp_path):
    import alopex as ap
    import polars as pl

    path = tmp_path / "types.parquet"
    data = {"flag": [True, None], "small": [12, None], "count": [21, None],
            "str": ["é", None], "when": [0, None]}
    schema = {"flag": pl.Boolean, "small": pl.Int32, "count": pl.UInt64,
              "str": pl.String, "when": pl.Datetime("us", "UTC")}
    pl.DataFrame(data, schema=schema).write_parquet(path)
    actual, expected = ap.LazyFrame.scan_parquet(str(path)).collect(), pl.read_parquet(path)
    assert list(map(str, actual.dtypes)) == list(map(str, expected.dtypes))
    assert actual.schema["when"].time_unit == "us"
    assert actual.schema["when"].time_zone == "UTC"
    assert actual.to_dict()["when"].dtype == ap.Datetime("us", "UTC")
    for name in ("flag", "small", "count", "str"):
        values = actual.to_dict()[name].to_list()
        assert values == expected[name].to_list()
        assert type(values[0]) is type(expected[name][0])


def test_polars_1432_supported_public_signatures():
    import alopex
    import polars as pl

    for alopex_api, polars_api in (
        (alopex.DataFrame, pl.DataFrame),
        (alopex.DataFrame.explode, pl.DataFrame.explode),
        (alopex.DataFrame.to_dict, pl.DataFrame.to_dict),
        (alopex.DataFrame.lazy, pl.DataFrame.lazy),
        (alopex.DataFrame.select, pl.DataFrame.select),
        (alopex.DataFrame.filter, pl.DataFrame.filter),
        (alopex.DataFrame.with_columns, pl.DataFrame.with_columns),
        (alopex.LazyFrame.select, pl.LazyFrame.select),
        (alopex.LazyFrame.filter, pl.LazyFrame.filter),
        (alopex.LazyFrame.with_columns, pl.LazyFrame.with_columns),
        (alopex.Expr.alias, pl.Expr.alias),
        (alopex.Expr.add, pl.Expr.add),
        (alopex.Expr.sub, pl.Expr.sub),
        (alopex.Expr.mul, pl.Expr.mul),
        (alopex.Expr.eq, pl.Expr.eq),
        (alopex.Expr.gt, pl.Expr.gt),
        (alopex.Expr.lt, pl.Expr.lt),
        (alopex.Expr.ge, pl.Expr.ge),
        (alopex.Expr.le, pl.Expr.le),
        (alopex.Expr.and_, pl.Expr.and_),
        (alopex.Expr.or_, pl.Expr.or_),
        (alopex.Expr.not_, pl.Expr.not_),
        (alopex.concat, pl.concat),
        (alopex.concat_str, pl.concat_str),
        (alopex.lit, pl.lit),
        (alopex.LazyFrame.collect, pl.LazyFrame.collect),
        (alopex.LazyFrame.collect_batches, pl.LazyFrame.collect_batches),
    ):
        assert _signature_shape(alopex_api) == _signature_shape(polars_api)


def test_polars_1432_dataframe_properties_series_and_constructor_defaults():
    import polars as pl

    alopex_frame = DataFrame({"id": [1, 2], "label": ["one", None]})
    polars_frame = pl.DataFrame({"id": [1, 2], "label": ["one", None]})

    assert alopex_frame.height == polars_frame.height
    assert alopex_frame.shape == polars_frame.shape
    assert alopex_frame.width == polars_frame.width
    assert alopex_frame.to_dict(as_series=False) == polars_frame.to_dict(as_series=False)
    alopex_series = alopex_frame.to_dict()
    polars_series = polars_frame.to_dict()
    assert all(isinstance(value, Series) for value in alopex_series.values())
    assert {name: value.to_list() for name, value in alopex_series.items()} == {
        name: value.to_list() for name, value in polars_series.items()
    }
    assert DataFrame().to_dict(as_series=False) == pl.DataFrame().to_dict(as_series=False)
    assert DataFrame({"items": [["a", "b"], None]}).explode("items").to_dict(
        as_series=False
    ) == pl.DataFrame({"items": [["a", "b"], None]}).explode("items").to_dict(
        as_series=False
    )


@pytest.mark.parametrize("format", ["csv", "parquet"])
@pytest.mark.parametrize("as_string", [False, True])
def test_module_scan_default_local_path(tmp_path, format, as_string):
    import alopex as ap
    import polars as pl

    path = tmp_path / f"入力.{format}"
    expected = pl.DataFrame({"id": [1, 2, 3], "label": ["三", None, "a"]})
    getattr(expected, f"write_{format}")(path)
    source = str(path) if as_string else path
    actual = getattr(ap, f"scan_{format}")(source=source)
    reference = getattr(pl, f"scan_{format}")(source=source)
    assert isinstance(actual, ap.LazyFrame)
    assert actual.collect().to_dict(as_series=False) == reference.collect().to_dict(as_series=False)


@pytest.mark.parametrize("first", ["column", "literal", "alias", "nested"])
@pytest.mark.parametrize("alias", [None, "label"])
def test_polars_1432_concat_str_output_name(first, alias, tmp_path):
    import alopex
    import polars as pl

    path = tmp_path / "strings.csv"
    path.write_text("left,right\nx,y\n,z\n")

    def project(module, frame):
        inputs = {
            "column": module.col("right"),
            "literal": module.lit("!"),
            "alias": module.col("left").alias("renamed"),
            "nested": module.concat_str("right", "left", separator=":"),
        }
        expr = module.concat_str(inputs[first], "left", separator="-")
        if alias is not None:
            expr = expr.alias(alias)
        return frame.select(expr)

    reference = project(pl, pl.scan_csv(path)).collect().to_dict(as_series=False)
    result = project(alopex, alopex.LazyFrame.scan_csv(str(path)))
    assert result.collect().to_dict(as_series=False) == reference
    (name,) = reference
    batches = [
        batch.to_dict(as_series=False) for batch in result.collect_batches(chunk_size=1)
    ]
    assert all(list(batch) == [name] for batch in batches)
    assert [value for batch in batches for value in batch[name]] == reference[name]


@pytest.mark.parametrize("operation", ["select", "with_columns"])
def test_polars_1432_concat_str_name_collision_requires_alias(operation, tmp_path):
    import alopex
    import polars as pl

    path = tmp_path / "strings.csv"
    path.write_text("a,b\na,b\n")
    reference_error = (
        pl.exceptions.DuplicateError
        if operation == "select"
        else pl.exceptions.ComputeError
    )
    for module, frame, error in (
        (alopex, alopex.LazyFrame.scan_csv(str(path)), AlopexError),
        (pl, pl.scan_csv(path), reference_error),
    ):
        plan = getattr(frame, operation)(module.col("a"), module.concat_str("a", "b"))
        with pytest.raises(error, match="duplicate"):
            plan.collect()


def test_polars_1432_streamed_concat_str_long_separator(tmp_path):
    import alopex
    import polars as pl

    path = tmp_path / "strings.csv"
    path.write_text("a,b\n" + "a,b\n" * 5)
    separator = "x" * 20_000
    expected = (
        pl.scan_csv(path).select(pl.concat_str("a", "b", separator=separator)).collect()
    )
    plan = alopex.LazyFrame.scan_csv(str(path)).select(
        alopex.concat_str("a", "b", separator=separator)
    )
    result = [
        v
        for batch in plan.collect_batches(chunk_size=5)
        for v in batch.to_dict(as_series=False)["a"]
    ]
    assert result == expected.to_dict(as_series=False)["a"]


def test_polars_1432_concat_str_filter_observes_computed_name():
    import alopex
    import polars as pl

    def run(module):
        frame = module.DataFrame({"left": ["a", "b"], "right": ["1", "2"]}).lazy()
        expr = module.concat_str("left", "right", separator="-")
        outputs = []
        for name, projected in [("left", expr), ("label", expr.alias("label"))]:
            selected = frame.select(projected).filter(
                module.col(name).eq(module.lit("b-2"))
            )
            outputs.append(selected.collect().to_dict(as_series=False))
        return outputs

    assert run(alopex) == run(pl)


def test_polars_1432_scanned_concat_str_preserves_unrelated_columns(tmp_path):
    import alopex
    import polars as pl

    path = tmp_path / "names.csv"
    path.write_text("left,right,keep\na,x,1\nb,y,2\n")

    def run(module, frame):
        expr = module.concat_str("left", "right", separator="-")
        combined = frame.with_columns(expr)
        filtered = combined.filter(module.col("left").eq(module.lit("b-y")))
        renamed = frame.with_columns(expr.alias("label")).select("label")
        return combined, filtered, renamed

    actual_plans = run(alopex, alopex.LazyFrame.scan_csv(str(path)))
    reference_plans = run(pl, pl.scan_csv(path))
    for actual, reference in zip(actual_plans, reference_plans):
        expected = reference.collect().to_dict(as_series=False)
        collected = actual.collect().to_dict(as_series=False)
        assert list(collected) == list(expected)
        assert collected == expected
        batches = [batch.to_dict(as_series=False) for batch in actual.collect_batches()]
        assert all(list(batch) == list(expected) for batch in batches)
        assert {key: [v for batch in batches for v in batch[key]] for key in expected} == expected


def test_polars_1432_expr_scalar_variadic_and_module_default_values():
    import polars as pl

    frame = DataFrame({"a": [1, 2, 3], "b": [2, 2, 2], "s": ["x", None, "z"]})
    expected = pl.DataFrame({"a": [1, 2, 3], "b": [2, 2, 2], "s": ["x", None, "z"]})
    actual_result = frame.lazy().select(
        col("a").add(1).alias("add"),
        col("a").sub(1).alias("sub"),
        col("a").mul(2).alias("mul"),
        col("a").eq(2).alias("eq"),
        col("a").gt(1).and_(col("b").le(2), col("a").lt(3)).alias("logic"),
        concat_str("s", lit("!"), separator="").alias("joined"),
    ).collect()
    expected_result = expected.lazy().select(
        pl.col("a").add(1).alias("add"),
        pl.col("a").sub(1).alias("sub"),
        pl.col("a").mul(2).alias("mul"),
        pl.col("a").eq(2).alias("eq"),
        pl.col("a").gt(1).and_(pl.col("b").le(2), pl.col("a").lt(3)).alias("logic"),
        pl.concat_str("s", pl.lit("!"), separator="").alias("joined"),
    ).collect()
    assert actual_result.to_dict(as_series=False) == expected_result.to_dict(as_series=False)
    assert concat([frame]).to_dict(as_series=False) == pl.concat([expected]).to_dict(
        as_series=False
    )


@pytest.mark.parametrize("operation", [
    lambda p, f: f.select(["b", "a"]),
    lambda p, f: f.select(p.col("a"), renamed=p.col("b")),
    lambda p, f: f.select(),
    lambda p, f: f.with_columns(p.col("a").add(1).alias("a"), doubled=p.col("a").mul(2)),
    lambda p, f: f.with_columns(),
    lambda p, f: f.filter(p.col("a").gt(1), b="y"),
    lambda p, f: f.filter(p.col("a").gt(8)),
    lambda p, f: f.filter([True, False, True], [True, True, False]),
    lambda p, f: f.filter([True, False, True], p.col("a").gt(1)),
    lambda p, f: f.filter(),
])
def test_eager_projections_and_filters_match_polars(operation):
    import alopex as ap
    import polars as pl

    values = {"a": [1, None, 3], "b": ["x", None, "y"]}
    actual = ap.DataFrame(values)
    result = operation(ap, actual)
    reference = operation(pl, pl.DataFrame(values))
    assert type(result) is ap.DataFrame
    assert list(result.to_dict(as_series=False)) == reference.columns
    assert result.to_dict(as_series=False) == reference.to_dict(as_series=False)
    assert actual.to_dict(as_series=False) == values


def test_polars_1432_unsupported_options_are_explicitly_rejected():
    frame = DataFrame({"a": [1, 2]})

    with pytest.raises(NotImplementedError):
        DataFrame({"a": ["a", 1]}, strict=False)
    with pytest.raises(NotImplementedError):
        frame.explode("a", keep_nulls=False)
    with pytest.raises(NotImplementedError):
        lit(1, dtype="int64")
    with pytest.raises(NotImplementedError):
        concat([frame], how="diagonal_relaxed")
    with pytest.raises(NotImplementedError):
        frame.lazy().collect(background=True)
    with pytest.raises(NotImplementedError):
        frame.lazy().collect_batches(lazy=True)


def test_polars_1432_dataframe_lazy_and_error_contracts():
    import polars as pl

    assert pl.__version__ == "1.43.2"
    columns = {
        "id": [1, 2, 3, 4],
        "label": ["one", None, "three", "four"],
    }
    alopex_result = (
        DataFrame(columns)
        .lazy()
        .filter(col("id").gt(lit(1)))
        .with_columns([col("id").add(lit(10)).alias("next_id")])
        .select([col("label"), col("next_id")])
        .collect()
    )
    polars_result = (
        pl.DataFrame(columns)
        .lazy()
        .filter(pl.col("id") > 1)
        .with_columns((pl.col("id") + 10).alias("next_id"))
        .select("label", "next_id")
        .collect()
    )

    assert alopex_result.to_dict(as_series=False) == polars_result.to_dict(as_series=False)
    assert alopex_result.height == polars_result.height
    assert alopex_result.width == polars_result.width
    assert (
        DataFrame({"id": [1, 2, 3]})
        .lazy()
        .select(col("id").gt(lit(1)).not_().alias("flag"))
        .collect()
        .to_dict(as_series=False)
        == pl.DataFrame({"id": [1, 2, 3]})
        .lazy()
        .select((pl.col("id") > 1).not_().alias("flag"))
        .collect()
        .to_dict(as_series=False)
    )
    with pytest.raises(AlopexError):
        DataFrame(columns).lazy().select([col("missing")]).collect()
    with pytest.raises(pl.exceptions.ColumnNotFoundError):
        pl.DataFrame(columns).lazy().select("missing").collect()


@pytest.mark.parametrize("rows", [0, 5])
def test_parquet_string_concat_matches_polars_across_batches(tmp_path, rows):
    import polars as pl

    path = tmp_path / "offsets.parquet"
    source = pl.DataFrame({"id": [1, 2, 3, 4, 5], "text": ["猫", None, "", "naïve", "🙂"]})
    source.head(rows).write_parquet(path, row_group_size=2)
    expected = pl.scan_parquet(path).select(
        "id", pl.concat_str("text", pl.lit("!")).alias("label")
    ).collect().to_dict(as_series=False)
    lazy = LazyFrame.scan_parquet(str(path)).select(
        col("id"), concat_str("text", lit("!")).alias("label")
    )
    assert lazy.collect().to_dict(as_series=False) == expected
    actual = {"id": [], "label": []}
    with lazy.collect_batches(chunk_size=2) as batches:
        for batch in batches:
            values = batch.to_dict(as_series=False)
            assert list(values) == list(expected)
            for name in actual:
                actual[name].extend(values[name])
    assert actual == expected


def test_polars_1432_csv_parquet_and_streaming_contracts(tmp_path):
    import polars as pl

    assert pl.__version__ == "1.43.2"
    expected = pl.DataFrame(
        {
            "id": list(range(5)),
            "label": [None if index % 3 == 0 else f"row-{index}" for index in range(5)],
        }
    )
    csv_path = tmp_path / "rows.csv"
    parquet_path = tmp_path / "rows.parquet"
    expected.write_csv(csv_path)
    expected.write_parquet(parquet_path)

    for path, alopex_scan, polars_scan in (
        (csv_path, LazyFrame.scan_csv, pl.scan_csv),
        (parquet_path, LazyFrame.scan_parquet, pl.scan_parquet),
    ):
        alopex_lazy = alopex_scan(str(path))
        polars_lazy = polars_scan(path)
        assert alopex_lazy.collect().to_dict(as_series=False) == polars_lazy.collect().to_dict(
            as_series=False
        )

        with alopex_lazy.collect_batches(chunk_size=2) as batches:
            alopex_rows = sum(batch.height for batch in batches)
        polars_rows = sum(batch.height for batch in polars_lazy.collect_batches())
        assert alopex_rows == polars_rows == expected.height

@pytest.mark.parametrize("values", [[True, False, None], [None, False, True], [1, True]])
def test_dataframe_infers_boolean_before_integer(values):
    import polars as pl

    expected = pl.DataFrame({"flag": values})["flag"].to_list()
    for factory in (DataFrame, DataFrame.from_columns):
        actual = factory({"flag": values}).to_dict()["flag"].to_list()
        assert actual == expected
        assert list(map(type, actual)) == list(map(type, expected))


def test_dataframe_strict_boolean_rejects_following_integer():
    import polars as pl

    for factory in (DataFrame, DataFrame.from_columns, pl.DataFrame):
        with pytest.raises(TypeError):
            factory({"flag": [True, 1]})


@pytest.mark.parametrize("values", [[], [None], [False, None]])
def test_dataframe_explicit_boolean_schema(values):
    import polars as pl

    expected = pl.DataFrame({"flag": values}, schema={"flag": pl.Boolean})
    actual = DataFrame({"flag": values}, schema={"flag": "bool"})
    assert actual.to_dict(as_series=False) == expected.to_dict(as_series=False)


def test_diagonal_concat_string_offset_widths(tmp_path):
    import alopex as ap
    import polars as pl

    left = {"k": ["字", None, ""], "a": [1, 2, 3]}
    right = {"k": ["é", None], "b": [False, True]}
    path = tmp_path / "wide.parquet"
    pl.DataFrame(right).write_parquet(path)
    narrow = ap.DataFrame(left)
    wide = ap.LazyFrame.scan_parquet(str(path)).collect()
    inputs = (narrow, wide)
    refs = (pl.DataFrame(left), pl.read_parquet(path))
    for order in ((0, 1), (1, 0)):
        result = ap.concat([inputs[i] for i in order], how="diagonal")
        reference = pl.concat([refs[i] for i in order], how="diagonal")
        assert result.to_dict(as_series=False) == reference.to_dict(as_series=False)
        assert list(result.to_dict(as_series=False)) == reference.columns


def test_direct_series_construction():
    import alopex as ap
    import polars as pl

    assert _signature_shape(ap.Series) == _signature_shape(pl.Series)
    for build in (
        lambda p: p.Series(),
        lambda p: p.Series([None, 1, 3]),
        lambda p: p.Series("named", [1, None, 3]),
        lambda p: p.Series(values=iter([1, 2, None])),
        lambda p: p.Series("text", ["α", None, ""]),
        lambda p: p.Series("lists", [["x"], [], None]),
        lambda p: p.Series("float", [None, 1.5]),
        lambda p: p.Series("empty", dtype=p.Int32),
        lambda p: p.Series(p.Series("src", [1, None])),
        lambda p: p.Series("renamed", p.Series("src", [1, None])),
    ):
        result, expected = build(ap), build(pl)
        assert (result.name, str(result.dtype), result.to_list()) == (
            expected.name, str(expected.dtype), expected.to_list()
        )
    for package in (ap, pl):
        with pytest.raises(TypeError):
            package.Series("x", {"not": "a column"})


@pytest.mark.parametrize("frame_derived", [False, True])
def test_series_int64_scalar_operations(frame_derived):
    import math
    import operator

    import alopex as ap
    import polars as pl

    def column(package, values):
        if frame_derived:
            return package.DataFrame({"x": values}, schema={"x": package.Int64}).to_dict()["x"]
        return package.Series("x", values, dtype=package.Int64)

    for values in ([], [None, None], [-3, 0, None, 5], [2**63 - 1, -(2**63)]):
        subject, reference = column(ap, values), column(pl, values)
        for operation in (operator.add, operator.sub, operator.mul, operator.truediv, operator.gt):
            for rhs in (0, 2, -1, 3, -5):
                result, expected = operation(subject, rhs), operation(reference, rhs)
                assert (result.name, str(result.dtype)) == (expected.name, str(expected.dtype))
                actual_values, expected_values = result.to_list(), expected.to_list()
                assert len(actual_values) == len(expected_values)
                for actual, expected in zip(actual_values, expected_values):
                    if isinstance(expected, float) and math.isnan(expected):
                        assert math.isnan(actual)
                    else:
                        assert actual == expected
        assert subject.to_list() == values
        for series in (subject, reference):
            with pytest.raises(TypeError):
                operator.gt(series, "invalid")


@pytest.mark.parametrize("frame_derived", [False, True])
def test_series_reductions_and_scalar_fill(frame_derived):
    import alopex as ap
    import polars as pl

    def build(package, dtype, values):
        typ = getattr(package, dtype)
        if frame_derived:
            return package.DataFrame({"x": values}, schema={"x": typ}).to_dict()["x"]
        return package.Series("x", values, dtype=typ)

    for dtype, values, fill in (
        ("Int64", [], 0), ("Int64", [None, None], 0), ("Int64", [1, None, 3], 0),
        ("Int64", [2**63 - 1, None, 2**63 - 1], -1),
        ("Int32", [2**31 - 1, None, 2**31 - 1], 2**40),
        ("UInt64", [2**64 - 1, None, 2**64 - 1], 7),
        ("Float64", [0.5, None, -2.0], 0), ("Null", [None, None], 1),
        ("Int32", [None, 1], 0.5),
    ):
        left, right = build(ap, dtype, values), build(pl, dtype, values)
        assert left.sum() == right.sum() and type(left.sum()) is type(right.sum())
        assert left.mean() == right.mean()
        a, b = left.fill_null(fill), right.fill_null(fill)
        assert (a.name, str(a.dtype), a.to_list()) == (b.name, str(b.dtype), b.to_list())
        assert left.to_list() == values
    for pkg in (ap, pl):
        series = build(pkg, "Int64", [None, 2])
        for kwargs in ({}, {"value": 0, "strategy": "zero"}, {"value": 0, "limit": 2}):
            with pytest.raises(ValueError):
                series.fill_null(**kwargs)
