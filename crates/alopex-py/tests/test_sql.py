"""Database.execute_sql / Transaction.execute_sql の契約テスト。

公開ガイド (docs/guides/python.md) が約束する API 形状を検証する:

- ``db.execute_sql(sql)`` / ``db.execute_sql(sql, params)`` (``?`` プレースホルダ)
- SELECT は行の list を返し、各行は列名でアクセスできる (``row["name"]``)
- DML は影響行数 (int)、DDL は None を返す
- ``Transaction.execute_sql`` も同一形状
"""

import datetime as dt
import gc
import io
import json
from decimal import Decimal

import pytest
from alopex import AlopexError, Database, TxnMode


@pytest.fixture()
def users_db(db):
    db.execute_sql(
        """
        CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            email TEXT
        )
        """
    )
    return db


def test_execute_sql_ddl_returns_none(db):
    result = db.execute_sql("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    assert result is None


def test_btree_adaptive_explain_reports_actual_path(db):
    db.execute_sql("CREATE TABLE adaptive (id INT, v INT)")
    db.prepare("INSERT INTO adaptive VALUES (?, ?)").execute_many(
        [[i, i] for i in range(1025)]
    )
    db.execute_sql("CREATE INDEX adaptive_v ON adaptive(v)")
    for count, expected_path, fallback in [
        (100, "IndexScan", "none"),
        (1024, "IndexScan", "none"),
        (1025, "Scan", "CandidateCap"),
    ]:
        query = f"SELECT id FROM adaptive WHERE v < {count}"
        planned = db.execute_sql(f"EXPLAIN {query}")[0]["QUERY PLAN"]
        assert "adaptive=true max_candidates=1024" in planned
        assert "fallback=Scan" in planned
        # Exercise both the database and explicit transaction SQL entrypoints.
        txn = db.begin(TxnMode.READ_ONLY)
        try:
            for execute in [db.execute_sql, txn.execute_sql]:
                document = json.loads(
                    execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {query}")[0]["query_plan"]
                )
                actual = document["physical_plan"]["access_path"]["actual"]
                assert actual["path"] == expected_path
                assert actual["fallback"] == fallback
                assert actual["candidates_examined"] == count
                assert len(execute(query)) == count
        finally:
            txn.rollback()


def test_fts_late_document_error_does_not_return_partial_rows(db):
    db.execute_sql("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)")
    db.execute_sql(
        "INSERT INTO docs VALUES (?, ?), (?, ?)",
        [1, "needle valid prefix", 2, "needle " + ("x" * (1024 * 1024))],
    )
    query = (
        "SELECT row_id, document FROM FTS_SEARCH('docs', 'body', 'needle') "
        "ORDER BY row_id"
    )

    # The same public API can stop after the valid first row without evaluating
    # the later document that exceeds the tokenizer's per-document byte limit.
    assert db.execute_sql(query + " LIMIT 1") == [
        {"row_id": 1, "document": "needle valid prefix"}
    ]

    # Reading the later row fails during document tokenization, not SQL parsing.
    with pytest.raises(Exception, match="document exceeds 1048576 bytes"):
        db.execute_sql(query)

    # execute_sql exposes no partial list, and its connection remains reusable.
    assert db.execute_sql("SELECT id FROM docs ORDER BY id") == [
        {"id": 1},
        {"id": 2},
    ]


def test_parameterized_multiple_statements_fail_before_execution(db):
    db.execute_sql("CREATE TABLE multi_params (id INTEGER PRIMARY KEY)")
    sql = "INSERT INTO multi_params VALUES (?); INSERT INTO multi_params VALUES (?)"
    with pytest.raises(ValueError, match="複数 SQL 文") as error:
        db.execute_sql(sql, [1, 2])
    assert error.value.code == "ALOPEX-PY019"
    assert db.execute_sql("SELECT id FROM multi_params") == []

    txn = db.begin(TxnMode.READ_WRITE)
    with pytest.raises(ValueError, match="複数 SQL 文"):
        txn.execute_sql(sql, [1, 2])
    with pytest.raises(ValueError, match="複数 SQL 文"):
        txn.execute_sql_stream(
            "SELECT ? AS amount; SELECT ? AS amount",
            [Decimal("12345678901234567.89")] * 2,
        )
    assert txn.execute_sql("SELECT id FROM multi_params") == []
    txn.rollback()


def test_transaction_stream_rendered_decimal_is_exact(db):
    value = Decimal("12345678901234567.89")
    txn = db.begin(TxnMode.READ_WRITE)
    try:
        assert list(txn.execute_sql_stream("SELECT ? AS amount", [value])) == [
            {"amount": value}
        ]
        assert list(txn.execute_sql_stream("SELECT -? AS amount", [value])) == [
            {"amount": -value}
        ]
    finally:
        txn.rollback()


@pytest.mark.parametrize(
    "value",
    [
        Decimal("NaN"),
        Decimal("Infinity"),
        Decimal("1E+38"),
        Decimal("1E-39"),
        Decimal("1E+1000000"),
    ],
)
def test_transaction_stream_rejects_unrepresentable_decimal_before_render(db, value):
    txn = db.begin(TxnMode.READ_WRITE)
    try:
        with pytest.raises(ValueError, match="Decimal") as error:
            txn.execute_sql_stream("SELECT ? AS amount", [value])
        assert error.value.code == "ALOPEX-PY017"
    finally:
        txn.rollback()


@pytest.fixture(
    params=[
        "native",
        "mixed",
        "stream",
        "transaction",
        "transaction_stream",
        "prepared",
    ]
)
def decimal_query(db, request):
    """Exercise native bindings and both public SQL-rendering paths."""
    api = request.param
    txn = db.begin(TxnMode.READ_WRITE) if api.startswith("transaction") else None
    statement = db.prepare("SELECT ? AS value") if api == "prepared" else None

    def execute(value):
        sql = "SELECT ? AS value"
        if api == "mixed":
            return db.execute_sql(
                "SELECT ? AS value, ? AS at", [value, dt.datetime(2024, 1, 1)]
            )[0]["value"]
        if statement is not None:
            statement.bind(1, value)
            return statement.execute()[0]["value"]
        owner = txn if txn is not None else db
        if api.endswith("stream"):
            rows = list(owner.execute_sql_stream(sql, [value]))
            assert len(rows) == 1
            return rows[0]["value"]
        return owner.execute_sql(sql, [value])[0]["value"]

    try:
        yield execute
    finally:
        if statement is not None:
            statement.finalize()
        if txn is not None:
            txn.rollback()


@pytest.mark.parametrize("capitals", [0, 1])
def test_decimal_paths_match_tuple_reference(decimal_query, capitals):
    from decimal import localcontext

    # Cover precision, scale, sign, zero, trailing zeros, and scientific notation.
    # The oracle uses Decimal's tuple, independently of the Rust text parser.
    with localcontext() as context:
        context.capitals = capitals
        for digits in ["0", "1", "10", "1000", "9" * 37, "9" * 38, "9" * 39]:
            for exponent in [-1000000, -39, -38, -7, -6, -2, 0, 1, 37, 38, 1000000]:
                for sign in [0, 1]:
                    value = Decimal((sign, tuple(map(int, digits)), exponent))
                    parts = value.as_tuple()
                    width = len(parts.digits) + max(parts.exponent, 0)
                    valid = -38 <= parts.exponent <= 38 and width <= 38
                    if valid:
                        result = decimal_query(value)
                        assert result == value, (value, result)
                        assert result.as_tuple().exponent == min(exponent, 0)
                    else:
                        with pytest.raises(ValueError, match="Decimal"):
                            decimal_query(value)
        for text in ["NaN", "-NaN123", "sNaN", "Infinity", "-Infinity"]:
            with pytest.raises(ValueError, match="Decimal"):
                decimal_query(Decimal(text))


def test_decimal_subclass_keeps_formatting_contract(decimal_query):
    class FormattedDecimal(Decimal):
        def __str__(self):
            raise AssertionError("subclasses must use their existing format hook")

    value = FormattedDecimal("1.2300")
    result = decimal_query(value)
    assert result == Decimal("1.2300")
    assert result.as_tuple().exponent == -4


def test_parameter_binding_keeps_native_and_mixed_paths(db):
    db.execute_sql("CREATE TABLE native_params (id INTEGER PRIMARY KEY, label TEXT)")
    assert db.execute_sql("INSERT INTO native_params VALUES (?, ?)", [10, "direct"]) == 1

    native_statement = db.prepare("INSERT INTO native_params VALUES (?, ?)")
    native_statement.bind(1, 11)
    native_statement.bind(2, "prepared")
    assert native_statement.execute() == 1

    db.execute_sql("CREATE TABLE mixed_params (id INTEGER PRIMARY KEY, at TIMESTAMP)")
    timestamp = dt.datetime(2024, 5, 4, 3, 2, 1)

    assert db.execute_sql("INSERT INTO mixed_params VALUES (?, ?)", [1, timestamp]) == 1

    mixed_float = db.execute_sql(
        "SELECT ? AS value, ? AS at",
        [2.0, timestamp],
    )
    assert type(mixed_float[0]["value"]) is float
    assert mixed_float[0]["value"] == 2.0

    statement = db.prepare("INSERT INTO mixed_params VALUES (?, ?)")
    statement.bind(1, 2)
    statement.bind(2, timestamp)
    assert statement.execute() == 1

    assert db.execute_sql("SELECT id FROM native_params ORDER BY id") == [{"id": 10}, {"id": 11}]
    assert db.execute_sql("SELECT id FROM mixed_params ORDER BY id") == [{"id": 1}, {"id": 2}]


def test_native_float_parameters_preserve_double_type(db):
    assert db.execute_sql("SELECT ? / 2 AS value", [5.0]) == [{"value": 2.5}]

    prepared = db.prepare("SELECT ? AS value")
    prepared.bind(1, 2.0)
    assert prepared.execute() == [{"value": 2.0}]

    selected = db.execute_sql("SELECT ? AS value", [2.0])
    assert type(selected[0]["value"]) is float
    assert selected == [{"value": 2.0}]

    db.execute_sql("CREATE TABLE double_params (id BIGINT PRIMARY KEY, value DOUBLE)")
    assert db.execute_sql("INSERT INTO double_params VALUES (?, ?)", [1, 1e20]) == 1
    assert db.execute_sql("SELECT value FROM double_params") == [{"value": 1e20}]


def test_exact_decimal_parameters_use_native_transaction_bindings(db):
    value = Decimal("12345678901234567.89")
    boundary = Decimal(12345678901234567890123456789012345678)
    db.execute_sql("CREATE TABLE decimal_params (id INTEGER PRIMARY KEY, amount DECIMAL(30,2))")
    txn = db.begin(TxnMode.READ_WRITE)
    boundary_statement = txn.prepare("SELECT ? AS value")
    boundary_statement.bind(1, boundary)
    assert boundary_statement.execute() == [{"value": boundary}]
    boundary_statement.finalize()
    statement = txn.prepare("INSERT INTO decimal_params VALUES (?, ?)")
    statement.bind(1, 1)
    statement.bind(2, value)
    assert statement.execute() == 1
    assert statement.execute_many([[2, value], [3, Decimal("0.01")]]) == [1, 1]
    assert txn.execute_many("INSERT INTO decimal_params VALUES (?, ?)", [[4, value]]) == [1]
    for invalid in [Decimal("NaN"), Decimal("Infinity"), Decimal("1E+38"), Decimal("1E-39")]:
        with pytest.raises(ValueError, match="Decimal"):
            statement.bind(2, invalid)
    txn.commit()
    statement.finalize()
    assert db.execute_sql("SELECT id, amount FROM decimal_params ORDER BY id") == [
        {"id": 1, "amount": value},
        {"id": 2, "amount": value},
        {"id": 3, "amount": Decimal("0.01")},
        {"id": 4, "amount": value},
    ]


@pytest.mark.parametrize(
    ("column_type", "value"),
    [
        ("DECIMAL(38,0)", Decimal(-99999999999999999999999999999999999999)),
        ("DECIMAL(38,38)", Decimal("-1E-38")),
    ],
)
def test_transaction_decimal_extremes_survive_reopen(tmp_path, column_type, value):
    path = str(tmp_path / "decimal-extremes")
    database = Database.open(path)
    try:
        database.execute_sql(
            f"CREATE TABLE decimal_extremes (id INTEGER PRIMARY KEY, amount {column_type})"
        )
        transaction = database.begin(TxnMode.READ_WRITE)
        statement = transaction.prepare("INSERT INTO decimal_extremes VALUES (?, ?)")
        assert statement.execute_many([[1, value]]) == [1]
        statement.finalize()
        transaction.commit()
    finally:
        database.close()

    reopened = Database.open(path)
    try:
        assert reopened.execute_sql("SELECT amount FROM decimal_extremes") == [
            {"amount": value}
        ]
    finally:
        reopened.close()


def test_transaction_parameters_use_native_prepared_values(db):
    dimensions = 70_000
    values = [0.5] * dimensions
    middle = dimensions // 2
    values[middle] = -0.25
    db.execute_sql(
        f"CREATE TABLE transaction_params (id INTEGER PRIMARY KEY, value VECTOR({dimensions}))"
    )

    transaction = db.begin(TxnMode.READ_WRITE)
    selected = transaction.execute_sql("SELECT ? / 2 AS value", [5.0])
    assert type(selected[0]["value"]) is float
    assert selected == [{"value": 2.5}]
    assert (
        transaction.execute_sql("INSERT INTO transaction_params VALUES (?, ?)", [1, values])
        == 1
    )
    transaction.commit()

    stored = db.execute_sql("SELECT value FROM transaction_params")
    assert len(stored[0]["value"]) == dimensions
    assert stored[0]["value"][0] == 0.5
    assert stored[0]["value"][middle] == -0.25
    assert stored[0]["value"][-1] == 0.5


def test_transaction_native_text_parameter_does_not_expand_sql(db):
    payload = "x" * 1_048_576
    transaction = db.begin(TxnMode.READ_WRITE)
    try:
        selected = transaction.execute_sql("SELECT ? AS value", [payload])
        assert type(selected[0]["value"]) is str
        assert selected == [{"value": payload}]
    finally:
        transaction.rollback()


def test_transaction_mixed_parameters_fall_back_to_rendered_sql(db):
    transaction = db.begin(TxnMode.READ_WRITE)
    timestamp = dt.datetime(2024, 5, 4, 3, 2, 1)

    selected = transaction.execute_sql(
        "SELECT ? AS value, ? AS at",
        [2.0, timestamp],
    )

    assert type(selected[0]["value"]) is float
    assert selected[0]["value"] == 2.0
    transaction.rollback()


def test_prepared_execute_many_is_atomic(db):
    db.execute_sql("CREATE TABLE batch_items (id INTEGER PRIMARY KEY, embedding VECTOR(2))")
    statement = db.prepare("INSERT INTO batch_items VALUES (?, ?)")

    assert statement.execute_many(((1, (1.0, 0.0)), (2, (0.0, 1.0)))) == [1, 1]
    assert db.execute_sql("SELECT id FROM batch_items ORDER BY id") == [{"id": 1}, {"id": 2}]

    db.execute_sql("DELETE FROM batch_items")
    with pytest.raises(AlopexError):
        statement.execute_many([[1, [1.0, 0.0]], [1, [0.0, 1.0]]])
    assert db.execute_sql("SELECT id FROM batch_items") == []

    with pytest.raises(
        ValueError,
        match="プレースホルダ 2 個に対しパラメータ 1 個",
    ) as error:
        statement.execute_many([[3]])
    assert error.value.code == "ALOPEX-PY015"
    with pytest.raises(TypeError):
        statement.execute_many([{"id": 3, "embedding": [1.0, 0.0]}])


@pytest.mark.parametrize("close_first", [False, True])
def test_prepared_finalize_releases_database_handle(tmp_path, close_first):
    path = str(tmp_path / "prepared-finalize")
    database = Database.open(path)
    database.execute_sql("CREATE TABLE items (id INTEGER PRIMARY KEY)")
    database.execute_sql("INSERT INTO items VALUES (1)")
    statement = database.prepare("SELECT id FROM items")
    if close_first:
        database.close()
    statement.finalize()
    if not close_first:
        database.close()

    # Keep both wrappers alive: garbage collection must not release this lock.
    reopened = Database.open(path)
    try:
        assert reopened.execute_sql("SELECT id FROM items") == [{"id": 1}]
        with pytest.raises(AlopexError, match="prepared statement is finalized"):
            statement.finalize()
        with pytest.raises(AlopexError, match="prepared statement is finalized"):
            statement.execute()
        with pytest.raises(AlopexError, match="prepared statement is finalized"):
            statement.parameter_count()
    finally:
        reopened.close()


@pytest.mark.parametrize("operation", ["select", "native", "rendered", "many"])
def test_prepared_rejects_execute_after_database_close(tmp_path, operation):
    path = str(tmp_path / "prepared-closed")
    database = Database.open(path)
    database.execute_sql("CREATE TABLE items (id INTEGER PRIMARY KEY, at TIMESTAMP)")
    database.execute_sql("INSERT INTO items VALUES (1, NULL)")
    sql = "SELECT id FROM items" if operation == "select" else "INSERT INTO items VALUES (?, ?)"
    statement = database.prepare(sql)
    if operation in ("native", "rendered"):
        statement.bind(1, 2)
        statement.bind(2, dt.datetime(2024, 5, 4, 3, 2, 1) if operation == "rendered" else None)
    database.close()
    try:
        with pytest.raises(AlopexError, match="database is closed"):
            statement.parameter_count()
        with pytest.raises(AlopexError, match="database is closed"):
            if operation == "many":
                statement.execute_many([[2, None], [3, None]])
            else:
                statement.execute()
    finally:
        statement.finalize()

    reopened = Database.open(path)
    try:
        assert reopened.execute_sql("SELECT id FROM items ORDER BY id") == [{"id": 1}]
    finally:
        reopened.close()


def test_prepared_active_handle_guides_reopen_error(tmp_path):
    path = str(tmp_path / "prepared-owner")
    database = Database.open(path)
    statement = database.prepare("SELECT 1 AS value")
    database.close()
    try:
        with pytest.raises(AlopexError, match="already open") as error:
            Database.open(path)
        assert "already open in this process" in str(error.value)
        assert "PreparedStatement" in str(error.value)
    finally:
        statement.finalize()
    reopened = Database.open(path)
    try:
        assert reopened.execute_sql("SELECT 1 AS value") == [{"value": 1}]
    finally:
        reopened.close()


def test_execute_sql_portable_metadata_exact_rows(db):
    db.execute_sql('CREATE TABLE "Order Items" (id BIGINT, label TEXT)')

    assert db.execute_sql("SHOW TABLES") == [{"table_name": "Order Items"}]
    assert db.execute_sql('DESC "Order Items"') == [
        {
            "column_name": "id",
            "column_type": "BIGINT",
            "null": "YES",
            "key": "",
            "default": None,
            "extra": "",
        },
        {
            "column_name": "label",
            "column_type": "TEXT",
            "null": "YES",
            "key": "",
            "default": None,
            "extra": "",
        },
    ]
    assert db.execute_sql(
        "SELECT table_name, column_name, ordinal_position "
        "FROM information_schema.columns ORDER BY ordinal_position"
    ) == [
        {"table_name": "Order Items", "column_name": "id", "ordinal_position": 1},
        {"table_name": "Order Items", "column_name": "label", "ordinal_position": 2},
    ]


def test_execute_sql_explain_json_is_machine_readable_and_redacts_params(db):
    db.execute_sql("CREATE TABLE explain_items (id INTEGER PRIMARY KEY, secret TEXT)")
    rows = db.execute_sql(
        "EXPLAIN (FORMAT JSON) SELECT id FROM explain_items WHERE secret = ?",
        ["never-show-this"],
    )
    payload = rows[0]["query_plan"]
    assert "never-show-this" not in payload
    document = json.loads(payload)
    assert document["schema"] == "alopex.explain"
    assert document["version"] == 1
    assert document["physical_plan"]["engine"] == "logical-direct"


def test_execute_sql_insert_returns_rows_affected(users_db):
    result = users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'alice@example.com')"
    )
    assert result == 1


def test_execute_sql_merge_updates_matches_and_inserts_non_matches(db):
    db.execute_sql("CREATE TABLE target (id BIGINT PRIMARY KEY, value TEXT)")
    db.execute_sql("CREATE TABLE source (id BIGINT, value TEXT)")
    db.execute_sql("INSERT INTO target VALUES (1, 'old')")
    db.execute_sql("INSERT INTO source VALUES (1, 'updated'), (2, 'inserted')")

    assert (
        db.execute_sql(
            "MERGE INTO target USING source ON target.id = source.id "
            "WHEN MATCHED THEN UPDATE SET value = source.value "
            "WHEN NOT MATCHED THEN INSERT (id, value) "
            "VALUES (source.id, source.value)"
        )
        == 2
    )
    assert db.execute_sql("SELECT id, value FROM target ORDER BY id") == [
        {"id": 1, "value": "updated"},
        {"id": 2, "value": "inserted"},
    ]


def test_execute_sql_merge_matched_only_matches_reference_corpus(db):
    db.execute_sql("CREATE TABLE dml_target (id INTEGER PRIMARY KEY, value TEXT)")
    db.execute_sql("CREATE TABLE dml_source (id INTEGER, value TEXT)")
    db.execute_sql("INSERT INTO dml_target VALUES (1, 'old')")
    db.execute_sql("INSERT INTO dml_source VALUES (1, 'updated')")

    assert (
        db.execute_sql(
            "MERGE INTO dml_target USING dml_source "
            "ON dml_target.id = dml_source.id "
            "WHEN MATCHED THEN UPDATE SET value = dml_source.value"
        )
        == 1
    )
    assert db.execute_sql("SELECT id, value FROM dml_target ORDER BY id") == [
        {"id": 1, "value": "updated"}
    ]


def test_execute_sql_select_returns_list_of_name_accessible_rows(users_db):
    users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'alice@example.com')"
    )
    results = users_db.execute_sql("SELECT * FROM users WHERE id = 1")
    assert isinstance(results, list)
    assert len(results) == 1
    row = results[0]
    assert row["id"] == 1
    assert row["name"] == "Alice"
    assert row["email"] == "alice@example.com"


def test_execute_sql_select_iteration_matches_guide_usage(users_db):
    users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES "
        "(1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com')"
    )
    results = users_db.execute_sql("SELECT * FROM users ORDER BY id")
    rendered = [f"User: {row['name']} ({row['email']})" for row in results]
    assert rendered == [
        "User: Alice (alice@example.com)",
        "User: Bob (bob@example.com)",
    ]


def test_execute_sql_select_empty_returns_empty_list(users_db):
    assert users_db.execute_sql("SELECT * FROM users") == []


def test_execute_sql_cte_column_name_list_renames_result_keys(db):
    rows = db.execute_sql(
        "WITH renamed(identifier, label) AS (SELECT 7, 'seven') "
        "SELECT label, identifier FROM renamed"
    )
    assert rows == [{"label": "seven", "identifier": 7}]


def test_execute_sql_recursive_cte_reaches_fixed_point(db):
    rows = db.execute_sql(
        "WITH RECURSIVE counter(n) AS ("
        "SELECT 1 UNION ALL SELECT n + 1 FROM counter WHERE n < 4"
        ") SELECT n FROM counter ORDER BY n"
    )
    assert rows == [{"n": 1}, {"n": 2}, {"n": 3}, {"n": 4}]


def test_execute_sql_recursive_cte_resource_limit_has_stable_code(db):
    with pytest.raises(AlopexError) as raised:
        db.execute_sql(
            "WITH RECURSIVE cycle(n) AS ("
            "SELECT 1 UNION ALL SELECT n FROM cycle"
            ") SELECT n FROM cycle"
        )

    assert raised.value.code == "ALOPEX-E003"
    assert "recursive CTE 'cycle' reached iteration limit" in str(raised.value)


def test_execute_sql_lag_and_lead_preserve_exact_rows(db):
    db.execute_sql(
        "CREATE TABLE samples (id INTEGER PRIMARY KEY, region TEXT, value INTEGER)"
    )
    db.execute_sql(
        "INSERT INTO samples VALUES "
        "(1, 'east', 10), (2, 'east', 20), "
        "(3, 'west', 30), (4, 'west', 40)"
    )

    rows = db.execute_sql(
        "SELECT id, "
        "LAG(value, 1, -1) OVER (PARTITION BY region ORDER BY id) AS previous, "
        "LEAD(value) OVER (PARTITION BY region ORDER BY id) AS following, "
        "value - LAG(value, 1, value) "
        "OVER (PARTITION BY region ORDER BY id) AS delta "
        "FROM samples ORDER BY id"
    )
    assert rows == [
        {"id": 1, "previous": -1, "following": 20, "delta": 0},
        {"id": 2, "previous": 10, "following": None, "delta": 10},
        {"id": 3, "previous": -1, "following": 40, "delta": 0},
        {"id": 4, "previous": 30, "following": None, "delta": 10},
    ]


def test_execute_sql_rows_and_range_frames_preserve_exact_rows(db):
    db.execute_sql(
        "CREATE TABLE frame_samples "
        "(id INTEGER PRIMARY KEY, amount INTEGER, qty INTEGER)"
    )
    db.execute_sql(
        "INSERT INTO frame_samples VALUES "
        "(1, 10, 3), (2, 20, 1), (3, 20, 5), (4, 30, 2)"
    )
    rows = db.execute_sql(
        "SELECT id, "
        "SUM(qty) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) "
        "AS physical, "
        "SUM(qty) OVER (ORDER BY amount RANGE CURRENT ROW) AS peers "
        "FROM frame_samples ORDER BY id"
    )
    assert rows == [
        {"id": 1, "physical": 4, "peers": 3},
        {"id": 2, "physical": 9, "peers": 6},
        {"id": 3, "physical": 8, "peers": 6},
        {"id": 4, "physical": 7, "peers": 2},
    ]


def test_execute_sql_value_and_distribution_windows_preserve_exact_rows(db):
    db.execute_sql(
        "CREATE TABLE window_samples "
        "(id INTEGER PRIMARY KEY, amount INTEGER)"
    )
    db.execute_sql(
        "INSERT INTO window_samples VALUES "
        "(1, 10), (2, 20), (3, 20), (4, 30)"
    )
    rows = db.execute_sql(
        "SELECT id, "
        "FIRST_VALUE(id) OVER (ORDER BY amount) AS first_id, "
        "LAST_VALUE(id) OVER (ORDER BY amount) AS last_id, "
        "NTH_VALUE(id, 2) OVER (ORDER BY amount) AS second_id, "
        "NTILE(3) OVER (ORDER BY amount) AS bucket, "
        "PERCENT_RANK() OVER (ORDER BY amount) AS percent_rank, "
        "CUME_DIST() OVER (ORDER BY amount) AS cume_dist "
        "FROM window_samples ORDER BY id"
    )
    assert rows == [
        {
            "id": 1,
            "first_id": 1,
            "last_id": 1,
            "second_id": None,
            "bucket": 1,
            "percent_rank": 0.0,
            "cume_dist": 0.25,
        },
        {
            "id": 2,
            "first_id": 1,
            "last_id": 3,
            "second_id": 2,
            "bucket": 1,
            "percent_rank": 1.0 / 3.0,
            "cume_dist": 0.75,
        },
        {
            "id": 3,
            "first_id": 1,
            "last_id": 3,
            "second_id": 2,
            "bucket": 2,
            "percent_rank": 1.0 / 3.0,
            "cume_dist": 0.75,
        },
        {
            "id": 4,
            "first_id": 1,
            "last_id": 4,
            "second_id": 2,
            "bucket": 3,
            "percent_rank": 1.0,
            "cume_dist": 1.0,
        },
    ]


def test_execute_sql_named_windows_and_qualify_preserve_exact_rows(db):
    db.execute_sql(
        "CREATE TABLE qualify_samples "
        "(id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)"
    )
    db.execute_sql(
        "INSERT INTO qualify_samples VALUES "
        "(1, 'east', 10), (2, 'east', 20), "
        "(3, 'west', 30), (4, 'west', 30)"
    )
    rows = db.execute_sql(
        "SELECT id, ROW_NUMBER() OVER ranked AS row_number "
        "FROM qualify_samples "
        "WINDOW ranked AS (base ORDER BY amount DESC, id), "
        "base AS (PARTITION BY region) "
        "QUALIFY row_number = 1 ORDER BY id"
    )
    assert rows == [
        {"id": 2, "row_number": 1},
        {"id": 3, "row_number": 1},
    ]


def test_execute_sql_values_query_preserves_exact_rows(db):
    rows = db.execute_sql("VALUES (2, 'b'), (1, 'a') ORDER BY column1")
    assert rows == [
        {"column1": 1, "column2": "a"},
        {"column1": 2, "column2": "b"},
    ]


def test_execute_sql_standard_predicates_preserve_exact_values(db):
    rows = db.execute_sql(
        "SELECT TRUE IS TRUE AS truth_value, "
        "NULL IS DISTINCT FROM 1 AS distinct_null, "
        "(1, 2) < (1, 3) AS row_less, "
        "(1, NULL) = (1, NULL) AS row_unknown"
    )
    assert rows == [
        {
            "truth_value": True,
            "distinct_null": True,
            "row_less": True,
            "row_unknown": None,
        }
    ]


def test_execute_sql_try_cast_preserves_values_and_cast_errors(db):
    rows = db.execute_sql(
        "SELECT TRY_CAST('42' AS INTEGER) AS parsed, "
        "TRY_CAST('bad' AS INTEGER) AS rejected, "
        "TRY_CAST([1.0, 2.0] AS VECTOR(3)) AS wrong_dimension"
    )
    assert rows == [
        {"parsed": 42, "rejected": None, "wrong_dimension": None}
    ]

    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT CAST('bad' AS INTEGER)")
    rendered = str(captured.value)
    assert "ALOPEX-E004" in rendered
    assert "cannot cast Text to INTEGER" in rendered
    assert "TypedExpr" not in rendered


def test_execute_sql_fetch_pagination_and_with_ties(db):
    db.execute_sql("CREATE TABLE pages (id INTEGER PRIMARY KEY, score INTEGER)")
    db.execute_sql(
        "INSERT INTO pages (id, score) VALUES "
        "(1, 10), (2, 20), (3, 20), (4, 20), (5, 30), (6, NULL)"
    )

    ties = db.execute_sql(
        "SELECT id FROM pages ORDER BY score FETCH FIRST 2 ROWS WITH TIES"
    )
    assert [row["id"] for row in ties] == [1, 2, 3, 4]

    fetched = db.execute_sql(
        "SELECT id FROM pages ORDER BY id OFFSET 2 ROWS FETCH NEXT 2 ROWS ONLY"
    )
    assert [row["id"] for row in fetched] == [3, 4]

    # `?` placeholders keep working through the documented params substitution
    # (true bind parameters are tracked by issue #166).
    limited = db.execute_sql("SELECT id FROM pages ORDER BY id LIMIT ?", [2])
    assert [row["id"] for row in limited] == [1, 2]

    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT id FROM pages LIMIT -1")
    assert "LIMIT must not be negative" in str(captured.value)

    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT id FROM pages FETCH FIRST 2 ROWS WITH TIES")
    assert "WITH TIES requires ORDER BY" in str(captured.value)


def test_execute_sql_distinct_on_preserves_exact_rows(db):
    db.execute_sql(
        "CREATE TABLE sales (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)"
    )
    db.execute_sql(
        "INSERT INTO sales (id, region, amount) VALUES "
        "(1, 'east', 100), (2, 'east', 50), (3, 'west', 75), "
        "(4, 'west', 75), (5, NULL, 10), (6, NULL, 5)"
    )

    rows = db.execute_sql(
        "SELECT DISTINCT ON (region) region, amount FROM sales "
        "ORDER BY region, amount"
    )
    assert rows == [
        {"region": "east", "amount": 50},
        {"region": "west", "amount": 75},
        {"region": None, "amount": 5},
    ]

    # D4 tie contract: the two west rows tie on amount; the schema-order
    # tie-breaker deterministically elects id 3.
    tie = db.execute_sql(
        "SELECT DISTINCT ON (region) id FROM sales WHERE region = 'west' "
        "ORDER BY region, amount"
    )
    assert [row["id"] for row in tie] == [3]


def test_execute_sql_distinct_on_order_by_mismatch_raises(db):
    db.execute_sql(
        "CREATE TABLE sales (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)"
    )
    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT DISTINCT ON (region) region FROM sales ORDER BY amount")
    rendered = str(captured.value)
    assert (
        "SELECT DISTINCT ON expressions must match initial ORDER BY expressions"
        in rendered
    )
    assert "ALOPEX-T014" in rendered


def test_execute_sql_grouping_sets_distinguish_placeholder_nulls(db):
    db.execute_sql(
        "CREATE TABLE gs_sales (id INTEGER PRIMARY KEY, region TEXT, "
        "product TEXT, amount INTEGER)"
    )
    db.execute_sql(
        "INSERT INTO gs_sales VALUES "
        "(1, 'east', 'a', 10), (2, 'east', 'b', 20), "
        "(3, 'west', 'a', 30), (4, NULL, 'b', 40)"
    )

    # The real NULL region maps to Python None with GROUPING(region) == 0;
    # the ROLLUP grand-total placeholder is also None but carries g == 1
    # (issue #149, D7).
    rows = db.execute_sql(
        "SELECT region, SUM(amount) AS total, GROUPING(region) AS g "
        "FROM gs_sales GROUP BY ROLLUP(region) ORDER BY g, region NULLS FIRST"
    )
    assert rows == [
        {"region": None, "total": 40, "g": 0},
        {"region": "east", "total": 30, "g": 0},
        {"region": "west", "total": 30, "g": 0},
        {"region": None, "total": 100, "g": 1},
    ]

    sets = db.execute_sql(
        "SELECT region, product, COUNT(*) AS c, "
        "GROUPING(region, product) AS gid FROM gs_sales "
        "GROUP BY GROUPING SETS ((region), (product), ()) "
        "ORDER BY gid, region NULLS FIRST, product NULLS FIRST"
    )
    assert sets == [
        {"region": None, "product": None, "c": 1, "gid": 1},
        {"region": "east", "product": None, "c": 2, "gid": 1},
        {"region": "west", "product": None, "c": 1, "gid": 1},
        {"region": None, "product": "a", "c": 2, "gid": 2},
        {"region": None, "product": "b", "c": 2, "gid": 2},
        {"region": None, "product": None, "c": 4, "gid": 3},
    ]

    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT GROUPING(region) FROM gs_sales")
    assert "GROUPING is only allowed in grouped queries" in str(captured.value)


def test_execute_sql_lateral_join_and_table_function(db):
    db.execute_sql(
        "CREATE TABLE lat_parent (id INTEGER PRIMARY KEY, emb VECTOR(2))"
    )
    db.execute_sql(
        "CREATE TABLE lat_child (id INTEGER PRIMARY KEY, parent_id INTEGER, "
        "val INTEGER)"
    )
    db.execute_sql("INSERT INTO lat_parent VALUES (1, [1.0, 2.0]), (2, [3.0, 4.0])")
    db.execute_sql("INSERT INTO lat_child VALUES (10, 1, 100), (11, 1, 200)")

    # A table-function argument sees the preceding FROM item even without the
    # LATERAL keyword (issue #151, D2).
    rows = db.execute_sql(
        "SELECT p.id, u.unnest FROM lat_parent AS p, UNNEST(p.emb) AS u "
        "ORDER BY p.id, u.unnest"
    )
    assert rows == [
        {"id": 1, "unnest": 1.0},
        {"id": 1, "unnest": 2.0},
        {"id": 2, "unnest": 3.0},
        {"id": 2, "unnest": 4.0},
    ]

    # LEFT JOIN LATERAL keeps the unmatched left row as None (D10).
    padded = db.execute_sql(
        "SELECT p.id, l.mx FROM lat_parent AS p LEFT JOIN LATERAL "
        "(SELECT MAX(c.val) AS mx FROM lat_child AS c WHERE c.parent_id = p.id) AS l "
        "ON TRUE ORDER BY p.id"
    )
    assert padded == [{"id": 1, "mx": 200}, {"id": 2, "mx": None}]

    # A relation alias column list renames a base table and requires exact
    # arity (D8).
    renamed = db.execute_sql(
        "SELECT r.a, r.c FROM lat_child AS r(a, b, c) ORDER BY r.a"
    )
    assert renamed == [{"a": 10, "c": 100}, {"a": 11, "c": 200}]

    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT * FROM lat_child AS r(a, b)")
    assert "ALOPEX-T012" in str(captured.value)

    with pytest.raises(AlopexError) as unknown:
        db.execute_sql("SELECT * FROM frobnicate(1) AS f")
    assert "frobnicate" in str(unknown.value)


def test_execute_sql_aggregate_filter_and_percentile_disc(db):
    db.execute_sql(
        "CREATE TABLE metrics (id INTEGER PRIMARY KEY, g TEXT, v INTEGER, name TEXT)"
    )
    db.execute_sql(
        "INSERT INTO metrics VALUES "
        "(1, 'a', 5, 'x'), (2, 'a', 20, 'y'), (3, 'a', NULL, 'z'), "
        "(4, 'b', 30, 'w'), (5, 'b', NULL, NULL), (6, 'b', 20, 'y')"
    )

    rows = db.execute_sql(
        "SELECT g, COUNT(*) FILTER (WHERE v > 10) AS big, "
        "STRING_AGG(name, ',' ORDER BY v DESC, name ASC) AS names, "
        "PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY v) AS median "
        "FROM metrics GROUP BY g ORDER BY g"
    )
    assert rows == [
        {"g": "a", "big": 1, "names": "y,x,z", "median": 5},
        {"g": "b", "big": 2, "names": "w,y", "median": 20},
    ]

    empty = db.execute_sql(
        "SELECT SUM(v) FILTER (WHERE FALSE) AS none, "
        "COUNT(*) FILTER (WHERE FALSE) AS zero FROM metrics"
    )
    assert empty == [{"none": None, "zero": 0}]

    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT SUM(v) WITHIN GROUP (ORDER BY v) FROM metrics")
    rendered = str(captured.value)
    assert "ALOPEX-T007" in rendered
    assert "WITHIN GROUP is only valid for ordered-set aggregate functions" in rendered
    assert "TypedExpr" not in rendered

    with pytest.raises(AlopexError) as captured:
        db.execute_sql("SELECT PERCENTILE_DISC(2.0) WITHIN GROUP (ORDER BY v) FROM metrics")
    assert "PERCENTILE_DISC fraction must be between 0 and 1" in str(captured.value)


def test_execute_sql_grouped_window_composition_preserves_exact_rows(db):
    db.execute_sql(
        "CREATE TABLE samples (id INTEGER PRIMARY KEY, region TEXT, value INTEGER)"
    )
    db.execute_sql(
        "INSERT INTO samples VALUES "
        "(1, 'east', 10), (2, 'east', 20), "
        "(3, 'west', 30), (4, 'west', 40)"
    )

    rows = db.execute_sql(
        "SELECT region, SUM(value) AS total, "
        "RANK() OVER (ORDER BY SUM(value) DESC) AS sales_rank, "
        "SUM(SUM(value)) OVER () AS retained_total "
        "FROM samples GROUP BY region HAVING SUM(value) >= 30 "
        "ORDER BY sales_rank, region"
    )
    assert rows == [
        {"region": "west", "total": 70, "sales_rank": 1, "retained_total": 100},
        {"region": "east", "total": 30, "sales_rank": 2, "retained_total": 100},
    ]


def test_execute_sql_params_binding(users_db):
    users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, ?, ?)",
        [1, "Alice", "alice@example.com"],
    )
    results = users_db.execute_sql(
        "SELECT name, email FROM users WHERE id = ?", [1]
    )
    assert results == [{"name": "Alice", "email": "alice@example.com"}]


def test_execute_sql_params_accepts_tuple_and_none_value(users_db):
    users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, ?, ?)",
        (1, "Alice", None),
    )
    rows = users_db.execute_sql("SELECT email FROM users WHERE id = ?", (1,))
    assert rows == [{"email": None}]


def test_execute_sql_params_escape_quotes(users_db):
    tricky = "O'Brien'; DROP TABLE users; --"
    users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, ?, ?)", [1, tricky, None]
    )
    rows = users_db.execute_sql(
        "SELECT name FROM users WHERE name = ?", [tricky]
    )
    assert rows == [{"name": tricky}]


def test_execute_sql_question_mark_inside_literal_is_not_placeholder(users_db):
    users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, 'wh?t', NULL)", [1]
    )
    rows = users_db.execute_sql("SELECT name FROM users WHERE id = ?", [1])
    assert rows == [{"name": "wh?t"}]


@pytest.mark.parametrize("params", [None, [], ()])
def test_execute_sql_empty_bindings_preserve_literal_and_comment_question_marks(db, params):
    assert db.execute_sql(
        "SELECT 'wh?t' AS value /* block ? */ -- line ?\n", params
    ) == [{"value": "wh?t"}]


@pytest.mark.parametrize("params", [None, [], ()])
def test_execute_sql_empty_bindings_validate_before_transaction_control(db, params):
    for sql in ["SELECT ? AS value", "BEGIN ?"]:
        with pytest.raises(ValueError) as raised:
            db.execute_sql(sql, params)
        assert raised.value.code == "ALOPEX-PY015"
    assert db.execute_sql("SELECT 1 AS value") == [{"value": 1}]


def test_execute_sql_value_types_roundtrip(db):
    db.execute_sql(
        "CREATE TABLE vals (id INTEGER PRIMARY KEY, flag BOOLEAN, ratio DOUBLE, big BIGINT)"
    )
    db.execute_sql(
        "INSERT INTO vals (id, flag, ratio, big) VALUES (?, ?, ?, ?)",
        [1, True, 0.5, 2**40],
    )
    rows = db.execute_sql("SELECT flag, ratio, big FROM vals WHERE id = ?", [1])
    assert rows == [{"flag": True, "ratio": 0.5, "big": 2**40}]


def test_execute_sql_vector_param_roundtrip(db):
    db.execute_sql("CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(3))")
    db.execute_sql(
        "INSERT INTO docs (id, embedding) VALUES (?, ?)",
        [1, [0.25, -1.5, 2.0]],
    )
    rows = db.execute_sql("SELECT embedding FROM docs WHERE id = ?", [1])
    assert rows == [{"embedding": [0.25, -1.5, 2.0]}]


def test_execute_sql_vector_batch_params_do_not_expand_parser_payload(db):
    rows = 400
    dimensions = 128
    db.execute_sql(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(128, L2))"
    )
    sql = "INSERT INTO docs (id, embedding) VALUES " + ", ".join(
        "(?, ?)" for _ in range(rows)
    )
    params = [
        value
        for row in range(rows)
        for value in (row, [0.25] * dimensions)
    ]

    assert db.execute_sql(sql, params) == rows


def test_execute_sql_numpy_vector_param(db):
    np = pytest.importorskip("numpy")
    db.execute_sql("CREATE TABLE docs (id INTEGER PRIMARY KEY, embedding VECTOR(3))")
    embedding = np.array([0.25, -1.5, 2.0], dtype=np.float32)
    db.execute_sql(
        "INSERT INTO docs (id, embedding) VALUES (?, ?)", [1, embedding]
    )
    rows = db.execute_sql("SELECT embedding FROM docs WHERE id = ?", [1])
    assert np.allclose(np.array(rows[0]["embedding"]), embedding)


def test_execute_sql_param_count_mismatch_raises_value_error(users_db):
    with pytest.raises(ValueError):
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [])
    with pytest.raises(ValueError):
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [1, 2])


def test_execute_sql_params_must_be_list_or_tuple(users_db):
    with pytest.raises(TypeError):
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", 1)
    with pytest.raises(TypeError):
        users_db.execute_sql("SELECT * FROM users WHERE name = ?", "Alice")


def test_execute_sql_unsupported_param_type_raises_type_error(users_db):
    with pytest.raises(TypeError):
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [{"a": 1}])


def test_execute_sql_bytes_param_raises_not_implemented(users_db):
    with pytest.raises(NotImplementedError):
        users_db.execute_sql("SELECT * FROM users WHERE name = ?", [b"raw"])


def test_execute_sql_non_finite_float_param_raises_value_error(users_db):
    with pytest.raises(ValueError):
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [float("nan")])
    with pytest.raises(ValueError):
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [float("inf")])


def test_execute_sql_invalid_sql_raises_alopex_error_with_code(db):
    with pytest.raises(AlopexError) as raised:
        db.execute_sql("SELEKT 1 FRUM nowhere")
    assert getattr(raised.value, "code", "").startswith("ALOPEX-")


def test_execute_sql_rejects_nul_sql_before_native_binding(db):
    with pytest.raises(ValueError) as raised:
        db.execute_sql("SELECT 1\0")
    assert raised.value.code == "ALOPEX-PY019"


def test_transaction_execute_sql_rejects_nul_sql_before_native_binding(db):
    transaction = db.begin(TxnMode.READ_WRITE)
    with pytest.raises(ValueError) as raised:
        transaction.execute_sql("SELECT 1\0")
    assert raised.value.code == "ALOPEX-PY019"
    transaction.rollback()


def test_execute_sql_on_closed_database_raises(db):
    db.close()
    with pytest.raises(AlopexError):
        db.execute_sql("SELECT 1")


def test_transaction_execute_sql_commit_visible(users_db):
    txn = users_db.begin(TxnMode.READ_WRITE)
    txn.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, ?, ?)", [1, "Alice", None]
    )
    txn.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, ?, ?)", [2, "Bob", None]
    )
    txn.commit()
    rows = users_db.execute_sql("SELECT id FROM users ORDER BY id")
    assert [row["id"] for row in rows] == [1, 2]


def test_transaction_execute_sql_rollback_discards(users_db):
    txn = users_db.begin(TxnMode.READ_WRITE)
    txn.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, ?, ?)", [1, "Alice", None]
    )
    txn.rollback()
    assert users_db.execute_sql("SELECT id FROM users") == []


def test_transaction_execute_sql_select_within_transaction(users_db):
    txn = users_db.begin(TxnMode.READ_WRITE)
    txn.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, ?, ?)", [1, "Alice", None]
    )
    rows = txn.execute_sql("SELECT name FROM users WHERE id = ?", [1])
    assert rows == [{"name": "Alice"}]
    txn.rollback()


def test_transaction_execute_sql_after_close_raises(users_db):
    txn = users_db.begin(TxnMode.READ_WRITE)
    txn.rollback()
    with pytest.raises(AlopexError):
        txn.execute_sql("SELECT * FROM users")


def test_execute_sql_param_error_codes_are_stable(users_db):
    with pytest.raises(ValueError) as raised:
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [1, 2])
    assert raised.value.code == "ALOPEX-PY015"

    with pytest.raises(TypeError) as raised:
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [{"a": 1}])
    assert raised.value.code == "ALOPEX-PY016"

    with pytest.raises(ValueError) as raised:
        users_db.execute_sql("SELECT * FROM users WHERE id = ?", [float("nan")])
    assert raised.value.code == "ALOPEX-PY017"

    with pytest.raises(NotImplementedError) as raised:
        users_db.execute_sql("SELECT * FROM users WHERE name = ?", [b"raw"])
    assert raised.value.code == "ALOPEX-PY018"


def test_execute_sql_placeholder_inside_comment_is_ignored(users_db):
    users_db.execute_sql(
        "INSERT INTO users (id, name, email) VALUES (?, 'x', NULL) -- comment?",
        [1],
    )
    rows = users_db.execute_sql(
        "SELECT id FROM users /* which? */ WHERE id = ?", [1]
    )
    assert [row["id"] for row in rows] == [1]


def test_execute_sql_nul_character_param_raises_value_error(users_db):
    with pytest.raises(ValueError):
        users_db.execute_sql("SELECT * FROM users WHERE name = ?", ["a\x00b"])


def test_execute_sql_null_vector_is_sql_null_and_skipped_by_hnsw(db):
    db.execute_sql(
        "CREATE TABLE vector_items (id INTEGER PRIMARY KEY, embedding VECTOR(2, L2))"
    )
    db.execute_sql(
        "INSERT INTO vector_items VALUES (1, [0.0, 0.0]), (2, NULL)"
    )
    assert db.execute_sql(
        "SELECT vector_distance(embedding, [0.0, 0.0], 'l2') AS distance, "
        "vector_similarity(embedding, [0.0, 0.0], 'l2') AS similarity "
        "FROM vector_items WHERE id = 2"
    ) == [{"distance": None, "similarity": None}]

    nearest = (
        "SELECT id FROM vector_items "
        "ORDER BY vector_distance(embedding, [0.0, 0.0], 'l2') ASC LIMIT 1"
    )
    assert db.execute_sql(nearest) == [{"id": 1}]
    db.execute_sql("CREATE INDEX vector_items_hnsw ON vector_items (embedding) USING HNSW")
    assert db.execute_sql(nearest) == [{"id": 1}]


def test_all_null_hnsw_survives_updates_and_disk_reopen(tmp_path):
    path = str(tmp_path / "null-vectors.alopex")
    database = Database.open(path)
    database.execute_sql(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(2, L2))"
    )
    database.execute_sql("INSERT INTO items VALUES (1, NULL), (2, NULL)")
    database.execute_sql("CREATE INDEX items_hnsw ON items (embedding) USING HNSW")
    assert database.get_hnsw_stats("items_hnsw").node_count == 0
    nearest = (
        "SELECT id FROM items "
        "ORDER BY vector_distance(embedding, [0.0, 0.0], 'l2') ASC LIMIT 2"
    )
    def assert_null_completion(connection, non_null_id=None):
        exact = connection.execute_sql(nearest + " WITH (enable_hnsw = false)")
        indexed = connection.execute_sql(nearest + " WITH (enable_hnsw = true)")
        for result in (exact, indexed):
            assert len(result) == 2
            assert len({row["id"] for row in result}) == 2
            assert all(row["id"] in {1, 2, 3} for row in result)
            if non_null_id is not None:
                assert result[0] == {"id": non_null_id}
        # NULL ties have no required order; both paths must retain LIMIT rows.

    assert_null_completion(database)
    database.execute_sql("INSERT INTO items VALUES (3, NULL)")
    assert database.get_hnsw_stats("items_hnsw").node_count == 0
    database.execute_sql("UPDATE items SET embedding = [0.0, 0.0] WHERE id = 2")
    assert database.get_hnsw_stats("items_hnsw").node_count == 1
    assert_null_completion(database, non_null_id=2)
    database.execute_sql("UPDATE items SET embedding = NULL WHERE id = 2")
    assert database.get_hnsw_stats("items_hnsw").node_count == 0
    assert_null_completion(database)
    database.close()

    reopened = Database.open(path)
    try:
        assert reopened.execute_sql("SELECT id, embedding FROM items ORDER BY id") == [
            {"id": 1, "embedding": None},
            {"id": 2, "embedding": None},
            {"id": 3, "embedding": None},
        ]
        assert reopened.get_hnsw_stats("items_hnsw").node_count == 0
        assert_null_completion(reopened)
        reopened.execute_sql("UPDATE items SET embedding = [1.0, 0.0] WHERE id = 1")
        assert reopened.get_hnsw_stats("items_hnsw").node_count == 1
        assert_null_completion(reopened, non_null_id=1)
    finally:
        reopened.close()


def test_physical_hnsw_null_updates_match_exact_search(db):
    # Force the indexed path independently of the evolving cost threshold.
    # The smaller NULL regression alone does not prove physical index updates.
    tail = ", 0.0" * 1023
    query_vector = f"[-1.0{tail}]"
    db.execute_sql(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(1024, L2))"
    )
    db.execute_sql("INSERT INTO items VALUES (0, NULL)")
    for item_id in range(1, 1025):
        db.execute_sql(f"INSERT INTO items VALUES ({item_id}, [{item_id - 1}.0{tail}])")
    nearest = (
        f"SELECT id FROM items ORDER BY "
        f"vector_distance(embedding, {query_vector}, 'l2') ASC LIMIT 2"
    )
    assert db.execute_sql(nearest) == [{"id": 1}, {"id": 2}]
    db.execute_sql(
        "CREATE INDEX items_hnsw ON items (embedding) USING HNSW WITH (ef_search = 1024)"
    )
    assert db.get_hnsw_stats("items_hnsw").node_count == 1024
    indexed_query = nearest + " WITH (enable_hnsw = true)"
    plan = next(iter(db.execute_sql("EXPLAIN ANALYZE " + indexed_query)[0].values()))
    assert "HnswSearch index=items_hnsw" in plan, plan
    assert "nodes_visited=" in plan and "nodes_visited=0" not in plan, plan
    assert db.execute_sql(indexed_query) == [{"id": 1}, {"id": 2}]

    db.execute_sql(f"UPDATE items SET embedding = {query_vector} WHERE id = 0")
    db.execute_sql("UPDATE items SET embedding = NULL WHERE id = 1")
    assert db.execute_sql(indexed_query) == [{"id": 0}, {"id": 2}]
    db.execute_sql("UPDATE items SET embedding = NULL WHERE id = 0")
    expected = [{"id": 2}, {"id": 3}]
    assert db.execute_sql(indexed_query) == expected
    assert db.execute_sql(
        f"SELECT vector_distance(embedding, {query_vector}, 'l2') AS distance, "
        f"vector_similarity(embedding, {query_vector}, 'l2') AS similarity "
        "FROM items WHERE id = 0"
    ) == [{"distance": None, "similarity": None}]
    plan = next(iter(db.execute_sql("EXPLAIN ANALYZE " + indexed_query)[0].values()))
    assert "HnswSearch index=items_hnsw" in plan, plan
    assert "nodes_visited=" in plan and "nodes_visited=0" not in plan, plan
    db.execute_sql("DROP INDEX items_hnsw")
    plan = next(iter(db.execute_sql("EXPLAIN " + nearest)[0].values()))
    assert not plan.startswith("HnswSearch"), plan
    assert db.execute_sql(nearest) == expected


def test_columnar_dml_rejects_writes_and_preserves_copied_rows(tmp_path):
    path = tmp_path / "columnar.alopex"
    db = Database.open(str(path))
    db.execute_sql(
        "CREATE TABLE c (id INTEGER PRIMARY KEY, t0 TEXT, price DOUBLE) "
        "WITH (storage='columnar')"
    )
    assert db.copy_from_csv("c", io.BytesIO(b"1,a,1.0\n2,b,2.0\n"), False) == 2
    db.execute_sql("CREATE TABLE source (id INTEGER PRIMARY KEY, price DOUBLE)")
    db.execute_sql("INSERT INTO source VALUES (1, 9.0)")

    select = "SELECT id, t0, price FROM c ORDER BY id"
    copied = [
        {"id": 1, "t0": "a", "price": 1.0},
        {"id": 2, "t0": "b", "price": 2.0},
    ]
    assert db.execute_sql(select) == copied

    for sql in (
        "INSERT INTO c VALUES (3, 'c', 3.0)",
        "UPDATE c SET price = 9.0 WHERE id = 1",
        "UPDATE c SET price = 9.0 WHERE id = 999",
        "DELETE FROM c WHERE id = 2",
        "DELETE FROM c WHERE id = 999",
        (
            "MERGE INTO c USING source ON c.id = source.id "
            "WHEN MATCHED THEN UPDATE SET price = source.price"
        ),
    ):
        with pytest.raises(AlopexError, match="not supported for columnar tables"):
            db.execute_sql(sql)
        assert db.execute_sql(select) == copied, sql

    del db
    gc.collect()
    assert Database.open(str(path)).execute_sql(select) == copied


def test_prepared_execute_many_keeps_400_vectors_out_of_parser_payload(db):
    rows = 400
    dimensions = 128
    db.execute_sql(
        "CREATE TABLE batch_vectors (id INTEGER PRIMARY KEY, embedding VECTOR(128, L2))"
    )
    statement = db.prepare("INSERT INTO batch_vectors (id, embedding) VALUES (?, ?)")
    batch = [[row, [0.25] * dimensions] for row in range(rows)]

    assert statement.execute_many(batch) == [1] * rows
    assert db.execute_sql("SELECT COUNT(*) AS n FROM batch_vectors") == [{"n": rows}]
