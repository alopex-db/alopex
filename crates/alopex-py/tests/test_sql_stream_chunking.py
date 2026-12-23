"""SQL streams read ahead in chunks; their observable contract must not change.

`execute_sql_stream` buffers rows natively before handing them out one by one.
These tests pin what a caller can observe across that buffering: row content and
order, `status`, and the point where each terminal condition is reported.
"""

import threading
import time

import pytest

import alopex
from alopex import TxnMode

ROWS = 3000  # several read-ahead chunks and several cursor batches


def _label(i):
    return "NULL" if i % 11 == 0 else f"'l{i % 7}'"


def _big(i):
    return "NULL" if i % 13 == 0 else str(i * 1_000_003)


@pytest.fixture
def db():
    database = alopex.Database.new()
    database.execute_sql(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, big BIGINT, "
        "flag BOOLEAN, label TEXT, ratio DOUBLE)"
    )
    for start in range(0, ROWS, 200):
        values = ",".join(
            f"({i},{i % 9},{_big(i)},{'true' if i % 3 else 'false'},{_label(i)},{i}.25)"
            for i in range(start, min(start + 200, ROWS))
        )
        database.execute_sql(f"INSERT INTO t VALUES {values}")
    yield database
    try:
        database.close()
    except Exception:
        pass


QUERIES = [
    "SELECT * FROM t",
    "SELECT id, label FROM t WHERE flag = true",
    "SELECT id FROM t WHERE flag <> true",
    "SELECT id FROM t WHERE grp = 4",
    "SELECT id FROM t WHERE id >= 2990",
    "SELECT id FROM t WHERE big > 5000000000",
    "SELECT id FROM t WHERE big IS NULL",
    "SELECT id, id FROM t WHERE id > 2500",
    "SELECT id + 1 AS nxt, label FROM t WHERE ratio > 100.5",
    "SELECT id FROM t WHERE id < 0",
    "SELECT id FROM t LIMIT 0",
    "SELECT id FROM t LIMIT 1",
    "SELECT id FROM t LIMIT 512",
    "SELECT id FROM t LIMIT 513 OFFSET 7",
    "SELECT id FROM t WHERE flag = false LIMIT 700 OFFSET 100",
    "SELECT id FROM t OFFSET 2990",
    "SELECT id FROM t OFFSET 5000",
    "SELECT 1 + 2 AS v",
]


@pytest.mark.parametrize("query", QUERIES)
def test_stream_rows_match_execute_sql(db, query):
    expected = db.execute_sql(query)
    with db.execute_sql_stream(query) as stream:
        rows = list(stream)
        assert rows == expected
        status = stream.status
    assert status["terminal"] == "exhausted"
    assert status["rows_delivered"] == len(expected)


def test_status_counts_delivered_rows_not_buffered_rows(db):
    with db.execute_sql_stream("SELECT id FROM t") as stream:
        for _ in range(5):
            next(stream)
        assert stream.status["rows_delivered"] == 5
        assert stream.status["terminal"] == "open"
        for _ in range(600):
            next(stream)
        assert stream.status["rows_delivered"] == 605
        assert stream.status["terminal"] == "open"


def test_exhausted_stream_stays_exhausted(db):
    stream = db.execute_sql_stream("SELECT id FROM t LIMIT 3")
    assert [row["id"] for row in stream] == [0, 1, 2]
    with pytest.raises(StopIteration):
        next(stream)
    assert stream.status["terminal"] == "exhausted"


@pytest.mark.parametrize("action", ["close", "cancel"])
def test_close_and_cancel_discard_buffered_rows(db, action):
    with db.execute_sql_stream("SELECT id FROM t") as stream:
        for _ in range(3):
            next(stream)
        getattr(stream, action)()
        with pytest.raises(alopex.AlopexError) as error:
            next(stream)
        expected = "stream_closed" if action == "close" else "stream_cancelled"
        assert error.value.code == expected
        assert stream.status["rows_delivered"] == 3
        assert stream.status["terminal"] == ("closed" if action == "close" else "cancelled")


def test_resource_limit_is_reported_after_the_rows_before_it():
    database = alopex.Database.new()
    database.execute_sql("CREATE TABLE r (id INTEGER PRIMARY KEY, body TEXT)")
    for start in range(0, 1500, 100):
        values = ",".join(
            f"({i},'{'x' * (5000 if i == 700 else 10)}')" for i in range(start, start + 100)
        )
        database.execute_sql(f"INSERT INTO r VALUES {values}")
    stream = database.execute_sql_stream("SELECT id, body FROM r", resource_limit_bytes=1000)
    delivered = 0
    with pytest.raises(alopex.AlopexError) as error:
        for _ in stream:
            delivered += 1
    assert error.value.code == "stream_resource_limit"
    assert delivered == 700
    assert stream.status["terminal"] == "resource_limit"
    assert stream.status["rows_delivered"] == 700
    with pytest.raises(alopex.AlopexError) as again:
        next(stream)
    assert again.value.code == "stream_resource_limit"


def test_evaluation_error_is_reported_after_the_rows_before_it():
    database = alopex.Database.new()
    database.execute_sql("CREATE TABLE z (id INTEGER PRIMARY KEY, d INTEGER)")
    for start in range(0, 1500, 100):
        values = ",".join(f"({i},{0 if i == 1200 else 1})" for i in range(start, start + 100))
        database.execute_sql(f"INSERT INTO z VALUES {values}")
    stream = database.execute_sql_stream("SELECT id FROM z WHERE 100 / d > 0")
    delivered = 0
    with pytest.raises(alopex.AlopexError) as error:
        for _ in stream:
            delivered += 1
    assert delivered == 1200
    assert "division by zero" in str(error.value)
    assert stream.status["terminal"] == "failed"
    assert stream.status["rows_delivered"] == 1200


def test_timeout_applies_to_buffered_rows(db):
    stream = db.execute_sql_stream("SELECT id FROM t", timeout=0.2)
    next(stream)  # the first call reads a whole chunk ahead
    time.sleep(0.3)
    with pytest.raises(alopex.AlopexError) as error:
        next(stream)
    assert error.value.code == "stream_timeout"
    assert stream.status["terminal"] == "timed_out"
    assert stream.status["rows_delivered"] == 1

    immediate = db.execute_sql_stream("SELECT id FROM t", timeout=0.0)
    with pytest.raises(alopex.AlopexError) as error:
        next(immediate)
    assert error.value.code == "stream_timeout"


def test_stream_keeps_its_snapshot_while_a_writer_waits(db):
    stream = db.execute_sql_stream("SELECT id FROM t")
    first = [next(stream) for _ in range(10)]
    finished = threading.Event()

    def writer():
        db.execute_sql("INSERT INTO t VALUES (9001,0,1,true,'late',1.0)")
        db.execute_sql("DELETE FROM t WHERE id = 2900")
        finished.set()

    thread = threading.Thread(target=writer)
    thread.start()
    time.sleep(0.2)
    assert not finished.is_set()  # the open stream still holds its snapshot
    ids = [row["id"] for row in first + list(stream)]
    thread.join(10)
    assert finished.is_set()
    assert len(ids) == ROWS
    assert 9001 not in ids
    assert 2900 in ids


def test_transaction_stream_sees_pending_writes_and_blocks_commit(db):
    txn = db.begin(TxnMode.READ_WRITE)
    txn.execute_sql("INSERT INTO t VALUES (8000,0,1,true,'pending',1.0)")
    txn.execute_sql("DELETE FROM t WHERE id = 2995")
    with txn.execute_sql_stream("SELECT id FROM t WHERE id >= 2990") as stream:
        ids = [row["id"] for row in stream]
        assert stream.status["terminal"] == "exhausted"
        assert stream.status["transaction_effect"] == "committable"
    assert ids == [2990, 2991, 2992, 2993, 2994, 2996, 2997, 2998, 2999, 8000]
    txn.commit()
    assert db.execute_sql("SELECT id FROM t WHERE id = 8000") == [{"id": 8000}]

    txn = db.begin(TxnMode.READ_WRITE)
    stream = txn.execute_sql_stream("SELECT id FROM t")
    for _ in range(5):
        next(stream)
    with pytest.raises(alopex.AlopexError) as error:
        txn.commit()
    assert error.value.code == "stream_active"
    assert stream.status["transaction_effect"] == "active"
    stream.close()
    txn.rollback()


def test_read_only_transaction_stream(db):
    txn = db.begin(TxnMode.READ_ONLY)
    with txn.execute_sql_stream("SELECT id FROM t WHERE flag = false") as stream:
        assert sum(1 for _ in stream) == ROWS // 3
    txn.rollback()


def test_database_close_ends_a_stream_with_buffered_rows():
    database = alopex.Database.new()
    database.execute_sql("CREATE TABLE c (id INTEGER PRIMARY KEY)")
    for start in range(0, 1500, 100):
        database.execute_sql(
            "INSERT INTO c VALUES " + ",".join(f"({i})" for i in range(start, start + 100))
        )
    stream = database.execute_sql_stream("SELECT id FROM c")
    for _ in range(5):
        next(stream)
    database.close()
    with pytest.raises(alopex.AlopexError) as error:
        next(stream)
    assert error.value.code == "stream_closed"
    assert stream.status["terminal"] == "closed"
    assert stream.status["rows_delivered"] == 5
