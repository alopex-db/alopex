"""Candidate-level Python API parity for Japanese FTS.

These checks exercise the public ``Database.execute_sql`` surface against an
explicitly configured plugin with either an override dictionary or the bundled
adjacent IPADIC directory. Rust SQL coverage pins the same corpus.
"""

import os
from pathlib import Path

import pytest
from alopex import Database


_IPADIC_FILES = (
    "char_def.bin",
    "dict.da",
    "dict.vals",
    "dict.words",
    "dict.wordsidx",
    "matrix.mtx",
    "unk.bin",
)


def _has_japanese_runtime():
    plugin_paths = os.environ.get("ALOPEX_FTS_PLUGIN_PATHS", "")
    if not plugin_paths:
        return False
    explicit_dictionary = os.environ.get("ALOPEX_FTS_IPADIC_DIR")
    if explicit_dictionary:
        return all((Path(explicit_dictionary) / name).is_file() for name in _IPADIC_FILES)
    return any(
        all((Path(plugin).parent / "ipadic" / name).is_file() for name in _IPADIC_FILES)
        for plugin in plugin_paths.split(os.pathsep)
        if plugin
    )


_HAS_JAPANESE_RUNTIME = _has_japanese_runtime()


def _ids(db, table, query):
    rows = db.execute_sql(
        f"SELECT id FROM FTS_SEARCH('{table}','body','{query}','japanese') ORDER BY id"
    )
    return [row["id"] for row in rows]


@pytest.mark.skipif(
    not _HAS_JAPANESE_RUNTIME,
    reason="requires a Japanese plugin with an adjacent or explicitly configured IPADIC dictionary",
)
def test_japanese_contrasts_ranking_and_index_dml_through_public_python_api():
    for indexed in (False, True):
        db = Database.open_in_memory()
        db.execute_sql(
            "CREATE TABLE traffic(id INTEGER PRIMARY KEY, body TEXT);"
            "INSERT INTO traffic VALUES (1,'東京都の交通政策'),(2,'東京都の天気');"
            "CREATE TABLE compound(id INTEGER PRIMARY KEY, body TEXT);"
            "INSERT INTO compound VALUES (1,'新しい交通政策'),(2,'交通の安全と経済政策');"
            "CREATE TABLE phrase(id INTEGER PRIMARY KEY, body TEXT);"
            "INSERT INTO phrase VALUES (1,'東京都交通政策'),(2,'東京交通政策と京都');"
            "CREATE TABLE inflection(id INTEGER PRIMARY KEY, body TEXT);"
            "INSERT INTO inflection VALUES (1,'昨日走った'),(2,'昨日歩いた');"
            "CREATE TABLE width(id INTEGER PRIMARY KEY, body TEXT);"
            "INSERT INTO width VALUES "
            "(1,'ＡＩ技術の導入'),(2,'IT技術の導入'),"
            "(3,'番号４２'),(4,'ｶﾞｲﾄﾞ'),(5,'番号24'),(6,'カイド')"
        )
        if indexed:
            for table in ("traffic", "compound", "phrase", "inflection", "width"):
                db.execute_sql(
                    f"CREATE INDEX {table}_japanese_fts ON {table}(body) "
                    "USING FTS WITH (config = japanese)"
                )

        # Literal IDs mirror the independent review corpus in the Rust test.
        for table, query, expected in (
            ("traffic", "交通", [1]),
            ("compound", "交通政策", [1]),
            ("phrase", "東京都 <-> 交通政策", [1]),
            ("inflection", "走る", [1]),
            ("width", "AI技術", [1]),
            ("width", "42", [3]),
            ("width", "ガイド", [4]),
            ("traffic", "交通 & !政策", []),
        ):
            assert _ids(db, table, query) == expected, (
                f"indexed={indexed}, table={table}, query={query!r}"
            )

        db.execute_sql(
            "CREATE TABLE ranked(id INTEGER PRIMARY KEY, body TEXT);"
            "INSERT INTO ranked SELECT n, '東京都の交通政策' "
            "FROM GENERATE_SERIES(1,100000) AS g(n);"
            "INSERT INTO ranked VALUES (100001,'交通')"
        )
        if indexed:
            db.execute_sql(
                "CREATE INDEX ranked_japanese_fts ON ranked(body) "
                "USING FTS WITH (config = japanese)"
            )
        ranked = db.execute_sql(
            "SELECT id, rank FROM FTS_SEARCH('ranked','body','交通','japanese') "
            "ORDER BY rank DESC LIMIT 10"
        )
        assert len(ranked) == 10
        assert ranked[0]["id"] == 100001
        assert ranked[0]["rank"] == 1.0

        db.execute_sql(
            "CREATE TABLE mutable(id INTEGER PRIMARY KEY, body TEXT);"
            "INSERT INTO mutable VALUES (1,'旧語を含む交通'),(2,'東京都の天気')"
        )
        if indexed:
            db.execute_sql(
                "CREATE INDEX mutable_japanese_fts ON mutable(body) "
                "USING FTS WITH (config = japanese)"
            )
        assert _ids(db, "mutable", "旧語") == [1]
        db.execute_sql("UPDATE mutable SET body='新語を含む交通' WHERE id=1")
        assert _ids(db, "mutable", "旧語") == []
        assert _ids(db, "mutable", "新語") == [1]
        db.execute_sql("DELETE FROM mutable WHERE id=1")
        assert _ids(db, "mutable", "新語") == []
        db.close()
