"""Verify the four purpose values across the C ABI using real SQL queries."""
import ctypes
import os

from alopex import Database


def main():
    plugin = ctypes.CDLL(os.environ["ALOPEX_FTS_PLUGIN_PATHS"])
    plugin.observed.restype = ctypes.c_uint
    db = Database.open_in_memory()
    db.execute_sql("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
    db.execute_sql("INSERT INTO docs VALUES (1, 'alpha')")
    db.execute_sql("CREATE INDEX ix ON docs(body) USING FTS WITH (config=probe)")
    assert plugin.observed() == 1 << 1
    for query in ("alpha", "al:*"):
        rows = db.execute_sql(
            f"SELECT headline FROM FTS_SEARCH('docs','body','{query}','probe')"
        )
        assert rows == [{"headline": "<b>alpha</b>"}], rows
    assert plugin.observed() == sum(1 << purpose for purpose in range(1, 5))


if __name__ == "__main__":
    main()
