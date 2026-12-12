"""Check the V2 descriptor through actual SQL scan, postings, and DML."""
from alopex import Database

db = Database.open_in_memory()
db.execute_sql("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
db.prepare("INSERT INTO docs VALUES (?, ?)").execute_many(
    [[1, "new york station"], [2, "new station"]]
)

for indexed in (False, True):
    if indexed:
        db.execute_sql("CREATE INDEX ix ON docs(body) USING FTS WITH (config=graph)")
    for query, ids in [
        ("nyc <-> station", [1]),
        ("new <-> york <-> station", [1]),
        ("new <-> station", [2]),
        ("nyc <-> york", []),
    ]:
        rows = db.execute_sql(
            f"SELECT id,rank,headline FROM FTS_SEARCH('docs','body','{query}','graph') ORDER BY id"
        )
        assert [row["id"] for row in rows] == ids, (indexed, query, rows)
        if query == "nyc <-> station":
            assert rows == [{"id": 1, "rank": 1.0, "headline": "<b>new york</b> <b>station</b>"}]

    for expression in (
        "to_tsquery('graph','nyc <-> station')",
        'websearch_to_tsquery(\'graph\',\'"nyc station"\')',
        "plainto_tsquery('graph','nyc station')",
    ):
        rows = db.execute_sql(
            f"SELECT id FROM FTS_SEARCH('docs','body',{expression},'graph')"
        )
        assert rows == [{"id": 1}], (indexed, expression, rows)


def matched_ids():
    return db.execute_sql("SELECT id FROM FTS_SEARCH('docs','body','nyc','graph') ORDER BY id")

db.execute_sql("UPDATE docs SET body = 'old station' WHERE id = 1")
assert matched_ids() == []
db.execute_sql("UPDATE docs SET body = 'new york station' WHERE id = 2")
assert matched_ids() == [{"id": 2}]
db.execute_sql("DELETE FROM docs WHERE id = 2")
assert matched_ids() == []
db.execute_sql("INSERT INTO docs VALUES (3, 'new york station')")
db.execute_sql("DROP INDEX ix")
db.execute_sql("CREATE INDEX ix ON docs(body) USING FTS WITH (config=graph)")
assert matched_ids() == [{"id": 3}]

for sql, diagnostic in [
    ("SELECT to_tsvector('graph','new york')", "cannot represent"),
    ("SELECT id FROM FTS_SEARCH('docs','body','reject','graph')", "status 7): fixture rejected input"),
]:
    try:
        db.execute_sql(sql)
    except Exception as error:
        assert diagnostic in str(error), error
    else:
        raise AssertionError(f"expected error for {sql}")
