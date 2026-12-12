"""Same-position alternatives through SQL, posting lists, and highlighting."""
from alopex import Database

db = Database.open_in_memory()
db.execute_sql("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
db.prepare("INSERT INTO docs VALUES (?, ?)").execute_many(
    [[1, "東京 駅"], [2, "とうきょう 駅"], [3, "東京 の 駅"]]
)
for indexed in (False, True):
    if indexed:
        db.execute_sql("CREATE INDEX ix ON docs(body) USING FTS WITH (config=positions)")
    for query in ("東京 <-> 駅", "とうきょう <-> 駅"):
        rows = db.execute_sql(
            f"SELECT id,headline FROM FTS_SEARCH('docs','body','{query}','positions') ORDER BY id"
        )
        assert rows == [
            {"id": 1, "headline": "<b>東京</b> <b>駅</b>"},
            {"id": 2, "headline": "<b>とうきょう</b> <b>駅</b>"},
        ], (indexed, query, rows)
