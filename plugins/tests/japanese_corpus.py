"""Japanese SQL acceptance corpus for the separately loaded Lindera/IPADIC plugin.

Expected text is hand-authored. Each query must return exactly the indicated
document and original-text highlights, both before and after index creation.
"""
import os
import unittest

from alopex import Database


# (description, query, matching document, expected headline, nonmatching document)
CASES = [
    ("compound constituent", "交通", "東京都の交通政策", "東京都の<b>交通</b>政策", "東京都の天気"),
    ("contiguous compound", "交通政策", "東京交通政策と京都", "東京<b>交通</b><b>政策</b>と京都",
     "交通の安全と経済政策"),
    ("adjacent multi-token operands", "東京都 <-> 交通政策", "東京都交通政策",
     "<b>東京</b><b>都</b><b>交通</b><b>政策</b>", "東京交通政策と京都"),
    ("surface prefix on inflection", "行っ:*", "昨日行った", "昨日<b>行っ</b>た", "昨日歩いた"),
    ("proper noun", "東京", "東京で会う", "<b>東京</b>で会う", "京都で会う"),
    ("unknown ASCII identifier", "qzxv", "型番QZXVです", "型番<b>QZXV</b>です", "型番QZXYです"),
    ("mixed scripts and digits", "42", "東京42号", "東京<b>42</b>号", "東京24号"),
    ("fullwidth Latin in compound", "AI技術", "ＡＩ技術の導入", "<b>ＡＩ</b><b>技術</b>の導入", "IT技術の導入"),
    ("fullwidth digits fold but retain source span", "42", "番号４２", "番号<b>４２</b>", "番号24"),
    ("halfwidth voiced kana fold but retain source span", "ガイド", "ｶﾞｲﾄﾞ", "<b>ｶﾞｲﾄﾞ</b>", "カイド"),
    ("particle retained", "を", "本を読む", "本<b>を</b>読む", "本がある"),
    ("punctuation and repeated lemmas", "走る", "昨日走った。今日も走る！",
     "昨日<b>走っ</b>た。今日も<b>走る</b>！", "昨日歩いた。今日も歩く！"),
    ("adjacent phrase", "昨日 <-> 走る", "昨日走った", "<b>昨日</b><b>走っ</b>た", "昨日公園で走った"),
    ("negation", "走る & !公園", "昨日走った", "昨日<b>走っ</b>た", "公園で走った"),
    ("disjunction left", "公園 | 歩く", "公園で休む", "<b>公園</b>で休む", "駅で休む"),
    ("disjunction right", "公園 | 歩く", "昨日歩いた", "昨日<b>歩い</b>た", "昨日走った"),
]


class JapaneseCorpus(unittest.TestCase):
    def test_real_compound_graph(self):
        db = Database.open_in_memory()
        db.execute_sql("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
        db.execute_sql("INSERT INTO docs VALUES (1, '志賀高原 駅')")
        for indexed in (False, True):
            if indexed:
                db.execute_sql("CREATE INDEX ix ON docs(body) USING FTS WITH (config=japanese)")
            for query, rank, headline in (
                ("志賀高原 <-> 駅", 1.0, "<b>志賀高原</b> <b>駅</b>"),
                ("志賀 <-> 高原 <-> 駅", 1.0, "<b>志賀</b><b>高原</b> <b>駅</b>"),
                ("志賀高原 | 志賀", 2 / 3, "<b>志賀高原</b> 駅"),
                ("志賀 <-> 駅", None, None),
            ):
                with self.subTest(indexed=indexed, query=query):
                    rows = db.execute_sql(
                        f"SELECT id, rank, headline FROM FTS_SEARCH('docs','body','{query}','japanese')"
                    )
                    expected = [] if rank is None else [{"id": 1, "rank": rank, "headline": headline}]
                    self.assertEqual(rows, expected)
        with self.assertRaisesRegex(Exception, "cannot represent tokens spanning multiple positions"):
            db.execute_sql("SELECT to_tsvector('japanese', '志賀高原 駅')")

    def test_raw_documents(self):
        self.assertTrue(os.environ.get("ALOPEX_FTS_PLUGIN_PATHS"), "Japanese plugin path required")
        for name, query, document, headline, negative in CASES:
            db = Database.open_in_memory()
            try:
                db.execute_sql("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT)")
                db.prepare("INSERT INTO docs VALUES (?, ?)").execute_many([[1, document], [2, negative]])
                for indexed in (False, True):
                    with self.subTest(case=name, indexed=indexed):
                        if indexed:
                            db.execute_sql("CREATE INDEX ix ON docs(body) USING FTS WITH (config=japanese)")
                        # FTS arguments in the corpus are trusted query literals.
                        rows = db.execute_sql(
                            f"SELECT id, headline FROM FTS_SEARCH('docs','body','{query}','japanese') ORDER BY id"
                        )
                        self.assertEqual(rows, [{"id": 1, "headline": headline}])
            finally:
                del db


if __name__ == "__main__":
    unittest.main()
