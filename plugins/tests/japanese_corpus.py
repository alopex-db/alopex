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
    ("proper noun", "東京", "東京で会う", "<b>東京</b>で会う", "京都で会う"),
    ("unknown ASCII identifier", "qzxv", "型番QZXVです", "型番<b>QZXV</b>です", "型番QZXYです"),
    ("mixed scripts and digits", "42", "東京42号", "東京<b>42</b>号", "東京24号"),
    ("width is significant", "42", "番号42", "番号<b>42</b>", "番号４２"),
    ("particle retained", "を", "本を読む", "本<b>を</b>読む", "本がある"),
    ("punctuation and repeated lemmas", "走る", "昨日走った。今日も走る！",
     "昨日<b>走っ</b>た。今日も<b>走る</b>！", "昨日歩いた。今日も歩く！"),
    ("adjacent phrase", "昨日 <-> 走る", "昨日走った", "<b>昨日</b><b>走っ</b>た", "昨日公園で走った"),
    ("negation", "走る & !公園", "昨日走った", "昨日<b>走っ</b>た", "公園で走った"),
    ("disjunction left", "公園 | 歩く", "公園で休む", "<b>公園</b>で休む", "駅で休む"),
    ("disjunction right", "公園 | 歩く", "昨日歩いた", "昨日<b>歩い</b>た", "昨日走った"),
]


class JapaneseCorpus(unittest.TestCase):
    def test_raw_documents(self):
        for setting in ("ALOPEX_FTS_PLUGIN_PATHS", "ALOPEX_FTS_IPADIC_DIR"):
            self.assertTrue(os.environ.get(setting), f"required setting: {setting}")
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
