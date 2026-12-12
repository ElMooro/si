"""justhodl-unemployment: the readings, the source picking, the states, the world table and the published build.

Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
map and also track unemployment by state and display it and all sort of unemployment data feom fred and european
database in my system and also hong kong, chile, peru, korea". The fixture is real public data (FRED, Eurostat, OECD,
ILO, Hong Kong C&SD, BCRP, the World Bank and IMF copies in the warehouse) as ops 7562 read it on 2026-12-12, cut down.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import ue_build as B  # noqa: E402
import ue_catalog as C  # noqa: E402
import lambda_function as E  # noqa: E402

NOW = datetime(2026, 12, 12, 16, 40, tzinfo=timezone.utc)


def load_src():
    fx = json.loads(gzip.decompress((HERE / "fixtures" / "sources_excerpt.json.gz").read_bytes()))
    for k in ("eurostat", "oecd"):
        fx[k] = {tuple(key.split("|")): v for key, v in fx[k].items()}
    fx.setdefault("missing", {})
    return fx


class Readings(unittest.TestCase):
    def test_year_ago_gap_month(self):
        pts = [["2025-%02d" % m, 4.0] for m in range(1, 10)] + [["2025-11", 4.2], ["2025-12", 4.2]] + \
              [["2026-%02d" % m, 4.3] for m in range(1, 11)]
        st = B.stats(pts)
        self.assertEqual(st["period"], "2026-10")
        self.assertAlmostEqual(st["chg_12m"], 0.2)            # against the average of Sep and Nov 2025
        self.assertIn("2025-10", st["yago_note"])
        self.assertIsNotNone(st["sahm_gap"])

    def test_sahm_gap(self):
        flat = [["%04d-%02d" % (2024 + i // 12, i % 12 + 1), 4.0] for i in range(24)]
        self.assertAlmostEqual(B.sahm_gap(flat), 0.0)
        rise = flat[:-3] + [[flat[-3][0], 4.6], [flat[-2][0], 4.6], [flat[-1][0], 4.6]]
        self.assertAlmostEqual(B.sahm_gap(rise), 0.6)
        self.assertEqual(B.trend_word(B.stats(rise)), "Rising fast")

    def test_quarter_and_year(self):
        q = B.stats([["2025-Q2", 5.0], ["2025-Q3", 5.2], ["2026-Q2", 5.5], ["2026-Q3", 5.6]])
        self.assertEqual((q["freq"], q["chg_12m"]), ("Q", 0.4))
        a = B.stats([["2024", 6.0], ["2025", 5.5]])
        self.assertEqual((a["freq"], a["chg_12m"]), ("A", -0.5))

    def test_pick_prefers_fresh(self):
        now_m = 2026 * 12 + 11
        stale_m = ("ilo_m", "ILO monthly", [["2018-03", 3.0]])
        year = ("wb", "World Bank", [["2024", 4.0], ["2025", 4.1]])
        p = B.pick_country("SGP", [stale_m, year], now_m)
        self.assertEqual(p["src"], "wb")
        self.assertFalse(p["stale"])
        fresh_m = ("oecd", "OECD", [["2026-10", 5.0]])
        self.assertEqual(B.pick_country("X", [year, fresh_m], now_m)["src"], "oecd")
        only_old = B.pick_country("TWN", [("ilo_m", "ILO", [["2021-04", 3.6]]), ("imf", "IMF", [["2019", 3.7]])], now_m)
        self.assertEqual(only_old["src"], "ilo_m")
        self.assertTrue(only_old["stale"])


class Build(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.src = load_src()
        cls.doc, cls.hist, cls.wh = E.build(cls.src, NOW, log=lambda *a: None, market={})

    def test_us_headline(self):
        h = self.doc["headline"]["us"]
        self.assertEqual(h["rate"]["period"], "2026-11")
        self.assertEqual(h["rate"]["value"], 4.0)
        self.assertIsNotNone(h["rate"]["chg_12m"])

    def test_states_have_year_change(self):
        st = self.doc["states"]
        self.assertGreaterEqual(len(st), 5)
        self.assertEqual(st[0]["st"], "SD")   # lowest rate first
        with_chg = [s for s in st if s["chg_12m"] is not None]
        self.assertGreaterEqual(len(with_chg), len(st) - 1)

    def test_world_order_and_names(self):
        w = self.doc["world"]
        self.assertEqual(w[0]["iso"], "USA")
        isos = [r["iso"] for r in w]
        aggs = [r for r in w if r["aggregate"]]
        self.assertTrue(all(isos.index(a["iso"]) < isos.index(r["iso"]) for a in aggs for r in w
                            if not r["aggregate"] and r["iso"] != "USA"))
        ranked = [r for r in w if r.get("rank")]
        self.assertEqual([r["value"] for r in ranked], sorted(r["value"] for r in ranked))
        self.assertTrue(all(r["name"] != r["iso"] for r in w), [r["iso"] for r in w if r["name"] == r["iso"]])
        by = {r["iso"]: r for r in w}
        self.assertEqual(by["CHN"]["name"], "China")
        self.assertEqual(by["TWN"]["src"], "imf")    # no fresh monthly in the cut, the yearly figure stands
        self.assertEqual(by["HKG"]["src"], "hk")
        self.assertEqual(by["PER"]["src"], "bcrp")

    def test_focus(self):
        f = {x["iso"]: x for x in self.doc["focus"]}
        self.assertEqual(list(f), C.FOCUS)
        self.assertTrue(f["HKG"]["measures"])
        self.assertTrue(f["PER"]["measures"])

    def test_history_shapes(self):
        self.assertIn("UNRATE", self.hist["us"])
        self.assertTrue(self.hist["recessions"])
        self.assertIn("CA", self.hist["states"])
        self.assertIn("USA", self.wh["countries"])
        json.dumps(self.doc)
        json.dumps(self.hist)
        json.dumps(self.wh)

    def test_kosovo_one_row(self):
        src = dict(self.src)
        src["ilo_q"] = dict(src["ilo_q"], KOS=[["2024-Q3", 11.0], ["2024-Q4", 10.9]])
        src["imf"] = dict(src["imf"], XKX=[["2022", 12.6], ["2023", 10.88]])
        world, _ = E.build_world(src, NOW)
        kos = [r for r in world if r["name"] == "Kosovo"]
        self.assertEqual(len(kos), 1)
        self.assertEqual(kos[0]["iso"], "XKX")

    def test_signals_need_prices(self):
        self.assertEqual(E.signal_calls(self.doc), [])


if __name__ == "__main__":
    unittest.main(verbosity=1)
