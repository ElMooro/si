"""justhodl-index-breadth: the percent-above count, split handling, the id map and the engine's output shape."""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import sys
import types
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import breadth_model as M  # noqa: E402


def sessions(n, start=date(2025, 1, 2)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


class Model(unittest.TestCase):
    def test_percent_above(self):
        cal = sessions(10)
        up = [(d, 10.0 + i) for i, d in enumerate(cal)]          # rising: above its 5-day average
        down = [(d, 30.0 - i) for i, d in enumerate(cal)]        # falling: below
        late = [(d, 5.0 + i) for i, d in enumerate(cal[5:])]      # listed late: counts from its 5th close only
        pts = dict(M.percent_above(cal, {"A": up, "B": down, "C": late}, ["A", "B", "C"], 5, min_share=0.6))
        self.assertNotIn(cal[3], pts)                             # only 2 of 3 lack 5 closes -> 0 eligible
        self.assertEqual(pts[cal[4]], 50.0)                       # A above, B below; C not yet
        self.assertEqual(pts[cal[9]], round(200 / 3, 2))          # C now counts (rising)

    def test_equal_to_average_is_not_above(self):
        cal = sessions(6)
        flat = [(d, 7.0) for d in cal]
        self.assertEqual(M.percent_above(cal, {"F": flat}, ["F"], 5)[-1][1], 0.0)

    def test_min_share_drops_thin_dates(self):
        cal = sessions(6)
        a = [(d, 1.0 + i) for i, d in enumerate(cal)]
        self.assertEqual(M.percent_above(cal, {"A": a}, ["A", "B", "C"], 5), [])

    def test_splits_confirmed_only_when_bank_unadjusted(self):
        cal = sessions(6)
        raw = [(cal[0], 100.0), (cal[1], 101.0), (cal[2], 50.5), (cal[3], 51.0), (cal[4], 51.5), (cal[5], 52.0)]
        ev = [{"date": cal[2], "split_from": 1, "split_to": 2}]
        conf = M.confirm_splits(raw, ev)
        self.assertEqual(conf, [(cal[2], 0.5)])
        adj = M.apply_splits(raw, conf)
        self.assertAlmostEqual(adj[1][1], 50.5)
        self.assertEqual(adj[2][1], 50.5)
        smooth = [(d, 50.0 + i) for i, d in enumerate(cal)]       # already adjusted: no jump, nothing applied
        self.assertEqual(M.confirm_splits(smooth, ev), [])
        small = [{"date": cal[2], "split_from": 10, "split_to": 11}]
        self.assertEqual(M.confirm_splits(raw, small), [])        # under 1.25x ignored

    def test_ids(self):
        self.assertEqual(M.IDS["INDEX:S5TH"], ("sp500", "TH"))
        self.assertEqual(M.IDS["INDEX:SKFI"], ("infotech", "FI"))
        self.assertEqual(M.IDS["INDEX:R2FD"], ("r2000", "FD"))
        self.assertEqual(M.IDS["INDEX:ESTH"], ("sp500esg", "TH"))
        self.assertEqual(len(M.IDS), 23 * 6)
        for lst, _ in M.IDS.values():
            self.assertTrue(lst in M.LISTS or lst in M.SECTORS)
        self.assertEqual(M.canon("BRK-B"), "BRK.B")
        self.assertEqual(M.canon("bf/b"), "BF.B")
        self.assertFalse(M.is_ticker("CASH_USD"))
        self.assertFalse(M.is_ticker("123"))
        self.assertTrue(M.is_ticker("BRK.B"))


class HighsLows(unittest.TestCase):
    """1.1.0: year-to-date and 52-week closing highs / lows, closes at the day's high / low."""

    def test_ytd_and_52w_against_a_plain_recount(self):
        import random
        random.seed(5)
        cal = sessions(300, start=date(2024, 6, 3))
        px = {}
        for t in ("A", "B", "C"):
            p, s = 50.0, []
            for d in cal:
                p *= 1 + random.uniform(-0.03, 0.031)
                s.append((d, round(p, 2)))
            px[t] = s
        ytd = M.highs_lows(cal, px, ["A", "B", "C"], "ytd")
        w52 = M.highs_lows(cal, px, ["A", "B", "C"], "52w")
        for i in (40, 150, 260, 299):
            d = cal[i]
            prior = [j for j in range(i) if cal[j][:4] == d[:4]]
            if prior:
                hi = sum(1 for t in px if px[t][i][1] > max(px[t][j][1] for j in prior))
                lo = sum(1 for t in px if px[t][i][1] < min(px[t][j][1] for j in prior))
                self.assertEqual(ytd[d][:2], (hi, lo))
            if i >= 251:
                hi = sum(1 for t in px if px[t][i][1] > max(x for _, x in px[t][i - 251:i]))
                lo = sum(1 for t in px if px[t][i][1] < min(x for _, x in px[t][i - 251:i]))
                self.assertEqual(w52[d][:2], (hi, lo))
            else:
                self.assertNotIn(d, w52)
        self.assertEqual(M.hl_value("YTDHL", (5, 2, 9), None), 3)

    def test_at_extremes(self):
        cal = sessions(3)
        hlc = {"A": {cal[0]: (10.0, 9.0, 10.0)}, "B": {cal[0]: (10.0, 9.0, 9.0)}, "C": {cal[0]: (10.0, 9.0, 9.5)}}
        ext = M.at_extremes(cal, hlc, ["A", "B", "C"])
        self.assertEqual(ext[cal[0]], (1, 1, 3))
        self.assertNotIn(cal[1], ext)
        self.assertEqual(M.hl_value("PCTHI", None, ext[cal[0]]), 33.33)
        self.assertEqual(M.HL_IDS["INDEX:MYHK"], ("infotech", "YTDHI"))
        self.assertEqual(M.HL_IDS["INDEX:NYDZ"], ("sp500growth", "YTDHL"))
        self.assertEqual(M.HL_IDS["USI:ATHI.DJ"], ("dow", "ATHI"))


class Body:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class FakeS3:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": Body(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


class Engine(unittest.TestCase):
    def test_handler_writes_labelled_ids(self):
        fake = FakeS3()
        boto3 = types.ModuleType("boto3")
        boto3.client = lambda *a, **k: fake
        cfg = types.ModuleType("botocore.config")
        cfg.Config = lambda **k: k
        sys.modules.update({"boto3": boto3, "botocore": types.ModuleType("botocore"), "botocore.config": cfg})
        import importlib
        E = importlib.import_module("lambda_function")
        E.s3 = fake
        cal = sessions(260)
        ms = lambda d: int(datetime.fromisoformat(d + "T20:00:00+00:00").timestamp() * 1000)   # 16:00 New York
        def bank(t, f):
            rows = [[ms(d), 0, 0, 0, f(i), 1, 0, 1] for i, d in enumerate(cal)]
            fake.o[E.bank_key(t)] = gzip.compress(json.dumps({"rows": rows}).encode())
        bank("SPY", lambda i: 400.0 + i)
        bank("AAA", lambda i: 10.0 + i)
        bank("BBB", lambda i: 300.0 - i)
        def fmp(path, **p):
            if path == "sp500-constituent":
                return [{"symbol": "AAA", "sector": "Technology"}, {"symbol": "BBB", "sector": "Energy"}]
            if path == "etf/holdings":
                return []
            return []
        E.fmp = fmp
        out = E.lambda_handler({}, None)
        self.assertEqual(out["calendar_last"], cal[-1])
        doc = json.loads(fake.o["data/warm/free-lanes/index-breadth/INDEX__S5TH.json"])
        self.assertEqual(doc["ohlc"][-1][4], 50.0)
        self.assertEqual(doc["members"], 2)
        self.assertIn("today's members", doc["reason"])
        sk = json.loads(fake.o["data/warm/free-lanes/index-breadth/INDEX__SKTH.json"])
        self.assertEqual(sk["ohlc"][-1][4], 100.0)
        summ = json.loads(fake.o["data/warm/free-lanes/index-breadth.json"])
        self.assertIn("INDEX:SETH", summ["ids"])
        self.assertNotIn("INDEX:NDTH", summ["ids"])                # empty list -> not written
        my = json.loads(fake.o["data/warm/free-lanes/index-breadth/INDEX__MYHP.json"])      # AAA rises every day
        self.assertEqual(my["ohlc"][-1][4], 1)
        self.assertIn("year-to-date", my["name"])
        self.assertIn("INDEX:MYLP", summ["ids"])


if __name__ == "__main__":
    unittest.main(verbosity=1)
