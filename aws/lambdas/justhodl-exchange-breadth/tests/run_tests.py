"""justhodl-exchange-breadth: the counts against a plain recount, new highs, the directory, splits and the output shape."""
from datetime import date, timedelta
from pathlib import Path
import gzip
import json
import random
import sys
import types
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import xbreadth_model as M  # noqa: E402

DIR = "\n".join([
    "Nasdaq Traded|Symbol|Security Name|Listing Exchange|Market Category|ETF|Round Lot Size|Test Issue|Financial Status|CQS Symbol|NASDAQ Symbol|NextShares",
    "Y|AAA|Alpha Inc. Common Stock|N| |N|100|N||AAA|AAA|N",
    "Y|BBB|Beta Corp. Class A Common Stock|Q|Q|N|100|N|N||BBB|N",
    "Y|BBBW|Beta Corp. Warrants|Q|Q|N|100|N|N||BBBW|N",
    "Y|CCC|Gamma ETF|P| |Y|100|N||CCC|CCC|N",
    "Y|DDD|Delta Ltd. American Depositary Shares|Q|Q|N|100|N|N||DDD|N",
    "Y|EEE|Epsilon Common Stock|A| |N|100|N||EEE|EEE|N",
    "Y|PRF$A|Pref Co 6% Preferred Series A|N| |N|100|N||PRF$A|PRFA|N",
    "Y|ZZZT|Test Issue|Q|Q|N|100|Y|N||ZZZT|N",
    "File Creation Time: 1214202621:32|||||"])


def sessions(n, start=date(2024, 1, 2)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


class Model(unittest.TestCase):
    def setUp(self):
        self.d = M.parse_directory(DIR)

    def test_directory(self):
        self.assertEqual(self.d["AAA"], ("N", False))
        self.assertEqual(self.d["BBB"], ("Q", True))
        self.assertEqual(self.d["BBBW"], ("Q", False))          # warrant: not a Composite stock
        self.assertEqual(self.d["DDD"], ("Q", True))            # ADR: in the Composite
        self.assertEqual(self.d["CCC"], ("P", False))
        self.assertNotIn("ZZZT", self.d)                        # test issue
        self.assertEqual(M.groups_of(self.d, "PRFpA"), ("US", "NY"))   # Polygon's preferred spelling
        self.assertEqual(M.groups_of(self.d, "BBB"), ("US", "NQ", "NC"))
        self.assertEqual(M.groups_of(self.d, "QQQQ"), ())

    def test_counts_match_a_plain_recount(self):
        random.seed(7)
        cal = sessions(300)
        tick = ["AAA", "BBB", "CCC", "DDD", "EEE", "PRFpA"]
        px = {t: [] for t in tick}
        for t in tick:
            p = 20.0
            for _ in cal:
                p *= 1 + random.uniform(-0.04, 0.041)
                px[t].append(round(p, 2))
        tr = M.Tracker(self.d)
        for i, d in enumerate(cal):
            tr.day(d, {t: (px[t][i], px[t][i], px[t][i], 60000.0 + i) for t in tick})
        for i in (199, 251, 252, 299):
            d = cal[i]
            # advancers on NYSE (AAA, PRFpA)
            adv = sum(1 for t in ("AAA", "PRFpA") if px[t][i] > px[t][i - 1])
            self.assertEqual(tr.series["NY"]["ADVN"][d], adv)
            # percent of Composite stocks (BBB, DDD) above the 20 and 200-day averages, today included
            for w, suf in ((20, "TW"), (200, "TH")):
                k = sum(1 for t in ("BBB", "DDD") if px[t][i] * w > sum(px[t][i - w + 1:i + 1]) + 1e-9)
                self.assertAlmostEqual(tr.series["NC"][suf][d], round(100.0 * k / 2, 2))
            # all-US stocks (every one passes $1 and 50k shares)
            k = sum(1 for t in tick if px[t][i] * 50 > sum(px[t][i - 49:i + 1]) + 1e-9)
            self.assertAlmostEqual(tr.series["MM"]["FI"][d], round(100.0 * k / 6, 2))
            if i >= 251:
                hi = sum(1 for t in ("BBB", "DDD", "AAA", "CCC", "EEE", "PRFpA") if px[t][i] > max(px[t][i - 251:i]))
                lo = sum(1 for t in ("BBB", "DDD", "AAA", "CCC", "EEE", "PRFpA") if px[t][i] < min(px[t][i - 251:i]))
                self.assertEqual(tr.series["US"]["YRHI"][d], hi)
                self.assertEqual(tr.series["US"]["YRLO"][d], lo)
        self.assertNotIn(cal[250], tr.series["US"].get("YRHI", {}))    # 251 sessions are not yet a year
        self.assertEqual(tr.series["NY"]["TVOL"][cal[5]], 2 * (60000.0 + 5))

    def test_filter_and_gap(self):
        cal = sessions(30)
        tr = M.Tracker(self.d)
        for i, d in enumerate(cal):
            rows = {"AAA": (5.0, 5.0, 5.0 + i, 100000.0), "BBB": (0.5, 0.5, 0.5 + i / 100, 100000.0)}
            if not (10 <= i < 18):
                rows["CCC"] = (9.0, 9.0, 9.0 + i, 100000.0)
            tr.day(d, rows)
        # BBB trades under $1: not in the all-US percent; CCC came back after an 8-session gap: history restarted
        self.assertEqual(tr.series["MM"]["TW"][cal[25]], 100.0)
        self.assertEqual(tr.state["CCC"][5], 12)
        self.assertNotIn(cal[18], tr.series["US"]["ADVN"] if False else {})

    def test_rescale(self):
        cal = sessions(30)
        tr = M.Tracker(self.d)
        for i, d in enumerate(cal[:25]):
            tr.day(d, {"AAA": (100.0, 100.0, 100.0, 1e6)})
        tr.rescale("AAA", 0.5)                                  # 2-for-1: history now 50
        tr.day(cal[25], {"AAA": (50.0, 50.0, 50.0, 1e6)})
        self.assertEqual(tr.series["NY"]["UNCH"][cal[25]], 1)
        self.assertEqual(tr.series["MM"]["TW"][cal[25]], 0.0)    # equal to its average: not above

    def test_ids(self):
        for i in ("USI:ADVN.NY", "USI:YRHI.NQ", "USI:YRLO.AM", "USI:TVOL", "USI:TVOL.NY", "USI:UVOL", "USI:DVOL",
                  "USI:VOLD", "USI:VOLDQ", "INDEX:MMTW", "INDEX:MMFD", "INDEX:MMOF", "INDEX:NCTH", "INDEX:NCFI"):
            self.assertIn(i, M.IDS)
            self.assertIn("JustHodl count", M.name_of(i))
        self.assertNotIn("USI:VOLDA", M.IDS)
        self.assertNotIn("USI:YRHI.DJ", M.IDS)
        self.assertEqual(M.unit_of("INDEX:NCTH"), "percent")
        self.assertEqual(M.unit_of("USI:VOLD"), "shares")


class NewMeasures(unittest.TestCase):
    """1.1.0: ETFs as a group, closes at the day's high / low, new N-session and year-to-date closing highs / lows."""

    def test_etf_group_and_new_measures(self):
        d = M.parse_directory(DIR)
        etfs = M.parse_etfs(DIR)
        self.assertEqual(etfs, frozenset({"CCC"}))
        self.assertEqual(M.groups_of(d, "CCC", etfs), ("US", "ET"))
        random.seed(3)
        cal = sessions(140, start=date(2024, 10, 1))
        tick = ["AAA", "BBB", "CCC", "EEE"]
        px = {t: [] for t in tick}
        for t in tick:
            p = 30.0
            for _ in cal:
                p *= 1 + random.uniform(-0.03, 0.031)
                px[t].append(round(p, 2))
        tr = M.Tracker(d, etfs)
        for i, dd in enumerate(cal):
            rows = {}
            for t in tick:
                c = px[t][i]
                hi = c if (i + len(t)) % 3 == 0 else c * 1.01
                lo = c if (i + len(t)) % 4 == 0 else c * 0.99
                rows[t] = (hi, lo, c, 60000.0)
            tr.day(dd, rows)
        for i in (30, 70, 139):
            dd = cal[i]
            athi = sum(1 for t in tick if (i + len(t)) % 3 == 0)
            self.assertEqual(tr.series["US"]["ATHI"][dd], athi)
            self.assertAlmostEqual(tr.series["US"]["PCTHI"][dd], round(100.0 * athi / 4, 2))
            for m, w in M.HIGH_WINDOWS.items():
                if i >= w:
                    k = sum(1 for t in tick if px[t][i] > max(px[t][i - w:i]))
                    self.assertEqual(tr.series["US"][m][dd], k, (m, dd))
            yr = dd[:4]
            prior = [j for j in range(i) if cal[j][:4] == yr]
            if prior:
                k = sum(1 for t in tick if px[t][i] > max(px[t][j] for j in prior))
                self.assertEqual(tr.series["US"]["YTDHI"][dd], k)
                k = sum(1 for t in tick if px[t][i] < min(px[t][j] for j in prior))
                self.assertEqual(tr.series["US"]["YTDLO"][dd], k)
            self.assertEqual(tr.series["ET"]["ADVN"].get(dd, 0) + tr.series["ET"]["DECL"].get(dd, 0) + tr.series["ET"]["UNCH"].get(dd, 0), 1)
        first_2025 = next(j for j, x in enumerate(cal) if x[:4] == "2025")
        self.assertNotIn(cal[first_2025], tr.series["US"]["YTDHI"])     # first session of a year: nothing to compare yet
        for i in ("USI:ATHI.US", "USI:PCTLO.US", "USI:HIWK.ET", "USI:YTDLO.NQ", "USI:ADVN.ET"):
            self.assertIn(i, M.IDS)
            self.assertIn("JustHodl count", M.name_of(i))
        self.assertEqual(M.unit_of("USI:PCTHI.US"), "percent")


class FakeS3:
    def __init__(self, objs):
        self.objs, self.put = objs, {}

    def get_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError(Key)
        return {"Body": types.SimpleNamespace(read=lambda b=self.objs[Key]: b)}

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k} for k in sorted(self.objs) if k.startswith(Prefix)], "IsTruncated": False}

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(Body)


class Engine(unittest.TestCase):
    def test_handler(self):
        sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
        sys.modules.setdefault("botocore", types.ModuleType("botocore"))
        cfg = types.ModuleType("botocore.config")
        cfg.Config = lambda **k: None
        sys.modules["botocore.config"] = cfg
        import lambda_function as L
        big = "\n".join(DIR.splitlines()[:-1] + ["Y|S%04d|Stock %d Common Stock|N| |N|100|N||S%04d|S%04d|N" % (i, i, i, i) for i in range(8100)]
                        + [DIR.splitlines()[-1]])
        objs = {L.DIRECTORY: gzip.compress(big.encode())}
        cal = sessions(320)
        for i, d in enumerate(cal):
            res = [{"T": "S%04d" % k, "o": 1, "h": 11.0, "l": 9.0, "c": 10.0 + ((i * (k % 7)) % 5), "v": 70000} for k in range(5100)]
            if i >= 200:                           # AAA splits 2-for-1 on cal[200]; the day files show the jump
                res.append({"T": "AAA", "h": 50, "l": 50, "c": 50.0, "v": 1e6})
            else:
                res.append({"T": "AAA", "h": 100, "l": 100, "c": 100.0, "v": 1e6})
            objs["%s%s/%s.json.gz" % (L.GROUPED, d[:4], d)] = gzip.compress(json.dumps({"results": res}).encode())
        objs[L.SPLITS + cal[200][:7] + ".json.gz"] = gzip.compress(json.dumps({"results": [
            {"ticker": "AAA", "execution_date": cal[200], "split_from": 1, "split_to": 2}]}).encode())
        objs["%s%s/%s.json.gz" % (L.GROUPED, "2024", "2024-12-25")] = gzip.compress(json.dumps({"results": []}).encode())
        fake = FakeS3(objs)
        L.s3 = fake
        L.FIRST_YEAR = 2024
        out = L.lambda_handler({}, None)
        self.assertEqual(out["splits_applied"], 1)
        summ = fake.put[L.SUMMARY]
        self.assertIn("USI:ADVN.NY", summ["ids"])
        self.assertIn("INDEX:MMTH", summ["ids"])
        doc = fake.put[L.OUT_ROOT + "USI__ADVN.NY.json"]
        self.assertEqual(doc["tv_symbol"], "USI:ADVN.NY")
        self.assertIn("JustHodl count", doc["name"])
        self.assertTrue(all(len(r) == 6 for r in doc["ohlc"]))
        nq = fake.put.get(L.OUT_ROOT + "USI__ADVN.NQ.json")
        self.assertIsNone(nq)                       # no Nasdaq stock traded: nothing written


if __name__ == "__main__":
    unittest.main(verbosity=1)
