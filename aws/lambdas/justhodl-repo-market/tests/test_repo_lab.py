"""The picture part of repo.html (rl_core, rl_build, rl_run) on real figures since 2017: New York Fed, Office of Financial
Research, Federal Reserve, DTCC, Bank of Canada, Bank of England and Yahoo, as read on 2026-12-24. No network, no cloud."""
import gzip
import json
import os
import random
import sys
import unittest
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source")]
import rl_build as Q  # noqa: E402
import rl_core as C  # noqa: E402
import rl_run as R  # noqa: E402

with gzip.open(os.path.join(HERE, "real_since_2017.json.gz")) as fh:
    FX = json.load(fh)
NOW = datetime(2026, 12, 24, 21, 52, tzinfo=timezone.utc)


def days(n, start=date(2020, 1, 1)):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(1)
    return out


class Fake:
    """the bucket, in memory"""
    def __init__(self, files):
        self.files, self.put = files, {}

    def get_object(self, Bucket, Key):
        b = self.files[Key]
        return {"Body": type("B", (), {"read": lambda s: b})()}

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = (Body, kw)


class Lab(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc, cls.hist = Q.build(json.loads(json.dumps(FX["raw"])), FX["events"], "2026-12-24", "2026-12-24T21:52:00Z", {"v": 20.7, "word": "FIRM"})
        cls.ev = {e["name"]: e["id"] for e in FX["events"]}

    def test_known_days_come_out_as_the_publishers_have_them(self):
        t = {x["id"]: x for x in self.doc["table"]}
        self.assertEqual((t["gap"]["hi_day"], round(t["gap"]["hi"], 1)), ("2019-09-17", 312.5))      # SOFR 5.25% against 2.125%
        self.assertEqual((t["tail"]["hi_day"], t["tail"]["hi"]), ("2019-09-17", 375))
        self.assertEqual((t["rrp"]["hi_day"], round(t["rrp"]["hi"])), ("2022-12-30", 2554))
        self.assertEqual(t["fed"]["hi_day"], "2020-03-17")
        self.assertEqual(self.doc["table"][0]["id"], "SPX")
        s = {x["id"]: x for x in self.doc["ladder"]}["SOFR"]
        self.assertEqual((s["date"], s["rate"], s["p1"], s["p99"]), ("2026-12-22", 4.17, 4.12, 4.25))
        self.assertEqual((self.doc["corridor"]["floor"], self.doc["corridor"]["iorb"], self.doc["corridor"]["top"]), (4.0, 4.15, 4.25))

    def test_squeezes_stand_out_and_tops_do_not(self):
        m = self.doc["meter"]
        self.assertGreaterEqual(m[self.ev["Repo market seizes"]]["after"], 7)
        self.assertGreaterEqual(m[self.ev["Covid"]]["after"], 8)
        for name in ("Before the tariff shock", "Oct 2026 top", "Tariff shock"):
            self.assertEqual(m[self.ev[name]]["after"], 0, name)
        self.assertEqual(m["now"]["before"], 0)

    def test_an_alarm_knows_only_the_past(self):
        r = random.Random(3)
        rows = [[d, r.gauss(0, 1) + (4 if 900 < i < 920 else 0)] for i, d in enumerate(days(1200))]
        whole = dict(map(tuple, C.alarms(rows, "up")))
        for cut in (700, 905, 1100):
            part = C.alarms(rows[:cut], "up")
            self.assertEqual(part, [[d, whole[d]] for d, _ in part])
        self.assertTrue(whole[rows[910][0]])

    def test_a_month_is_placed_in_its_own_record(self):
        d = days(1500)
        rows = [[x, (i % 7) * 0.1 + (9.0 if 1300 <= i < 1310 else 0)] for i, x in enumerate(d)]
        q = C.Around(rows, "up").at(d[1300])
        self.assertGreater(q["after_rank"], 97)
        self.assertLess(q["before_rank"], 90)
        self.assertIn(q["after_day"], d[1300:1310])
        self.assertIsNone(C.Around(rows, "up").at(d[5]))

    def test_falls_and_what_came_next(self):
        f = {x["peak"]: x for x in self.doc["falls"]}
        self.assertEqual((f["2020-02-19"]["first"], f["2020-02-19"]["low"], round(f["2020-02-19"]["depth"])), ("2020-02-27", "2020-03-23", -34))
        self.assertTrue(f["2026-10-06"]["open"] and not f["2025-02-19"]["open"])

    def test_turns(self):
        t = {x[0]: x for x in self.doc["turns"]}
        self.assertEqual((t["2018-12-31"][1], t["2018-12-31"][2], t["2019-09-30"][1], t["2019-09-30"][2]), (57.0, 2, 45.2, 1))

    def test_the_older_fails_file_only_fills_the_years_before(self):
        raw = json.loads(json.dumps(FX["raw"]))
        first = raw["board"]["NYPD-PD_AFtD_T-A"][0]
        raw["fails_old"] = {"ft": [["1996-01-03", 41000], [first[0], 999999999]]}
        got = Q.measures(raw)["ft"]
        self.assertEqual(got[:2], [["1996-01-03", 41.0], [first[0], first[1] / 1e9]])

    def test_operations(self):
        op = lambda i, d, m, k, a, meth="Multiple Price": {"operationId": i, "operationDate": d, "maturityDate": m, "operationType": k, "operationMethod": meth, "totalAmtAccepted": a, "termCalenderDays": 1, "releaseTime": "08:00:00"}  # noqa: E731
        old = [op("a", "2026-01-05", "2026-01-06", "Repo", 5e9), op("b", "2026-01-05", "2026-01-06", "Reverse Repo", 7e9, "Fixed Rate")]
        new = [op("a", "2026-01-05", "2026-01-06", "Repo", 6e9), op("c", "2026-01-05", "2026-01-19", "Repo", 2e9)]
        ops = R.merge_ops(old, new)
        self.assertEqual(sorted((o["k"], o["amt"]) for o in ops), [("rep", 2.0), ("rep", 6.0), ("rev", 7.0)])
        open_, made, rrp = Q.ops_days(ops, ["2026-01-05", "2026-01-06", "2026-01-20"])
        self.assertEqual([v for _, v in open_], [8.0, 2.0, 0.0])
        self.assertEqual((rrp["2026-01-05"]["amt"], round(made["2026-01-05"]["am"] + made["2026-01-05"]["term"], 1)), (7.0, 8.0))

    def test_newest_rates_are_added_once(self):
        b = {"FNYR-SOFR-A": [["2026-12-21", 4.17]], "FNYR-SOFR_99Pctl-A": [["2026-12-21", 4.24]], "IORB": [["2026-12-10", 4.15]], "D_SOFR_TAIL": [["2026-12-21", 7.0]], "D_SOFR_ADMIN": [["2026-12-21", 2.0]]}
        sec = {"SOFR": [{"date": "2026-12-21", "rate": 9.9}, {"date": "2026-12-22", "rate": 4.17, "p1": 4.12, "p25": 4.15, "p75": 4.23, "p99": 4.25, "volume": 3255.0}]}
        self.assertEqual(R.fresh_rates(b, sec, {}), 1)
        self.assertEqual((b["FNYR-SOFR-A"], b["D_SOFR_TAIL"][-1], b["D_SOFR_ADMIN"][-1], b["FNYR-SOFR_UV-A"]), ([["2026-12-21", 4.17], ["2026-12-22", 4.17]], ["2026-12-22", 8.0], ["2026-12-22", 2.0], [["2026-12-22", 3255e9]]))

    def shared(self):
        back = {"top": "top_ample", "tight": "top_tight", "dry": "shock_tight", "shock": "shock_easy", "known": "known"}
        more = [{"d": "20%02d-01-05" % y, "group": g, "name": "x", "kind": "x"} for y, g in ((1, "top_ample"), (2, "shock_tight"), (3, "shock_tight"), (4, "top_ample"))]
        return {"rules": {"top": "r"}, "events": more + [{"d": "1987-10-16", "group": "shock_tight", "name": "Black Monday"}] + [{"d": e["date"], "group": back[e["kind"]], "name": e["name"], "fall": e["fall"], "money": e["money"]} for e in FX["events"]]}

    def test_the_run_uses_the_shared_dates_and_writes_two_files(self):
        s3, keep = Fake({R.EVENTS: json.dumps(self.shared()).encode()}), R.gather
        raw = json.loads(json.dumps(FX["raw"]))
        raw["spx"] = [[d, 100.0] for d in days(5000 - len(raw["spx"]) + 9, date(1996, 1, 1)) if d < "2017"] + raw["spx"]

        def gather(st, *a):
            st.fresh = 0
            return raw
        R.gather = gather
        try:
            out = R.run(s3, "b", "k", NOW, {}, {}, {"v": 1, "word": "CALM"})
        finally:
            R.gather = keep
        self.assertTrue(out["ok"])
        self.assertEqual(set(s3.put), {R.DOC, R.HIST})
        doc = json.loads(gzip.decompress(s3.put[R.DOC][0]))
        self.assertEqual({e["date"] for e in doc["events"] if e["kind"] == "known"}, {"2007-08-09", "2008-03-14", "2019-09-17", "2023-03-10"})
        self.assertFalse(any(e["date"] < "1996" for e in doc["events"]))
        self.assertLess(len(s3.put[R.DOC][0]), 120000)

    def test_without_the_shared_dates_yesterday_stays(self):
        with self.assertRaises(RuntimeError):
            R.events_list(R.Store(Fake({}), "b", NOW))

    def test_plain_json_and_plain_words(self):
        text = json.dumps(self.doc, allow_nan=False)
        json.dumps(self.hist, allow_nan=False)
        self.assertEqual(len(self.doc["say"]), 4)
        self.assertTrue(self.doc["say"][0].startswith("Overnight cash is calm"))
        for word in ("—", "NaN", "api_key"):
            self.assertNotIn(word, text)


if __name__ == "__main__":
    unittest.main()
