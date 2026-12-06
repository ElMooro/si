"""Tests for the Treasury and primary-dealer layer of justhodl-fails-to-deliver (dealer_fails.py and its place in the
handler). The real history is the New York Fed's own, July 1990 to 2026-11-25, as ops 7241 joined it
(fixtures/dealer-cols.json.gz). Run through run_tests.py."""
from datetime import date, timedelta
import gzip
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import dealer_fails as D  # noqa: E402

FIRST = date(1990, 7, 4)
SERIAL0 = (FIRST - date(1899, 12, 30)).days


def wk(start, n):
    return [(date.fromisoformat(start) + timedelta(days=7 * i)).isoformat() for i in range(n)]


def sheet(until="2012-10-10", change=None):
    """The fails file as its sheet has it: a heading row, then a row a week, corporate blank before July 2001."""
    rows = [list(D.SHEET)]
    n = (date.fromisoformat(until) - FIRST).days // 7 + 1
    for i in range(n):
        d = FIRST + timedelta(days=7 * i)
        corp = [10.0 + i, 20.0 + i] if d >= date(2001, 7, 4) else ["", ""]
        rows.append([float(SERIAL0 + 7 * i), 100.0 + i, 200.0 + i, 3.0 + i, 4.0 + i, 50.0 + i, 60.0 + i] + corp)
    for (i, col, value) in change or []:
        rows[i][col] = value
    return rows


def service(change=None):
    """The service's rows of the older series, the same figures as sheet() where both speak."""
    out = []
    for d in wk(D.SERVICE_FROM, (date(2013, 3, 27) - date.fromisoformat(D.SERVICE_FROM)).days // 7 + 1):
        j = (date.fromisoformat(d) - FIRST).days // 7
        v = {"treasury.receive": 100 + j, "treasury.deliver": 200 + j, "agency.receive": 3 + j, "agency.deliver": 4 + j, "mbs.receive": 50 + j, "mbs.deliver": 60 + j}
        if d >= D.CORPORATE_FROM:
            v.update({"corporate.receive": 10 + j, "corporate.deliver": 20 + j})
        for key, field in D.OLDER.items():
            if field in v:
                out.append({"asofdate": d, "keyid": key, "value": str((change or {}).get((d, field), v[field]))})
    return out


def present(weeks=30, hole=None):
    """The research engine's classes: each of the six with a row a week."""
    out = []
    for n, key in enumerate(D.PRESENT):
        out.append({"key": key, "history": [{"date": d, "ftd_usd_mn": None if hole == (key, i) else 1000 * (n + 1) + i, "ftr_usd_mn": 2000 * (n + 1) + i}
                                            for i, d in enumerate(wk(D.PRESENT_FROM, weeks))]})
    return out


def real():
    with gzip.open(os.path.join(HERE, "fixtures", "dealer-cols.json.gz")) as f:
        return json.load(f)


def bank_and_kept(fx):
    """The two documents the engine reads, made from the real history: the banked frozen stretch and the research
    engine's document for the present report."""
    weeks, cols = fx["weeks"], fx["cols"]
    cut = weeks.index(D.PRESENT_FROM)
    bank = {"contract": D.HISTORY_CONTRACT, "unit": D.UNIT, "fields": list(D.FIELDS), "weeks": weeks[:cut], "values": {f: cols[f][:cut] for f in D.FIELDS},
            "segments": fx["segments"], "file_against_service": fx["file_against_service"],
            "sources": {"file": {"publisher": "Federal Reserve Bank of New York"}, "service": {"publisher": "Federal Reserve Bank of New York"}}}
    names = {"ust_ex_tips": "treasury_ex_tips", "tips": "tips", "agency_debt": "agency", "agency_mbs": "mbs", "corporate": "corporate_only", "other_mbs": "other_mbs"}
    classes = [{"key": key, "history": [{"date": weeks[i], "ftd_usd_mn": cols[col + ".deliver"][i], "ftr_usd_mn": cols[col + ".receive"][i]} for i in range(cut, len(weeks))]}
               for key, col in names.items()]
    return bank, {"contract": "fr2004-fails-research.v1", "generated_at": "2026-12-03T21:30:40+00:00", "classes": classes}


class DealerHistory(unittest.TestCase):
    def test_the_file_is_read_week_by_week_and_a_blank_is_not_reported(self):
        self.assertEqual(D.excel_day(33058.0), "1990-07-04")
        self.assertEqual(D.excel_day(41192), "2012-10-10")
        got = D.sheet_weeks(sheet())
        self.assertEqual((len(got), min(got), max(got)), (1163, "1990-07-04", "2012-10-10"))
        self.assertEqual(got["1990-07-04"], {"treasury.receive": 100, "treasury.deliver": 200, "agency.receive": 3, "agency.deliver": 4, "mbs.receive": 50, "mbs.deliver": 60})
        self.assertIn("corporate.deliver", got["2001-07-04"])
        self.assertNotIn("corporate.deliver", got["2001-06-27"])

    def test_a_file_that_is_not_the_fails_file_is_refused(self):
        rows = sheet()
        with self.assertRaises(ValueError):
            D.sheet_weeks([["Date", "Something else"]] + rows[1:])
        with self.assertRaises(ValueError):
            D.sheet_weeks(rows[:5] + rows[6:])                      # a week is missing
        with self.assertRaises(ValueError):
            D.sheet_weeks(rows[:5] + [rows[4]] + rows[5:])          # a week twice
        with self.assertRaises(ValueError):
            D.sheet_weeks([rows[0]] + [[r[0] + 1] + r[1:] for r in rows[1:]])   # weeks that end on a Thursday
        with self.assertRaises(ValueError):
            D.sheet_weeks(sheet(change=[(3, 1, -5.0)]))             # a negative amount
        with self.assertRaises(ValueError):
            D.sheet_weeks(rows[:1] + rows[2:])                      # does not start in July 1990

    def test_the_service_is_read_and_a_withheld_figure_is_no_figure(self):
        rows = service({("2005-03-02", "agency.deliver"): "*"})
        got = D.service_weeks(rows + [{"asofdate": "2005-03-02", "keyid": "PDSOMETHING", "value": "9"}])
        self.assertEqual((len(got), min(got), max(got)), (792, "1998-01-28", "2013-03-27"))
        self.assertNotIn("agency.deliver", got["2005-03-02"])
        self.assertEqual(got["2005-03-02"]["agency.receive"], 3 + (date(2005, 3, 2) - FIRST).days // 7)
        with self.assertRaises(ValueError):
            D.service_weeks(rows + [rows[0]])

    def test_the_file_is_proven_against_the_service_before_it_is_banked(self):
        a = D.sheet_weeks(sheet())
        check = D.compare(a, D.service_weeks(service()))
        self.assertEqual((check["weeks"], check["first"], check["last"], check["cells"], check["equal"], check["differ"]), (768, "1998-01-28", "2012-10-10", 5786, 5786, 0))
        revised = D.service_weeks(service({("2008-06-11", "treasury.deliver"): 1, ("2008-06-11", "mbs.receive"): 2}))
        check = D.compare(a, revised)
        self.assertEqual((check["differ"], check["differences"][0][:2]), (2, ["2008-06-11", "treasury.deliver"]))
        self.assertEqual(D.frozen_history(a, revised, {})["file_against_service"]["differ"], 2)     # a few revised weeks are the service's to say
        wrong = D.service_weeks(service({(d, "treasury.deliver"): 7 for d in wk("2000-01-05", 80)}))
        with self.assertRaises(ValueError):
            D.frozen_history(a, wrong, {})                                                          # one cell in a hundred apart: not the same figures
        with self.assertRaises(ValueError):
            D.frozen_history(D.sheet_weeks(sheet(until="2000-01-05")), D.service_weeks(service()), {})   # too few common weeks to prove anything

    def test_the_frozen_stretch_is_the_file_before_1998_and_the_service_from_then(self):
        svc = D.service_weeks(service({("2008-06-11", "treasury.deliver"): 12345}))
        doc = D.frozen_history(D.sheet_weeks(sheet()), svc, {"file": {"sha256": "x"}})
        self.assertEqual((doc["contract"], doc["unit"], len(doc["weeks"]), doc["weeks"][0], doc["weeks"][-1]), (D.HISTORY_CONTRACT, "usd_mn", 1187, "1990-07-04", "2013-03-27"))
        self.assertEqual(doc["segments"], [{"from": "1990-07-04", "to": "1998-01-21", "read_from": "file"}, {"from": "1998-01-28", "to": "2013-03-27", "read_from": "service"}])
        at = doc["weeks"].index
        self.assertEqual(doc["values"]["treasury.deliver"][at("2008-06-11")], 12345)                # where they differ the service is used
        self.assertEqual(doc["values"]["treasury.deliver"][at("1998-01-21")], 200 + at("1998-01-21"))
        self.assertIsNone(doc["values"]["corporate.deliver"][at("2001-06-27")])
        self.assertIsNotNone(doc["values"]["corporate.deliver"][at("2001-07-04")])
        back = D.read_history(json.loads(json.dumps(doc)))
        self.assertEqual(back["2008-06-11"]["treasury.deliver"], 12345)
        self.assertNotIn("corporate.receive", back["1995-01-04"])
        for broken in ({**doc, "contract": "other"}, {**doc, "weeks": doc["weeks"][1:]}, {**doc, "values": {**doc["values"], "mbs.deliver": [1]}}):
            with self.assertRaises(ValueError):
                D.read_history(broken)

    def test_the_present_report_keeps_each_class_whole(self):
        got = D.present_weeks(present(hole=("tips", 3)))
        first = got[D.PRESENT_FROM]
        self.assertEqual(first["treasury.deliver"], 1000 + 2000)             # without TIPS + TIPS
        self.assertEqual(first["corporate.receive"], 2000 * 5 + 2000 * 6)    # corporate + other MBS
        self.assertEqual((first["agency.deliver"], first["mbs.deliver"]), (3000, 4000))
        self.assertEqual((first["treasury_ex_tips.deliver"], first["tips.deliver"], first["corporate_only.receive"], first["other_mbs.receive"]), (1000, 2000, 10000, 12000))
        holed = got[wk(D.PRESENT_FROM, 4)[3]]
        self.assertNotIn("treasury.deliver", holed)                          # a part withheld: the whole is not made up
        self.assertNotIn("tips.deliver", holed)
        self.assertIn("treasury.receive", holed)
        with self.assertRaises(ValueError):
            D.present_weeks(present()[:5])
        with self.assertRaises(ValueError):
            D.present_weeks([{**c, "history": c["history"][1:]} for c in present()])

    def test_the_whole_history_joins_week_by_week(self):
        frozen = D.read_history(D.frozen_history(D.sheet_weeks(sheet()), D.service_weeks(service()), {}))
        weeks, cols = D.join(frozen, D.present_weeks(present()))
        self.assertEqual((len(weeks), weeks[0], weeks[-1]), (1217, "1990-07-04", wk(D.PRESENT_FROM, 30)[-1]))
        at = weeks.index
        self.assertIsNone(cols["all.deliver"][at("2001-06-27")])             # 'all four' starts with corporate
        self.assertEqual(cols["all.deliver"][at("2001-07-04")], sum(cols[c + ".deliver"][at("2001-07-04")] for c in ("treasury", "agency", "mbs", "corporate")))
        self.assertIsNone(cols["tips.deliver"][at("2013-03-27")])
        self.assertEqual(cols["tips.deliver"][at("2013-04-03")], 2000)
        with self.assertRaises(ValueError):
            D.join(frozen, D.present_weeks(present()) and {"2013-04-10": {}})   # a week is missing between the two


class DealerMeasures(unittest.TestCase):
    def test_times_normal_is_four_weeks_against_the_middle_week_of_the_year_before(self):
        col = [10000] * 60 + [40000] * 4
        self.assertEqual(D.average(col, 63), 40000.0)
        self.assertEqual(D.normal(col, 63), 10000)                     # the year before the four weeks, not including them
        self.assertEqual(D.average(col, 61), 25000.0)
        self.assertIsNone(D.average(col, 2))
        self.assertIsNone(D.average([1, None, 1, 1], 3))
        self.assertIsNone(D.normal(col, 20))                           # fewer than 26 weeks before
        m = D.measure(col)
        self.assertEqual((m["x"][63], m["level"][63], m["x"][60], m["level"][60]), (4.0, 2, 1.75, 0))
        self.assertEqual((m["avg"][63], m["normal"][63]), (40000, 10000))
        odd = [100, 300] * 30 + [800] * 4
        self.assertEqual(D.normal(odd, 63), 200.0)                     # the middle of an even number of weeks

    def test_the_rank_says_a_five_year_high_only_above_every_week_of_five_years(self):
        averages = [float(v) for v in range(1, 121)] + [120.0, 119.5, 500.0]
        self.assertEqual(D.rank_of(averages, 119), 100)
        self.assertEqual(D.rank_of(averages, 120), 99)                 # level with the highest: not above it
        self.assertEqual(D.rank_of(averages, 121), 98)
        self.assertEqual(D.rank_of(averages, 122), 100)
        self.assertIsNone(D.rank_of(averages, 50))                     # under two years of averages
        self.assertIsNone(D.rank_of([None] * 200, 150))
        old = [900.0] + [10.0] * 300 + [50.0]
        self.assertEqual(D.rank_of(old, 301), 100)                     # a high more than five years back does not count

    def test_the_levels(self):
        for x, rank, level in ((1.99, None, 0), (2.0, None, 1), (3.99, 50, 1), (4.0, 0, 2), (7.99, None, 2), (8.0, None, 3), (9.0, 100, 3),
                               (1.3, 94, 0), (1.3, 95, 1), (1.3, 100, 1), (1.24, 100, 0),      # a rank counts only with a rise behind it
                               (1.5, 100, 2), (1.49, 100, 1), (1.6, 99, 1)):
            self.assertEqual(D.level_of(x, rank), level, (x, rank))
        self.assertIsNone(D.level_of(None, None))
        self.assertIsNone(D.level_of(None, 100))                       # no normal yet: nothing is said
        self.assertEqual((D.level_of(9.0, 100, 4999), D.level_of(9.0, 100, 5000), D.level_of(9.0, None, None)), (0, 3, 3))   # too small an amount to alarm on

    def test_a_slow_climb_is_caught_by_the_rank_though_it_never_doubles(self):
        col = [int(10000 * 1.018 ** i) for i in range(300)]            # 1.8 percent a week: 1.6 times normal, never twice
        m = D.measure(col)
        self.assertLess(max(v for v in m["x"] if v is not None), 2.0)
        self.assertEqual((m["rank"][299], m["x"][299] >= 1.5, m["level"][299]), (100, True, 2))
        drift = [int(10000 * 1.003 ** i) for i in range(300)]          # 0.3 percent a week: a "five-year high" every week, 1.1 times normal
        md = D.measure(drift)
        self.assertEqual((md["rank"][299], md["x"][299] < 1.25, md["level"][299]), (100, True, 0))
        tiny = [int(10 * 1.018 ** i) for i in range(300)]              # the same climb in an amount too small to matter
        self.assertEqual((D.measure(tiny)["rank"][299], D.measure(tiny)["level"][299]), (100, 0))

    def test_a_stretch_keeps_its_peak_and_one_week_under_the_line_stays_inside(self):
        col = [10000] * 160 + [90000, 90000, 90000, 90000] + [10000] * 12
        weeks = wk("2000-01-05", len(col))
        m = D.measure(col)
        got = D.stretches(weeks, col, m)
        self.assertEqual(len(got), 1)
        s = got[0]
        self.assertEqual((s["from"], s["to"], s["x"], s["x_week"], s["level"], s["top_usd_mn"], s["top_week"]), (weeks[160], weeks[166], 9.0, weeks[163], 3, 90000, weeks[160]))
        self.assertEqual((s["five_year_high"], s["rank"], s["weeks"]), (True, 100, 7))
        short = D.stretches(weeks[:76], col[100:], D.measure(col[100:]))[0]
        self.assertEqual((short["rank"], short["five_year_high"], short["level"]), (None, False, 3))      # under two years of history: no rank is said
        apart = [10000] * 60 + [90000] * 4 + [10000] * 8 + [90000] * 4
        m2 = D.measure(apart)
        self.assertEqual(len(D.stretches(wk("2000-01-05", len(apart)), apart, m2)), 2)
        self.assertEqual(len(D.stretches(weeks, col, m, floor=3)), 1)
        self.assertEqual(D.stretches(weeks, [10000] * len(col), D.measure([10000] * len(col))), [])
        small = [100] * 160 + [900] * 4 + [100] * 12
        self.assertEqual(D.stretches(weeks, small, D.measure(small)), [])                                 # nine times normal of very little

    def test_the_newest_week_says_since_when(self):
        col = [100] * 60 + [300, 120, 90, 250]
        weeks = wk("2000-01-05", len(col))
        v = D.latest(weeks, col, D.measure(col))
        self.assertEqual((v["week"], v["usd_mn"], v["previous_usd_mn"], v["change_usd_mn"], v["not_this_high_since"], v["highest_on_record"]), (weeks[-1], 250, 90, 160, weeks[60], False))
        self.assertEqual((v["average_usd_mn"], v["normal_usd_mn"], v["x"], v["level_name"]), (190, 100, 1.9, "normal"))
        top = D.latest(weeks, col[:61], D.measure(col[:61]))
        self.assertTrue(top["highest_on_record"])
        self.assertIsNone(D.latest(weeks, [None] * len(col), D.measure([None] * len(col))))
        gone = col + [None]
        self.assertEqual(D.latest(wk("2000-01-05", len(gone)), gone, D.measure(gone))["week"], weeks[-1])   # a week not reported is not the newest

    def test_the_real_history_from_1990(self):
        fx = real()
        weeks, cols = fx["weeks"], fx["cols"]
        self.assertEqual((len(weeks), weeks[0], weeks[-1]), (1900, "1990-07-04", "2026-11-25"))
        at = weeks.index
        td = cols["treasury.deliver"]
        self.assertEqual((td[at("2008-10-22")], td[at("2001-09-19")], td[at("1996-03-06")], max(td)), (2683588, 1330120, 202765, 2683588))
        self.assertEqual(max(cols["mbs.deliver"]), cols["mbs.deliver"][at("2010-11-17")])
        doc = D.desk(weeks, cols, "2026-12-04T00:00:00+00:00", {}, None)
        m = doc["measured"]["treasury.deliver"]
        self.assertEqual((m["x"][at("2008-10-22")], m["level"][at("2008-10-22")], m["level"][at("2001-09-19")], m["level"][at("2026-11-25")]), (40.12, "3", "3", "0"))
        self.assertEqual(len(m["level"]), 1900)
        mbs = doc["measured"]["mbs.deliver"]
        self.assertEqual((mbs["x"][at("2010-11-17")], mbs["rank"][at("2010-11-17")], mbs["level"][at("2010-11-17")]), (1.6, 99, "1"))   # the record week: high for a year by then, so only the rank still says so
        by = {e["id"]: e for e in doc["episodes"]}
        self.assertEqual(len(by), len(D.EPISODES))
        gfc = by["gfc2008"]["series"]["treasury.deliver"]
        self.assertEqual((gfc["top_usd_mn"], gfc["top_week"], gfc["x"], gfc["level"], gfc["alarm_from"]), (2683588, "2008-10-22", 40.12, 3, "2008-09-03"))
        self.assertEqual(by["sep2001"]["series"]["treasury.deliver"]["alarm_from"], "2001-09-12")
        self.assertNotIn("corporate.deliver", by["ltcm1998"]["series"])
        self.assertEqual(by["aug2007"]["series"]["corporate.deliver"]["level"], 2)                      # the class that moved in August 2007
        late2010 = by["mbs2010"]["series"]["mbs.deliver"]
        self.assertEqual((late2010["top_usd_mn"], late2010["top_week"], late2010["rank"], late2010["level"]), (1225409, "2010-11-17", 100, 2))
        self.assertLess(late2010["x"], 2.0)
        corp = next(c for c in doc["classes"] if c["key"] == "corporate")
        self.assertEqual((corp["level_name"], corp["deliver"]["five_year_high"], corp["deliver"]["x"], corp["deliver"]["usd_mn"]), ("high", True, 1.82, 52773))
        self.assertEqual((doc["headline"]["classes_above_normal"], doc["headline"]["highest_level_name"], doc["as_of"]), (["corporate"], "high", "2026-11-25"))
        self.assertTrue(all(a["from"] <= a["to"] and a["level"] >= 1 for a in doc["alarms"]))
        self.assertEqual(sorted({a["level"] for a in doc["alarms"]}), [1, 2, 3])
        self.assertIs(doc["calls_eligible"], False)
        self.assertIs(doc["forecast_qualified"], False)
        json.dumps(doc, allow_nan=False)


class DealerHandler(unittest.TestCase):
    def setUp(self):
        import run_tests as base
        self.base = base

    def bucket(self):
        db = self.base.bucket()
        fx = real()
        bank, kept = bank_and_kept(fx)
        db.objects["data/warm/nyfed-research/dealer-fails-history.json"] = json.dumps(bank).encode()
        db.objects["data/settlement-fails.json"] = json.dumps(kept).encode()
        db.objects["data/repo-history/DTCC-TREASURY-FAILS.json"] = json.dumps({"id": "DTCC-TREASURY-FAILS", "label": "x", "dates": fx["daily"]["dates"], "values": fx["daily"]["values"]}).encode()
        return db

    def test_without_the_dealers_documents_the_desk_still_publishes_and_says_why(self):
        db = self.base.bucket()
        out = self.base.engine(db).lambda_handler({}, None)
        self.assertTrue(out["ok"])
        self.assertFalse(out["dealers"]["ok"])
        desk = json.loads(db.objects["data/fails-to-deliver.json"])
        self.assertEqual((desk["dealers"]["ok"], desk["dealers"]["key"]), (False, "data/fails-to-deliver/dealers.json"))
        self.assertIn("KeyError", desk["dealers"]["reason"])
        self.assertNotIn("data/fails-to-deliver/dealers.json", db.writes)

    def test_a_run_writes_the_dealers_document_and_the_desk_after_it(self):
        db = self.bucket()
        out = self.base.engine(db).lambda_handler({}, None)
        self.assertEqual((out["dealers"]["ok"], out["dealers"]["weeks"], out["dealers"]["as_of"], out["dealers"]["highest_level"]), (True, 1900, "2026-11-25", "high"))
        self.assertLess(db.writes.index("data/fails-to-deliver/dealers.json"), db.writes.index("data/fails-to-deliver.json"))
        doc = json.loads(db.objects["data/fails-to-deliver/dealers.json"])
        self.assertEqual((doc["engine"], doc["version"], doc["layer"], doc["unit"], doc["as_of"], len(doc["weeks"])), ("justhodl-fails-to-deliver", "1.3.0", "dealer-fails", "usd_mn", "2026-11-25", 1900))
        self.assertEqual(doc["cols"]["treasury.deliver"][doc["weeks"].index("2008-10-22")], 2683588)
        self.assertEqual(doc["file_against_service"], {"weeks": 768, "first": "1998-01-28", "last": "2012-10-10", "cells": 5786, "equal": 5764, "differ": 22})
        self.assertEqual((doc["daily"]["dates"][0], doc["daily"]["kept_by"], len(doc["daily"]["usd"])), ("2025-08-14", "justhodl-repo", 324))
        self.assertEqual(doc["sources"]["present"]["kept_by"], "justhodl-settlement-fails")
        self.assertIn("5,764 of 5,786", doc["notes"][-1])
        self.assertEqual(len(doc["marks"]), 4)
        desk = json.loads(db.objects["data/fails-to-deliver.json"])
        d = desk["dealers"]
        self.assertEqual((d["ok"], d["as_of"], d["first_week"], d["weeks"], [c["key"] for c in d["classes"]]), (True, "2026-11-25", "1990-07-04", 1900, ["treasury", "agency", "mbs", "corporate", "all"]))
        self.assertEqual(d["classes"][3]["deliver"], {"week": "2026-11-25", "usd_mn": 52773, "average_usd_mn": 66685, "normal_usd_mn": 36622, "x": 1.82, "rank_5y": 100, "level": 2})
        self.assertEqual(desk["version"], "1.3.0")

    def test_a_dry_run_builds_the_dealers_layer_and_writes_nothing(self):
        db = self.bucket()
        out = self.base.engine(db).lambda_handler({"dry_run": True}, None)
        self.assertEqual((out["dealers"]["ok"], out["dealers"]["weeks"]), (True, 1900))
        self.assertGreater(out["dealers"]["bytes"], 300000)
        self.assertEqual(db.writes, [])

    def test_a_report_that_stops_coming_is_said_to_be_late_and_a_broken_one_is_not_published(self):
        db = self.bucket()
        L = self.base.engine(db)
        doc, why = L.dealer_layer("2026-12-04T14:10:00+00:00")
        self.assertEqual((why, doc["quality"]), (None, {"newest_week": "2026-11-25", "days_old": 9, "late": False, "late_after_days": 21}))
        doc, why = L.dealer_layer("2026-12-20T14:10:00+00:00")
        self.assertEqual((doc["quality"]["days_old"], doc["quality"]["late"]), (25, True))
        kept = json.loads(db.objects["data/settlement-fails.json"])
        kept["classes"] = kept["classes"][:5]
        db.objects["data/settlement-fails.json"] = json.dumps(kept).encode()
        doc, why = L.dealer_layer("2026-12-04T14:10:00+00:00")
        self.assertIsNone(doc)
        self.assertIn("six classes", why)
        before = list(db.writes)
        out = L.lambda_handler({}, None)
        self.assertFalse(out["dealers"]["ok"])
        self.assertNotIn("data/fails-to-deliver/dealers.json", db.writes[len(before):])     # the last good dealers document stays as it is
        del db.objects["data/repo-history/DTCC-TREASURY-FAILS.json"]
        db.objects["data/settlement-fails.json"] = json.dumps(bank_and_kept(real())[1]).encode()
        doc, why = L.dealer_layer("2026-12-04T14:10:00+00:00")
        self.assertEqual((why, doc["daily"]), (None, None))                                   # the daily series is optional
