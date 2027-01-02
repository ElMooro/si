"""A stopped chart bank is carried on from the end-of-day bank, never joined straight to today's bar."""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/lambdas/justhodl-symdir/source"))
import stale_bank as S  # noqa: E402
import warehouse_routing as W  # noqa: E402

ET = S.ET


def days(a, b):
    d, out = date.fromisoformat(a), []
    while d <= date.fromisoformat(b):
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def bar(d, c, v=100.0):
    return [int(datetime(d.year, d.month, d.day, 14, 30, tzinfo=timezone.utc).timestamp()), c, c, c, c, v]


def eod(rows):
    return {"fields": ["t", "o", "h", "l", "c", "v"], "rows": [[int(datetime(d.year, d.month, d.day, 20, tzinfo=ET).timestamp() * 1000), c, c, c, c, 100.0] for d, c in rows]}


class Missing(Exception):
    response = {"Error": {"Code": "NoSuchKey"}}


class S3:
    def __init__(self, d):
        self.d, self.n = d, 0

    def get_object(self, Bucket, Key):
        self.n += 1
        if Key not in self.d:
            raise Missing()
        return {"Body": io.BytesIO(gzip.compress(json.dumps(self.d[Key]).encode())), "LastModified": datetime.now(timezone.utc)}


class StaleBank(unittest.TestCase):
    SPLITS = {S.SPLITS % "2026-11": [{"ticker": "SOXX", "execution_date": "2026-11-05", "split_from": 1, "split_to": 3}], S.SPLITS % "2026-12": []}

    def test_a_split_and_the_missing_sessions_are_put_back(self):
        D = days("2026-10-01", "2026-12-18")
        cut = date(2026, 11, 4)
        s3 = S3(dict(self.SPLITS, **{S.EOD % "SOXX": eod([(d, 450.0 if d <= cut else 150.0) for d in D])}))
        r = S.catch_up(s3, "b", {"bars": [bar(d, 450.0) for d in D if d <= cut], "bar_sources": ["x"] * len([d for d in D if d <= cut])}, "SOXX", date(2026, 12, 21))
        self.assertEqual([S.utc_day(b[0]) for b in r["bars"]], D)
        self.assertTrue(all(abs(b[4] - 150) < 1e-9 for b in r["bars"]))
        self.assertAlmostEqual(r["bars"][0][5], 300.0)
        self.assertEqual((r["bank_stopped"], r["caught_up"], len(r["bar_sources"])), ("2026-11-04", "2026-12-18", len(D)))
        self.assertTrue(S.fits(r, date(2026, 12, 21)))

    def test_a_drop_with_no_split_behind_it_is_not_joined(self):
        D = days("2026-11-02", "2026-12-18")
        cut = date(2026, 12, 11)
        for s3 in (S3({S.SPLITS % "2026-12": [], S.EOD % "ABC": eod([(d, 100.0 if d <= cut else 30.0) for d in D])}), S3({S.EOD % "ABC": eod([(d, 100.0) for d in D])}), S3({})):
            old = {"bars": [bar(d, 100.0) for d in D if d <= cut]}
            r = S.catch_up(s3, "b", old, "ABC", date(2026, 12, 21))
            self.assertIs(r, old)
            self.assertFalse(S.fits(r, date(2026, 12, 21)))

    def test_a_hole_kept_in_a_saved_answer_is_filled(self):
        D = days("2026-11-02", "2026-12-18")
        cut, today = date(2026, 12, 10), date(2026, 12, 21)
        s3 = S3({S.SPLITS % "2026-12": [], S.EOD % "LMT": eod([(d, 100.0 + i) for i, d in enumerate(D)])})
        held = [bar(d, 100.0 + i) for i, d in enumerate(D) if d <= cut] + [bar(today, 140.0)]
        r = S.catch_up(s3, "b", {"bars": held, "warehouse_key": "data/series-cache/x"}, "LMT", today)
        self.assertEqual([S.utc_day(b[0]) for b in r["bars"]], D + [today])
        self.assertEqual(r["bars"][-1][4], 140.0)

    def test_a_current_bank_costs_no_read(self):
        D = days("2026-11-02", "2026-12-18")
        s3, old = S3({}), {"bars": [bar(d, 100.0) for d in D], "warehouse_key": "data/warm/tv-bars/universe/US__SPY.json.gz"}
        self.assertIs(S.catch_up(s3, "b", old, "SPY", date(2026, 12, 21)), old)
        self.assertEqual(s3.n, 0)

    def test_the_morning_of_a_split(self):
        D = days("2026-10-01", "2026-11-04")
        s3, old = S3(dict(self.SPLITS)), {"bars": [bar(d, 450.0) for d in D]}
        r = S.split_today(s3, "b", old, "SOXX", date(2026, 11, 5), [150, 152, 149, 151.0, 10])
        self.assertAlmostEqual(r["bars"][-1][4], 150.0)
        self.assertIs(S.split_today(s3, "b", old, "SOXX", date(2026, 11, 5), [440, 441, 439, 440.0, 10]), old)

    def test_the_forming_bar_waits_when_sessions_are_missing(self):
        D = days("2026-11-02", "2026-12-11")
        old = {"warehouse_empty": False, "source_span": "day", "source_mult": 1, "bars": [bar(d, 100.0) for d in D]}
        ov = {"session": "2026-12-21", "t": 1797863400, "rows": {"ABC": [1, 1, 1, 1, 1]}}
        self.assertIs(W.with_forming_bar(old, "ABC", ["US:ABC"], ov, "day", 1), old)


if __name__ == "__main__":
    unittest.main()
