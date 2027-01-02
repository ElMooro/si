"""2026-12-24: ten banks held month and quarter bars among the days, and mid-session readings beside the day's final bar."""
import sys, unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))
import daily_bars as D
import market_history_integrity as integrity


def stamp(d, zone, h=0, m=0, s=0):
    return int(datetime(d.year, d.month, d.day, h, m, s, tzinfo=ZoneInfo(zone)).timestamp())


def days(zone, h, m, n=260, weekends=False, start=date(2025, 1, 2)):
    out, d, i = [], start, 0
    while len(out) < n:
        if weekends or d.weekday() < 5:
            c = 100 + (i * 7 % 13) + i * .1
            out.append([stamp(d, zone, h, m), c - .4, c + 1, c - 1, c, 1000])
            i += 1
        d += timedelta(days=1)
    return out


def month(rows, zone, y, mo, n=1):
    a, b = date(y, mo, 1), D._months_on(date(y, mo, 1), n)
    inside = [r for r in rows if a <= D.session_day(r[0], zone) < b]
    return [stamp(a, zone), inside[0][1], max(r[2] for r in inside), min(r[3] for r in inside), inside[-1][4], sum(r[5] for r in inside)]


class OneBarADay(unittest.TestCase):
    def test_month_and_quarter_bars_go_and_every_day_stays(self):
        rows = days(D.NY, 9, 30)
        bad = [month(rows, D.NY, 2025, 3, 3), month(rows, D.NY, 2025, 6), month(rows, D.NY, 2025, 8)]   # Mar 1 and Jun 1 are weekend days
        got, _, gone = D.tidy(rows + bad, "US:AAPL")
        self.assertEqual(got, rows)
        self.assertEqual(sorted(x["day"] for x in gone), ["2025-03-01", "2025-06-01", "2025-08-01"])
        self.assertEqual({x["why"] for x in gone}, {"period"})

    def test_a_market_stamped_at_midnight_keeps_its_own_firsts(self):
        rows = days(D.NY, 0, 0)
        bad = month(rows, D.NY, 2025, 11)                                # a Saturday
        got, _, gone = D.tidy(rows + [bad], "CME_MINI:ES1!")
        self.assertEqual(got, rows)
        self.assertEqual(len(gone), 1)
        self.assertIn(stamp(date(2025, 7, 1), D.NY), {r[0] for r in got})      # a Tuesday that is a day of its own

    def test_coins_keep_their_weekends(self):
        rows = days("UTC", 0, 0, 200, weekends=True)
        got, _, gone = D.tidy(rows, "COINBASE:BTCUSD")
        self.assertEqual((got, gone), (rows, []))
        self.assertGreater(sum(D.utc_day(r[0]).weekday() > 4 for r in got), 50)

    def test_a_venue_nobody_listed_keeps_its_sundays(self):
        rows = [r for r in days("UTC", 7, 0, 200, weekends=True) if D.utc_day(r[0]).weekday() not in (4, 5)]
        self.assertEqual(D.tidy(rows, "TADAWUL:2222")[0], rows)

    def test_a_mid_session_reading_gives_way_to_the_day(self):
        rows = days(D.NY, 9, 30)
        d = D.session_day(rows[100][0], D.NY)
        half = [stamp(d, D.NY, 10, 48, 39)] + rows[100][1:4] + [rows[100][4] + .2, 7]
        got, _, gone = D.tidy(rows + [half], "US:SPY")
        self.assertEqual(got, rows)
        self.assertEqual([x["why"] for x in gone], ["midsession"])

    def test_the_only_reading_of_a_weekday_is_kept(self):
        rows = days(D.NY, 9, 30)
        d = D.session_day(rows[-1][0], D.NY) + timedelta(days=1)
        while d.weekday() > 4:
            d += timedelta(days=1)
        live = [stamp(d, D.NY, 11, 2, 7)] + rows[-1][1:]
        self.assertEqual(D.tidy(rows + [live], "US:SPY")[0][-1], live)

    def test_a_currency_monday_is_a_monday_in_summer(self):
        rows = days(D.LONDON, 0, 0)
        got, _, gone = D.tidy(rows, "FX:EURUSD")
        self.assertEqual(gone, [])
        self.assertEqual({D.utc_day(r[0]).weekday() for r in got}, {0, 1, 2, 3, 4})
        self.assertEqual([r[1:] for r in got], [r[1:] for r in rows])

    def test_the_merge_refuses_months_and_heals_an_old_bank(self):
        rows = days(D.NY, 9, 30)
        months = [month(rows, D.NY, 2025, m) for m in range(2, 10)]
        with self.assertRaises(ValueError):
            integrity.merged_document({"bars": rows}, months, "US:AAPL", "US:AAPL", "yahoo-chart:AAPL")
        d = D.session_day(rows[-1][0], D.NY) + timedelta(days=1)
        while d.weekday() > 4:
            d += timedelta(days=1)
        new = [stamp(d, D.NY, 9, 30)] + rows[-1][1:]
        doc = integrity.merged_document({"bars": sorted(rows + months)}, [new], "US:AAPL", "US:AAPL", "polygon-grouped-daily:x")
        self.assertEqual(doc["bars"], rows + [new])
        self.assertEqual(doc["n"], len(rows) + 1)
        self.assertEqual(len(doc["bar_sources"]), doc["n"])
        self.assertEqual(doc["market_history_quality"]["rows_set_aside"], len(months))


if __name__ == "__main__":
    unittest.main()
