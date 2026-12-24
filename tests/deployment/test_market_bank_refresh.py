"""Pure-function checks for scripts/refresh_market_banks.py (no network, no AWS)."""
from datetime import datetime, timedelta, timezone
import os, sys, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "scripts"))
import refresh_market_banks as m

BANK = {"bars": [[1790947800, 333.26, 334.54, 330.61, 333.69, 33245500.0]]}   # 2026-10-02 09:30 ET


class T(unittest.TestCase):
    def test_us_ticker(self):
        self.assertEqual(m.us_ticker("NASDAQ:AAPL"), "AAPL")
        self.assertEqual(m.us_ticker("NYSE:BRK.B"), "BRK.B")
        self.assertIsNone(m.us_ticker("TVC:DXY"))
        self.assertIsNone(m.us_ticker("NASDAQ:AAPL/NASDAQ:MSFT"))

    def test_session_stamp_matches_bank_convention(self):
        self.assertEqual(m.session_ts("2026-10-02"), 1790947800)
        self.assertEqual(m.session_ts("2026-12-01") % 86400, 14 * 3600 + 1800)   # EST: 14:30 UTC

    def test_appends_only_later_sessions(self):
        s = {"2026-10-02": {"AAPL": {"o": 1, "h": 2, "l": .5, "c": 1.5, "v": 1}},
             "2026-10-05": {"AAPL": {"o": 333, "h": 334.5, "l": 330, "c": 332.89, "v": 10}}}
        rows, why = m.plan_append(BANK, s, "AAPL")
        self.assertEqual(why, "append 1")
        self.assertEqual(rows, [[m.session_ts("2026-10-05"), 333.0, 334.5, 330.0, 332.89, 10.0]])

    def test_the_warehouse_is_read_first_and_a_refusal_ends_the_asking(self):
        import gzip, io, json
        whole = [{"T": "T%d" % i, "o": 1, "h": 1, "l": 1, "c": 1, "v": 1} for i in range(m.WHOLE_MARKET_MIN)]
        held = {m.GROUPED_KEY % ("2026", "2026-12-23"): {"results": whole}, m.GROUPED_KEY % ("2026", "2026-12-21"): {"results": whole, "stand_in": True},
                m.US_EOD_MANIFEST: {"no_session": {"2026-12-25": 1}}}

        class S3:
            def get_object(self, Bucket, Key):
                return {"Body": io.BytesIO(gzip.compress(json.dumps(held[Key]).encode()))}
        asked, slept = [], []

        def ask(day, key):
            asked.append(day)
            raise RuntimeError("HTTP Error 429")
        got, stand_in, missing = m.gather_sessions(S3(), ["2026-12-25", "2026-12-24", "2026-12-23", "2026-12-22", "2026-12-21"], "k", ask, slept.append)
        self.assertEqual(sorted(got), ["2026-12-21", "2026-12-23"])
        self.assertEqual((asked, slept), (["2026-12-24"], []))                  # one refusal, no second question
        self.assertEqual((stand_in, missing), ({"2026-12-21"}, {"2026-12-24", "2026-12-22"}))

    def test_nothing_is_added_past_a_missing_session(self):
        s = {d: {"AAPL": {"o": 333, "h": 334.5, "l": 330, "c": 332.89, "v": 10}} for d in ("2026-10-05", "2026-10-07")}
        rows, why = m.plan_append(BANK, s, "AAPL", missing={"2026-10-06"})
        self.assertEqual([m.day_of(x) for x in rows], ["2026-10-05"])
        self.assertEqual(m.plan_append(BANK, {"2026-10-07": s["2026-10-07"]}, "AAPL", missing={"2026-10-06"}), ([], "waiting for 2026-10-06"))

    def test_a_recorded_split_no_longer_stops_a_bank(self):
        rec = {"since": "2026-08-29", "until": "2026-12-24", "by": {"SOXX": [("2026-10-07", 1 / 3)]}}
        bank = {"bars": [[m.session_ts(d), 300, 303, 297, 300.0 + i, 10] for i, d in enumerate(("2026-10-01", "2026-10-02", "2026-10-05", "2026-10-06"))]}
        s = {"2026-10-07": {"SOXX": {"o": 101, "h": 103, "l": 100, "c": 102, "v": 33}}}
        self.assertTrue(m.plan_append(bank, s, "SOXX")[1].startswith("identity guard"))
        rows, why = m.plan_append(bank, s, "SOXX", recorded=rec)
        self.assertEqual(why, "append 1")
        bars, found = m.on_todays_shares(bank["bars"] + rows, "SOXX", rec)
        self.assertEqual([round(b[4], 2) for b in bars], [100.0, 100.33, 100.67, 101.0, 102.0])
        self.assertEqual((bars[0][5], len(found)), (30.0, 1))
        fell = bank["bars"] + [[m.session_ts("2026-10-07"), 89, 90, 87, 88.9, 33]]         # split and a 12% fall on one day
        self.assertEqual(len(m.on_todays_shares(fell, "SOXX", rec)[1]), 1)
        self.assertEqual(m.on_todays_shares(fell, "SOXX", rec, [{"date": "2026-10-07"}]), (fell, []))
        self.assertEqual(m.on_todays_shares(bars, "SOXX", rec), (bars, []))               # a second run changes nothing
        self.assertEqual(m.plan_append(bank, s, "SOXX", recorded=dict(rec, by={"SOXX": [("2026-10-07", .5)]}))[0], [])

    def test_skipped_sessions_are_filled_only_where_the_prices_join(self):
        bank = {"bars": [[m.session_ts(d), 10, 10.4, 9.8, 10.1, 5] for d in ("2026-10-01", "2026-10-02", "2026-10-07")]}
        s = {d: {"BITO": {"o": 10, "h": 10.5, "l": 9.9, "c": 10.2, "v": 7}} for d in ("2026-10-02", "2026-10-05", "2026-10-06", "2026-10-07", "2026-10-08")}
        self.assertEqual([m.day_of(r) for r in m.fill_inside(bank, s, "BITO")], ["2026-10-05", "2026-10-06"])
        s["2026-10-07"]["BITO"]["c"] = s["2026-10-07"]["BITO"]["h"] = 40           # the file and the bank disagree beside the hole
        self.assertEqual(m.fill_inside(bank, s, "BITO"), [])

    def test_coin_banks_go_on_from_the_coin_file(self):
        day = lambda i: (datetime(2026, 9, 1, tzinfo=timezone.utc) + timedelta(days=i))
        coin = [[day(i).strftime("%Y-%m-%d"), 100 + i, 102 + i, 99 + i, 101 + i, 5] for i in range(60)]
        bank = {"bars": [[int(day(i).timestamp()), 100 + i, 102 + i, 99 + i, 101 + i, 9e9] for i in range(40)] + [[int(day(40).timestamp()), 140, 140.5, 139.5, 139.9, 1e9]]}
        rows, why = m.coin_rows(bank, coin, day(59).strftime("%Y-%m-%d"))
        self.assertEqual((rows[0][0], rows[0][4], len(rows)), (int(day(40).timestamp()), 141.0, 19))       # the half day is replaced, today is not taken
        self.assertIsNone(rows[0][5])
        self.assertEqual(m.coin_rows({"bars": bank["bars"][:40] + rows}, coin, day(59).strftime("%Y-%m-%d")), ([], "current"))
        self.assertEqual(m.coin_rows(bank, [[r[0]] + [x * 2 for x in r[1:]] for r in coin], "2027-01-01")[0], [])

    def test_a_saved_answer_out_of_step_with_its_bank_is_written_again(self):
        import hashlib, io, json
        days = ["2026-10-%02d" % d for d in (5, 6, 7, 8, 9)]
        rows = [[m.session_ts(d), 25, 26, 24, 25 + i, 9] for i, d in enumerate(days)]
        old = [[d, 100, 104, 96, 100 + 4 * i, 2] for i, d in enumerate(days[:3])] + [[d, 25, 26, 24, 28 + i, 9] for i, d in enumerate(days[3:])]
        doc = {"id": "EMBJ", "source": "warehouse:tv-bars (banked just now)", "ohlc": old, "obs": [[x[0], x[4]] for x in old]}
        h = hashlib.sha1(b"EMBJ").hexdigest()
        put = {}

        class S3:
            def get_object(self, Bucket, Key):
                if Key != "data/series-cache/%s/%s.json" % (h[:2], h):
                    raise KeyError(Key)
                return {"Body": io.BytesIO(json.dumps(doc).encode())}

            def put_object(self, **k):
                put[k["Key"]] = json.loads(k["Body"])
        self.assertEqual(m.refresh_series_cache(S3(), "US:EMBJ", "EMBJ", "x/US__EMBJ.json.gz", rows, "bank"), ["EMBJ"])
        self.assertEqual([x[1] for x in list(put.values())[0]["obs"]], [25, 26, 27, 28, 29])

    def test_identity_guard_and_invalid_rows(self):
        s = {"2026-10-05": {"AAPL": {"o": 33, "h": 34, "l": 32, "c": 33.3, "v": 1}}}
        rows, why = m.plan_append(BANK, s, "AAPL")
        self.assertEqual(rows, []); self.assertTrue(why.startswith("identity guard"))
        bad = {"2026-10-05": {"AAPL": {"o": 333, "h": 300, "l": 330, "c": 332, "v": 1}}}   # high < open
        self.assertEqual(m.plan_append(BANK, bad, "AAPL")[0], [])

    def test_current_bank_is_left_alone(self):
        s = {"2026-10-02": {"AAPL": {"o": 333, "h": 335, "l": 330, "c": 333.69, "v": 1}}}
        self.assertEqual(m.plan_append(BANK, s, "AAPL"), ([], "current"))

    def test_never_leaves_a_hole(self):
        s = {"2026-10-07": {"AAPL": {"o": 333, "h": 335, "l": 330, "c": 334, "v": 1}}}
        rows, why = m.plan_append(BANK, s, "AAPL", earliest="2026-10-07")   # Oct 5-6 never fetched
        self.assertEqual(rows, []); self.assertTrue(why.startswith("gap"))
        rows, why = m.plan_append(BANK, s, "AAPL", earliest="2026-10-05")   # fetched; no rows = holiday/halt
        self.assertEqual(why, "append 1")


if __name__ == "__main__":
    unittest.main()
