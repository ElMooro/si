"""Tests for justhodl-fails-to-deliver: the arithmetic (ftd_build) on records shaped as the keeper stores them
(ops 7223; split cases from ops 7227, price and scale cases from ops 7228), and the handler end to end on an in-memory bucket.
The Treasury and primary-dealer layer's tests (engine 1.2.0) are in test_dealers.py and the tests of the record since 2004
(engine 1.3.0, deployed 2026-12-06) in test_history.py; both run from here. Run: python run_tests.py"""
import gzip
import io
import json
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import ftd_build as B  # noqa: E402

FIELDS = ["source_index", "source_line", "settlement_date", "reported_symbol", "reported_description", "fail_balance_shares",
          "reported_previous_day_price", "previous_reported_date", "previous_record_present", "previous_fail_balance_shares",
          "adjacent_balance_change_shares", "adjacent_balance_change_pct", "comparison_status"]
DATES = ["2026-10-%02d" % d for d in (1, 2, 5, 6, 7, 8, 9, 12, 13, 14, 15, 16, 19, 20, 21, 22, 23, 26, 27, 28, 29, 30)] + ["2026-11-02", "2026-11-03"]


def obs(date, symbol, shares, price, name=None):
    return [0, 1, date, symbol, name or (symbol + " INC COMMON STOCK"), str(shares), "" if price is None else str(price), None, False, None, None, None, "x"]


def record(cusip, points):
    return {"reported_cusip": cusip, "observations": points, "reported_labels": []}


def kept():
    """Five securities: a stock standing every day, a fund, a symbol under two records, one that cleared, one new."""
    return {
        "aa": record("000000001", [obs(d, "STND", 60000 + 1000 * i, 10.0) for i, d in enumerate(DATES)]),
        "ab": record("000000002", [obs(d, "FUND", 500000, 50.0, "BIG FUND ETF") for d in DATES[-3:]]),
        "ac": record("000000003", [obs(DATES[-1], "TWIN", 300, 2.0), obs(DATES[-2], "TWIN", 100, 2.0)]),
        "ad": record("000000004", [obs(DATES[-1], "TWIN", 700, 3.0, "TWIN NEW NAME")]),
        "ae": record("000000005", [obs(d, "GONE", 9000, 1.0) for d in DATES[-6:-1]]),
        "af": record("000000006", [obs(DATES[-1], "NEWB", 20000, None), obs(DATES[0], "OLDX", 5, 1.0), obs(DATES[-1], "", 9, 1.0), obs("2020-01-01", "ZZZZ", 9, 1.0)]),
    }


def folded():
    f = B.Fold(FIELDS, DATES)
    for r in kept().values():
        f.add(r)
    return f


class Arithmetic(unittest.TestCase):
    def test_figures_are_read_as_written_and_a_blank_is_no_figure(self):
        self.assertEqual([B.number(x) for x in ("24", "8.69", " 1,250 ", 7, 2.5)], [24.0, 8.69, 1250.0, 7.0, 2.5])
        for nothing in ("", ".", "n/a", None, True, float("nan"), float("inf")):
            self.assertIsNone(B.number(nothing), nothing)

    def test_one_series_per_symbol_and_a_symbol_under_two_records_is_summed_and_says_so(self):
        f = folded()
        self.assertEqual((f.records, f.observations, f.no_symbol, f.off_calendar, f.bad), (6, len(DATES) + 3 + 2 + 1 + 5 + 4, 1, 1, 0))
        self.assertEqual(sorted(f.series), ["FUND", "GONE", "NEWB", "OLDX", "STND", "TWIN"])
        last = len(DATES) - 1
        self.assertEqual(f.series["TWIN"][last], [1000.0, 3.0, 300 * 2.0 + 700 * 3.0, 2])      # the larger balance's price labels the day
        self.assertEqual(f.series["TWIN"][last - 1], [100.0, 2.0, 200.0, 1])
        self.assertEqual(f.name("TWIN"), "TWIN NEW NAME")
        self.assertEqual(f.series["NEWB"][last], [20000.0, None, None, 1])                      # no price: no dollar figure

    def test_a_summary_without_the_fields_is_refused(self):
        with self.assertRaises(ValueError):
            B.Fold(["settlement_date", "reported_symbol"], DATES)

    def test_totals_by_date_count_what_was_reported_and_nothing_else(self):
        f = folded()
        t = B.totals(f.series, len(DATES), {"STND": "Stock", "FUND": "Fund"})
        last = len(DATES) - 1
        self.assertEqual(t["securities"][last], 4)                       # STND, FUND, TWIN, NEWB - GONE cleared, OLDX long gone
        self.assertEqual(t["shares"][last], 60000 + 1000 * last + 500000 + 1000 + 20000)
        self.assertEqual(t["usd"][last], (60000 + 1000 * last) * 10.0 + 500000 * 50.0 + 2700.0)
        self.assertEqual(t["no_price"][last], 1)
        self.assertEqual(t["securities"][0], 2)
        self.assertEqual(t["by_class"]["Fund"][last], 25000000.0)
        self.assertEqual(t["by_class"][B.NOT_LISTED][last], 2700.0)
        self.assertEqual(sum(t["by_class"][k][last] for k in t["by_class"]), t["usd"][last])

    def test_a_row_carries_its_change_its_standing_and_its_peak(self):
        f, n = folded(), len(DATES)
        r = B.row("STND", f.series["STND"], n, "Standing Co", "Stock", shares_out=2_000_000, adv=40_000)
        self.assertEqual((r["sh"], r["psh"], r["chg"], r["run"], r["days"], r["last"]), (83000, 82000, 1000, n, n, n - 1))
        self.assertEqual((r["usd"], r["chg_usd"], r["mx"], r["mxd"]), (830000.0, 10000.0, 83000, n - 1))
        self.assertEqual(r["a20"], int(round(sum(60000 + 1000 * i for i in range(n - 20, n)) / 20)))
        self.assertEqual((r["so"], r["pso"], r["adv"], r["dov"]), (2000000, 4.15, 40000, 2.075))
        self.assertEqual(r["thr"], n)                                    # 10,000 shares and 0.5% of 2,000,000 on every date
        thin = B.row("STND", f.series["STND"], n, shares_out=14_000_000)
        self.assertEqual(thin["thr"], n - 10)                            # 0.5% of 14,000,000 = 70,000: the last fourteen dates only
        plain = B.row("STND", f.series["STND"], n)
        self.assertTrue(all(k not in plain for k in ("so", "pso", "thr", "adv", "dov")))
        self.assertEqual(plain["k"], B.NOT_LISTED)

    def test_cleared_new_and_long_gone(self):
        f, n = folded(), len(DATES)
        gone = B.row("GONE", f.series["GONE"], n)
        self.assertEqual((gone["sh"], gone["psh"], gone["chg"], gone["run"], gone["usd"], gone["chg_usd"]), (0, 9000, -9000, 0, 0.0, -9000.0))
        new = B.row("NEWB", f.series["NEWB"], n)
        self.assertEqual((new["sh"], new["psh"], new["run"], new["usd"], new["chg_usd"]), (20000, 0, 1, None, None))
        self.assertIsNone(B.row("OLDX", f.series["OLDX"], n))             # last seen more than ten dates ago

    def test_boards_are_sorted_and_keep_their_meaning(self):
        f, n = folded(), len(DATES)
        classes = {"STND": "Stock", "FUND": "Fund"}
        rows = [r for r in (B.row(s, c, n, f.name(s), classes.get(s), {"STND": 2_000_000}.get(s), {"STND": 40_000}.get(s)) for s, c in f.series.items()) if r]
        b = B.boards(rows)
        self.assertEqual([r["s"] for r in b["largest_usd"]], ["FUND", "STND", "TWIN"])          # NEWB has no price: not ranked in dollars
        self.assertEqual([r["s"] for r in b["largest_stocks_usd"]], ["STND"])
        self.assertEqual([r["s"] for r in b["largest_funds_usd"]], ["FUND"])
        self.assertEqual([r["s"] for r in b["largest_of_shares_out"]], ["STND"])
        self.assertEqual([r["s"] for r in b["largest_days_of_volume"]], ["STND"])
        self.assertEqual([r["s"] for r in b["threshold_like"]], ["STND"])
        self.assertEqual([r["s"] for r in b["standing"]], ["STND"])
        self.assertEqual([r["s"] for r in b["cleared"]], ["GONE"])
        self.assertEqual([r["s"] for r in b["new_on_the_list"]], [])                             # NEWB is new but unpriced; TWIN was there before
        self.assertEqual([r["s"] for r in b["rises_usd"]], ["STND", "TWIN"])                    # +$10,000 and +$2,500; the fund did not move
        h = B.headline(B.totals(f.series, n, classes), rows, n)
        self.assertEqual((h["securities"], h["no_price"], h["cleared"], h["standing"], h["threshold_like"], h["with_share_count"]), (4, 1, 1, 1, 1, 1))
        self.assertEqual(h["by_class"]["Fund"], {"usd": 25000000.0, "securities": 1})
        self.assertEqual(h["usd_rank_in_window"], 1)

    def test_the_table_and_the_history_files(self):
        f, n = folded(), len(DATES)
        rows = [r for r in (B.row(s, c, n, f.name(s)) for s, c in f.series.items()) if r]
        t = B.table(rows)
        self.assertEqual(t["cols"], list(B.COLS))
        self.assertEqual([r[0] for r in t["rows"]], ["FUND", "STND", "TWIN", "NEWB", "GONE"])
        self.assertEqual(len(t["rows"][0]), len(B.COLS))
        buckets = B.history_buckets(f.series, {s: f.name(s) for s in f.series}, {"FUND": "Fund"})
        where = B.bucket_of("STND")
        self.assertRegex(where, "^[0-9a-f]{2}$")
        # FNV-1a, 32 bit: known values, so the page's one-line copy can be held to the same ones
        self.assertEqual([B.bucket_of(x) for x in ("", "a", "foobar", "AAPL", "GME", "BRK.B")], ["c5", "2c", "68", "0b", "5c", "3a"])
        self.assertEqual(len({B.bucket_of("S%04d" % i) for i in range(4000)}), 256)
        one = buckets[where]["STND"]
        self.assertEqual((one["d"], one["sh"][0], one["sh"][-1], one["px"][0]), (list(range(n)), 60000, 83000, 10.0))
        self.assertEqual(sum(len(v) for v in buckets.values()), 6)                               # every symbol, the long gone one too
        self.assertEqual(buckets[B.bucket_of("FUND")]["FUND"]["k"], "Fund")

    def test_average_volume_needs_half_the_sessions(self):
        sessions = [[{"T": "AAA", "v": 100}, {"T": "BBB", "v": 10}], [{"T": "AAA", "v": 300}], [{"T": "AAA", "v": 200}, {"T": "CCC", "v": "x"}]]
        self.assertEqual(B.average_volume(sessions), {"AAA": 200.0})
        self.assertEqual(B.average_volume(sessions, {"BBB"}), {})
        self.assertEqual(B.average_volume([]), {})

    def test_classes(self):
        self.assertEqual([B.class_of(x) for x in ("CS", "ETF", "adrc", "PFD", "WARRANT", "UNIT", "SP", None, "XYZ")],
                         ["Stock", "Fund", "ADR", "Preferred", "Other", "Other", "Other", B.NOT_LISTED, "Other"])
        self.assertTrue(all(B.class_of(x) in B.CLASSES for x in ("CS", "ETF", "ADRC", "PFD", "RIGHT", None, "anything")))

    def test_a_misprinted_price_is_set_aside_and_a_price_that_stays_moved_is_kept(self):
        """ops 7228, real records: the SEC's file prices IBDR at 24,235.00 on 2026-06-30 between 24.22 and 24.23."""
        f = B.Fold(FIELDS, DATES)
        f.add(record("1", [obs(DATES[3], "IBDR", 100, 24.22), obs(DATES[4], "IBDR", 6078, 24235.0), obs(DATES[5], "IBDR", 50, 24.23)]))
        f.add(record("2", [obs(DATES[3], "LOWP", 100, 24.0), obs(DATES[4], "LOWP", 100, 0.024), obs(DATES[5], "LOWP", 100, 24.1)]))          # a thousandth
        f.add(record("3", [obs(DATES[3], "SPLT", 100, 0.04), obs(DATES[4], "SPLT", 100, 4.1), obs(DATES[5], "SPLT", 100, 4.0)]))              # a reverse split: it stays
        f.add(record("4", [obs(DATES[3], "MOVE", 100, 10.0), obs(DATES[4], "MOVE", 100, 95.0), obs(DATES[5], "MOVE", 100, 10.5)]))            # under ten times: a real day
        f.add(record("5", [obs(DATES[0], "FARA", 100, 1.0), obs(DATES[11], "FARA", 100, 500.0), obs(DATES[23], "FARA", 100, 1.0)]))           # neighbours too far away to judge
        f.add(record("6", [obs(DATES[4], "ENDS", 100, 9000.0), obs(DATES[5], "ENDS", 100, 9.0)]))                                             # a first observation has one neighbour
        self.assertEqual(B.set_aside_prices(f), [("IBDR", 4, 24235.0), ("LOWP", 4, 0.024)])
        self.assertEqual(f.series["IBDR"][4], [6078.0, None, None, 1])                  # the balance stays; no price, no dollars
        self.assertEqual((f.series["SPLT"][4][1], f.series["MOVE"][4][1], f.series["FARA"][11][1], f.series["ENDS"][4][1]), (4.1, 95.0, 500.0, 9000.0))
        t = B.totals(f.series, len(DATES))
        self.assertEqual((t["no_price"][4], t["securities"][4]), (2, 5))
        self.assertEqual(B.set_aside_prices(folded()), [])

    def test_a_date_far_off_the_scale_of_the_rest_is_named_with_who_made_it(self):
        """ops 7228, real records: 2026-06-29 stands at $435bn against a usual $4bn - GOOG, GOOGL, AMD, XOM for one day."""
        usual = [4.0, 5.0, 3.0, 6.0, 4.5, 7.0, 3.5, 5.5, 4.2, 6.1] * 3
        self.assertEqual(B.off_scale(usual), [])
        self.assertEqual(B.off_scale(usual[:12] + [435.0] + usual[12:]), [12])
        self.assertEqual(B.off_scale(usual + [28.0]), [])                               # exactly four times the reference is on the scale
        self.assertEqual(B.off_scale(usual + [28.1]), [30])
        self.assertEqual(B.off_scale([1.0] * 26 + [9.0] * 4), [])                       # four dates far above: an uneven series, not a broken scale
        self.assertEqual(B.off_scale([0.0] * 28 + [5.0, 9.0]), [])                      # a sparse series has no usual level to stand off
        self.assertEqual(B.off_scale([1.0, 2.0, 400.0]), [])                            # too short to judge
        f = B.Fold(FIELDS, DATES)
        f.add(record("1", [obs(d, "STND", 1000, 10.0) for d in DATES]))
        f.add(record("2", [obs(DATES[7], "GOOG", 248_973_807, 334.69), obs(DATES[7], "XOM", 320_137_071, 136.54), obs(DATES[7], "TINY", 5, 1.0)]))
        t = B.totals(f.series, len(DATES))
        self.assertEqual([x["at"] for x in t["off_scale"]["usd"]], [7])
        self.assertEqual(t["off_scale"]["usd"][0]["largest"][:2], [["GOOG", round(248_973_807 * 334.69, 2)], ["XOM", round(320_137_071 * 136.54, 2)]])
        self.assertEqual(t["off_scale"]["shares"][0]["largest"][:2], [["XOM", 320_137_071], ["GOOG", 248_973_807]])
        self.assertEqual(B.totals(folded().series, len(DATES))["off_scale"], {"usd": [], "shares": []})

    def test_splits_are_read_from_both_banks_and_one_split_is_not_counted_twice(self):
        first = [[{"ticker": "LICN", "execution_date": "2026-11-20", "split_from": 100, "split_to": 1}, {"ticker": "BAD", "execution_date": "2026-11-20", "split_from": 0, "split_to": 1}]]
        second = [[{"symbol": "LICN", "date": "2026-11-21", "numerator": 1, "denominator": 100},            # the same split, a day apart
                   {"symbol": "BRK-B", "date": "2026-11-05", "numerator": 3, "denominator": 2},
                   {"symbol": "LICN", "date": "2026-06-01", "numerator": 1, "denominator": 4}, {"symbol": "X", "date": "soon", "numerator": 1, "denominator": 4}]]
        self.assertEqual(B.splits_of(first, second), {"LICN": [("2026-06-01", 4.0, 1.0), ("2026-11-20", 100.0, 1.0)], "BRK.B": [("2026-11-05", 2.0, 3.0)]})
        self.assertEqual(B.months("2026-11-13", "2027-01-02"), ["2026-11", "2026-12", "2027-01"])
        self.assertEqual(B.rows_of({"results": [{"a": 1}, 2]}), [{"a": 1}])

    def test_a_count_is_taken_back_before_a_split_executed_after_the_date(self):
        """ops 7227, real records: LICN's balance of 6,802,102 on 2026-11-13 read 2,011% of 338,268 shares - the count
        AFTER the 100-for-1 reverse split of 2026-11-20. Its count on the date was 33.8 million: 20.1%."""
        dates = ["2026-11-10", "2026-11-12", "2026-11-13"]
        self.assertEqual(B.counts_on(338_268, dates, [("2026-11-20", 100.0, 1.0)], "2026-12-03"), [33_826_800.0] * 3)
        self.assertEqual(B.counts_on(338_268, dates, [("2026-06-01", 4.0, 1.0)], "2026-12-03"), 338_268)                  # before the window: already in the count
        self.assertEqual(B.counts_on(338_268, dates, [("2026-12-09", 50.0, 1.0)], "2026-12-03"), 338_268)                 # announced, not executed yet
        self.assertEqual(B.counts_on(1000, dates, [("2026-11-12", 1.0, 2.0)], "2026-12-03"), [500.0, 1000.0, 1000.0])      # a split inside the window
        self.assertEqual(B.counts_on(1000, dates, [("2026-11-12", 10.0, 1.0), ("2026-11-20", 5.0, 1.0)], "2026-12-03"), [50_000.0, 5000.0, 5000.0])
        f, n = folded(), len(DATES)
        counts = B.counts_on(100_000, DATES, [("2026-11-20", 100.0, 1.0)], "2026-12-03")
        r = B.row("STND", f.series["STND"], n, shares_out=counts)                      # 83,000 of 10,000,000 on the date
        self.assertEqual((r["so"], r["pso"], "so_unfit" in r), (10_000_000, 0.83, False))
        self.assertEqual(B.row("STND", f.series["STND"], n, shares_out=100_000)["so_unfit"], True)                         # what the count read before
        inside = B.counts_on(2_000_000, DATES, [(DATES[-3], 1.0, 4.0)], "2026-12-03")                                     # 4-for-1 three dates ago
        self.assertEqual((inside[-4], inside[-3]), (500_000.0, 2_000_000.0))
        self.assertEqual(B.row("STND", f.series["STND"], n, shares_out=inside)["thr"], B.row("STND", f.series["STND"], n, shares_out=2_000_000)["thr"])

    def test_a_share_count_that_cannot_be_this_securitys_makes_no_figure(self):
        """A balance above half the count on its date is not measured against it."""
        f, n = folded(), len(DATES)
        unfit = B.row("STND", f.series["STND"], n, shares_out=100_000)                 # 83,000 of 100,000
        self.assertTrue(unfit["so_unfit"])
        self.assertTrue(all(k not in unfit for k in ("so", "pso", "thr")))
        edge = B.row("STND", f.series["STND"], n, shares_out=166_000)                  # exactly half: still measured
        self.assertEqual((edge["pso"], "so_unfit" in edge), (50.0, False))
        fell = B.row("GONE", f.series["GONE"], n, shares_out=10_000)                   # 9,000 the date before, none now
        self.assertTrue(fell["so_unfit"])
        rows = [unfit, B.row("FUND", f.series["FUND"], n, shares_out=50_000_000)]
        self.assertEqual([r["s"] for r in B.boards(rows)["largest_of_shares_out"]], ["FUND"])
        self.assertEqual(B.headline(B.totals(f.series, n), rows, n)["share_count_set_aside"], 1)


class Bucket:
    """An in-memory bucket with the calls the engine makes."""

    def __init__(self, objects):
        self.objects, self.writes = dict(objects), []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body
        self.writes.append(Key)

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k, "Size": 60000} for k in sorted(self.objects) if k.startswith(Prefix)]}


def gz(value):
    return gzip.compress(json.dumps(value).encode())


def bucket(with_warehouse=True, cusips=6, rows=None):
    records = kept()
    shards = {"00": {"key": "data/sec-ftd-research/records/a.json", "bytes": 1}, "01": {"key": "data/sec-ftd-research/records/b.json", "bytes": 1}}
    names = sorted(records)
    summary = {"contract": "sec-ftd-original-research.v1", "generated_at": "2026-12-02T21:41:05+00:00", "dates": DATES, "point_fields": FIELDS,
               "record_shards": shards, "counts": {"cusips": cusips, "original_rows": rows if rows is not None else sum(len(r["observations"]) for r in records.values())},
               "sources": [{"archive_label": {"year": 2026, "month": 10, "file": "b"}}]}
    objects = {"data/squeeze-fuel.json": json.dumps(summary).encode(),
               "data/sec-ftd-research/records/a.json": json.dumps({"contract": "x", "records": {k: records[k] for k in names[:3]}}).encode(),
               "data/sec-ftd-research/records/b.json": json.dumps({"contract": "x", "records": {k: records[k] for k in names[3:]}}).encode()}
    if with_warehouse:
        objects["data/warm/massive-standin/tickers-stocks-active/latest.json.gz"] = gz({"results": [
            {"ticker": "STND", "name": "Standing Company", "type": "CS"}, {"ticker": "FUND", "name": "Big Fund", "type": "ETF"}, {"ticker": "ELSE", "type": "CS"}]})
        objects["data/warm/massive-standin/_index/reference-state.json.gz"] = gz({"through": "2026-11-20", "shares": {
            "STND": {"w": 200_000, "c": 9, "d": "2026-11-19", "s": "massive"}, "FUND": {"w": 0}, "ELSE": {"w": 5}}})     # STND: the count AFTER its reverse split
        objects["data/warm/polygon-bank/splits/2026-10.json.gz"] = gz({"results": [{"ticker": "ELSE", "execution_date": "2026-10-09", "split_from": 1, "split_to": 2}]})
        objects["data/warm/fmp/splits-calendar/2026-11.json.gz"] = gz([{"symbol": "STND", "date": "2026-11-18", "numerator": 1, "denominator": 10}])   # 10 for 1, after the latest date
        for day in ("2026-10-30", "2026-11-02", "2026-11-03", "2026-11-04", "2026-11-07"):
            objects["data/warm/polygon-full/grouped/2026/%s.json.gz" % day] = gz({"results": [{"T": "STND", "v": 40000}, {"T": "FUND", "v": 1_000_000}]})
    return Bucket(objects)


def engine(db):
    fake = types.ModuleType("boto3")
    fake.client = lambda *a, **k: db
    cfg = types.ModuleType("botocore.config")
    cfg.Config = lambda **k: None
    saved = {k: sys.modules.get(k) for k in ("boto3", "botocore", "botocore.config", "lambda_function")}
    sys.modules.update({"boto3": fake, "botocore": types.ModuleType("botocore"), "botocore.config": cfg})
    sys.modules.pop("lambda_function", None)
    try:
        import lambda_function as L
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    L.print = lambda *a, **k: None
    return L


class Handler(unittest.TestCase):
    def test_a_dry_run_reads_everything_and_writes_nothing(self):
        db = bucket()
        out = engine(db).lambda_handler({"dry_run": True}, None)
        self.assertEqual(db.writes, [])
        self.assertEqual((out["ok"], out["dry_run"], out["as_of"], out["files_read"], out["records"], out["symbols"], out["rows"]), (True, True, "2026-11-03", 2, 6, 6, 5))
        self.assertEqual(out["securities"], 4)
        self.assertEqual(out["boards"]["largest_usd"][0][0], "FUND")

    def test_a_run_publishes_the_desk_the_table_and_the_history_and_the_desk_last(self):
        db = bucket()
        out = engine(db).lambda_handler({}, None)
        self.assertEqual(db.writes[-2], "data/fails-to-deliver.json")
        self.assertEqual(db.writes[-1], "data/fails-to-deliver/_state.json")
        self.assertIn("data/fails-to-deliver/table.json", db.writes)
        desk = json.loads(db.objects["data/fails-to-deliver.json"])
        self.assertEqual((desk["engine"], desk["as_of"], desk["previous_date"], len(desk["dates"])), ("justhodl-fails-to-deliver", "2026-11-03", "2026-11-02", len(DATES)))
        self.assertEqual(desk["headline"]["securities"], 4)
        self.assertEqual(desk["source"]["archives"], ["2026-10b"])
        self.assertEqual((desk["source"]["observations_without_a_symbol"], desk["source"]["symbols_under_several_records"]), (1, 1))
        self.assertEqual(desk["warehouse"]["volume_sessions"], ["2026-10-30", "2026-11-02", "2026-11-03"])      # up to the latest settlement date, not past it
        stnd = next(r for r in desk["boards"]["largest_stocks_usd"] if r["s"] == "STND")
        self.assertEqual((stnd["n"], stnd["k"], stnd["so"], stnd["adv"], stnd["dov"]), ("Standing Company", "Stock", 2000000, 40000, 2.075))
        fund = desk["boards"]["largest_funds_usd"][0]
        self.assertEqual(fund["k"], "Fund")
        self.assertNotIn("so", fund)                                       # a share count of zero is no share count
        self.assertEqual(desk["table"], {"key": "data/fails-to-deliver/table.json", "rows": 5, "cols": list(B.COLS)})
        self.assertIs(desk["calls_eligible"], False)
        self.assertEqual(len(desk["notes"]), 7)          # the borrow note came with engine 1.4.0
        self.assertEqual((desk["source"]["prices_set_aside"], desk["source"]["prices_set_aside_list"], desk["totals"]["off_scale"]), (0, [], {"usd": [], "shares": []}))
        wh = desk["warehouse"]
        self.assertEqual((wh["share_counts_through"], wh["split_months_read"], wh["counts_taken_back_before_a_split"], wh["missing"]), ("2026-11-20", ["2026-10", "2026-11"], 1, []))
        table = json.loads(db.objects["data/fails-to-deliver/table.json"])
        stnd = dict(zip(table["cols"], next(x for x in table["rows"] if x[0] == "STND")))
        self.assertEqual((stnd["so"], stnd["pso"]), (2_000_000, 4.15))               # 83,000 against the count on the date, not the 200,000 after the split
        self.assertEqual(desk["rules"]["classes"], list(B.CLASSES))
        table = json.loads(db.objects["data/fails-to-deliver/table.json"])
        self.assertEqual(len(table["rows"]), 5)
        hist = json.loads(db.objects["data/fails-to-deliver/h/%s.json" % B.bucket_of("STND")])
        self.assertEqual(hist["symbols"]["STND"]["sh"][-1], 83000)
        self.assertEqual(out["history_written"], out["history_files"])
        text = b"".join(v for k, v in db.objects.items() if k.startswith("data/fails-to-deliver")).decode()
        self.assertNotIn("000000001", text)                                # the reported CUSIPs stay with their keeper
        self.assertNotIn("cusip", text.lower().replace("cusips stay", ""))

    def test_a_second_run_with_nothing_new_rewrites_the_desk_and_no_history_file(self):
        db = bucket()
        L = engine(db)
        L.lambda_handler({}, None)
        db.writes.clear()
        out = L.lambda_handler({}, None)
        self.assertEqual(out["history_written"], 0)
        self.assertEqual(db.writes, ["data/fails-to-deliver/table.json", "data/fails-to-deliver.json", "data/fails-to-deliver/_state.json"])

    def test_without_the_warehouse_documents_the_desk_still_publishes_and_names_what_is_missing(self):
        db = bucket(with_warehouse=False)
        out = engine(db).lambda_handler({}, None)
        self.assertEqual(len(out["missing"]), 2)                           # the list and the share counts; volume simply finds no session
        desk = json.loads(db.objects["data/fails-to-deliver.json"])
        self.assertEqual(desk["warehouse"]["classes"], 0)
        self.assertEqual(desk["boards"]["largest_of_shares_out"], [])
        self.assertEqual(desk["headline"]["securities"], 4)

    def test_records_that_do_not_add_up_to_the_summary_publish_nothing(self):
        for kw in ({"cusips": 7}, {"rows": 3}):
            db = bucket(**kw)
            with self.assertRaises(ValueError):
                engine(db).lambda_handler({}, None)
            self.assertEqual(db.writes, [])

    def test_a_summary_of_another_contract_or_a_record_file_elsewhere_is_refused(self):
        db = bucket()
        doc = json.loads(db.objects["data/squeeze-fuel.json"])
        doc["contract"] = "something-else"
        db.objects["data/squeeze-fuel.json"] = json.dumps(doc).encode()
        with self.assertRaises(ValueError):
            engine(db).lambda_handler({}, None)
        db = bucket()
        doc = json.loads(db.objects["data/squeeze-fuel.json"])
        doc["record_shards"]["00"]["key"] = "private/other.json"
        db.objects["data/squeeze-fuel.json"] = json.dumps(doc).encode()
        with self.assertRaises(ValueError):
            engine(db).lambda_handler({}, None)
        self.assertEqual(db.writes, [])


sys.path.insert(0, HERE)
from test_dealers import DealerHandler, DealerHistory, DealerMeasures  # noqa: E402,F401  (the Treasury and primary-dealer layer)
from test_history import HistoryHandler, HistoryMeasures, HistoryOnTheRealRecord  # noqa: E402,F401  (stocks and funds since 2004)
if __name__ == "__main__":
    sys.modules.setdefault("run_tests", sys.modules["__main__"])
from test_borrow import Handler as BorrowHandler, Layer as BorrowLayer  # noqa: E402,F401  (the borrow reading on the boards, engine 1.4.0)

if __name__ == "__main__":
    unittest.main(verbosity=1)
# 2026-12-07: deployed as 1.4.0 with the borrow reading on the boards (aws/shared/borrow_read.py); dry run ops 7295.
