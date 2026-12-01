"""justhodl-cot-extremes-scanner offline tests: the warehouse reader, the arithmetic, the market table, the desk's
documents and whole runs against a made-up warehouse. No network, no AWS. Every position and price here is made up.

Run: python3 aws/lambdas/justhodl-cot-extremes-scanner/tests/run_tests.py
"""
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import math
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.puts.append(Key)


FAKE = FakeS3()
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))
if "botocore.config" not in sys.modules:
    sys.modules["botocore"] = types.ModuleType("botocore")
    sys.modules["botocore.config"] = types.SimpleNamespace(Config=lambda **k: None)

import cot_calendar as C          # noqa: E402
import cot_data                    # noqa: E402
import cot_desk as D               # noqa: E402
import cot_markets as K            # noqa: E402
import cot_math as M               # noqa: E402
import cot_warehouse as W          # noqa: E402
import lambda_function as L        # noqa: E402

L.s3 = FAKE
TODAY = datetime.now(timezone.utc).date()
LAST = TODAY - timedelta(days=(TODAY.weekday() - 1) % 7)           # the latest Tuesday
if (TODAY - LAST).days < 3:
    LAST -= timedelta(days=7)
WEEKS = 330


# ------------------------------------------------------------------------------------------ a made-up warehouse
def wave(i, n, amp, phase=0.0, drift=0.0):
    return int(amp * math.sin((i + phase) / 9.0) + drift * (i - n / 2.0))


def report_rows(report, code, name, n=WEEKS, phase=0.0, last=LAST, group="G", subgroup="", units="(UNITS)"):
    """Weekly rows for one market in one report, oldest first, with every column the desk reads."""
    out = []
    for i in range(n):
        day = last - timedelta(weeks=n - 1 - i)
        row = {"id": "%s%s%s" % (day.strftime("%y%m%d"), code, report[0].upper()), "report_date_as_yyyy_mm_dd": day.isoformat() + "T00:00:00.000",
               "cftc_contract_market_code": code, "market_and_exchange_names": name + " - EXCHANGE", "contract_market_name": name,
               "cftc_market_code": "CME", "contract_units": units, "commodity_name": name, "commodity_subgroup_name": subgroup,
               "commodity_group_name": group, "open_interest_all": 100000 + 40 * i, "traders_tot_all": 300 + i % 7,
               "conc_net_le_4_tdr_long_all": "%.1f" % (10 + i % 5), "conc_net_le_4_tdr_short_all": "%.1f" % (20 + i % 3),
               "conc_net_le_8_tdr_long_all": "18.5", "conc_net_le_8_tdr_short_all": "30.5", "conc_gross_le_4_tdr_long": "12.0",
               "conc_gross_le_4_tdr_short": "22.0", "conc_gross_le_8_tdr_long": "20.0", "conc_gross_le_8_tdr_short": "33.0"}
        for k, (key, (_, long_c, short_c, spread_c, tl, ts)) in enumerate(K.GROUPS[report].items()):
            row[long_c] = 20000 + wave(i, n, 6000, phase + 11 * k)
            row[short_c] = 18000 - wave(i, n, 5000, phase + 11 * k)
            if spread_c:
                row[spread_c] = 1000 + i
            if tl:
                row[tl], row[ts] = 40 + k, 30 + k
        out.append(row)
    return out


def year_files(report, rows):
    cols = ["id", "market_and_exchange_names", "report_date_as_yyyy_mm_dd", "contract_market_name", "cftc_contract_market_code", "cftc_market_code",
            "commodity_name", "open_interest_all"] + [c for c in K.columns_of(report) if c != "open_interest_all"] + ["contract_units", "commodity_subgroup_name", "commodity_group_name"]
    by_year = {}
    for row in sorted(rows, key=lambda r: (r["report_date_as_yyyy_mm_dd"], r["id"])):
        by_year.setdefault(int(row["report_date_as_yyyy_mm_dd"][:4]), []).append(row)
    files = {}
    for year, rs in by_year.items():
        buf = io.StringIO()
        w = csv.writer(buf, quoting=csv.QUOTE_ALL)
        w.writerow(cols)
        for r in rs:
            w.writerow([r.get(c, "") for c in cols])
        files[year] = gzip.compress(buf.getvalue().encode(), mtime=0)
    return files


def price_doc(n_days=2600, start=100.0, step=0.0004, kind="fmp"):
    rows = []
    for k in range(n_days):
        day = TODAY - timedelta(days=n_days - 1 - k)
        if day.weekday() >= 5:
            continue
        close = start * (1 + step) ** k * (1 + 0.03 * math.sin(k / 23.0))
        rows.append([day.isoformat(), close, close, close, close, 1000] if kind == "coin" else {"date": day.isoformat(), "close": close})
    return {"rows": rows} if kind == "coin" else list(reversed(rows))


MARKETS = [("13874A", "E-MINI S&P 500", "tff", "($50 X S&P 500 INDEX)"), ("088691", "GOLD", "disagg", "(CONTRACTS OF 100 TROY OUNCES)"),
           ("098662", "USD INDEX", "tff", "(U.S. DOLLAR INDEX X $1000)"), ("0643DF", "PJM WESTERN HUB RT PEAK MINI", "disagg", "(1 MW per peak hour)")]
MARKETS += [(K.TICKER_CODE[t], K.CORE[K.TICKER_CODE[t]]["name"].upper(), "tff", "(CONTRACTS OF X)") for t in K.DOLLAR_BET]


def stock(s3, last=LAST, weeks=WEEKS, drop=()):
    """Fill a fake S3 with a bank (manifest + year files) and prices."""
    s3.store.clear()
    s3.puts.clear()
    manifest = {"schema": "cftc-history.v1", "version": "2.0.0", "generated_at": "x", "phase": "STEADY", "newest_report": last.isoformat(), "years_missing": 0, "reports": {}}
    for report in W.REPORTS:
        rows = []
        for n, (code, name, detail, units) in enumerate(MARKETS):
            if code in drop:
                continue
            if report == "legacy" or report == detail:
                sub = "ELECTRICITY AND SOURCES" if code == "0643DF" else ""
                rows += report_rows(report, code, name, n=weeks, phase=5.0 * n, last=last, subgroup=sub, units=units)
        files = year_files(report, rows)
        years = {}
        for year, blob in files.items():
            key = "%s%s/%d.csv.gz" % (W.ROOT, report, year)
            s3.store[key] = blob
            years[str(year)] = {"key": key}
        manifest["reports"][report] = {"years": years, "first_report": min(r["report_date_as_yyyy_mm_dd"][:10] for r in rows), "years_missing": []}
    s3.store[W.MANIFEST_KEY] = json.dumps(manifest).encode()
    for code, m in K.CORE.items():
        if m["px"]:
            kind, sym = m["px"][0], m["px"][1]
            key = (W.COIN_ROOT + sym + ".json.gz") if kind == "coin" else (W.FMP_ROOT + sym + ".json.gz")
            s3.store[key] = gzip.compress(json.dumps(price_doc(kind=kind, start=150.0 if "inv" in m["px"] else 100.0)).encode())
    s3.puts.clear()


TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


# ------------------------------------------------------------------------------------------------- the reader
@test
def a_blank_cell_is_never_a_zero_and_a_broken_one_is_never_a_number():
    assert W.number("") is None and W.number("  ") is None and W.number(None) is None and W.number("abc") is None
    assert W.number("0") == 0 and W.number("1122337") == 1122337 and W.number("-5") == -5 and W.number("12.0") == 12
    assert W.number("12.5") is None and W.number("12.5", True) == 12.5 and W.number("nan", True) is None and W.number("inf", True) is None


@test
def the_panel_keeps_this_weeks_markets_whole_and_drops_a_week_that_comes_twice():
    stock(FAKE)
    panel = W.load_panel(FAKE, "b", log=lambda *_: None)
    legacy = panel["reports"]["legacy"]
    assert legacy["newest"] == LAST.isoformat() and set(legacy["markets"]) == {m[0] for m in MARKETS}
    es = legacy["markets"]["13874A"]
    assert len(es["dates"]) == WEEKS and es["dates"] == sorted(es["dates"]) and es["repeats"] == 0
    assert es["cols"]["conc_net_le_4_tdr_long_all"][-1] == 10 + (WEEKS - 1) % 5 and es["meta"]["contract_units"] == "($50 X S&P 500 INDEX)"
    assert "13874A" in panel["reports"]["tff"]["markets"] and "13874A" not in panel["reports"]["disagg"]["markets"]
    header, rows = W.rows_of(FAKE.store["%slegacy/%d.csv.gz" % (W.ROOT, LAST.year)])
    markets = {}
    W.add_rows(markets, header, rows + rows[-3:], "legacy", None)
    assert sum(m["repeats"] for m in markets.values()) == 3 and len(markets["13874A"]["dates"]) == len(set(markets["13874A"]["dates"]))


@test
def a_market_gone_from_this_weeks_report_is_kept_only_when_asked_for_by_name():
    stock(FAKE)
    header, rows = W.rows_of(FAKE.store["%slegacy/%d.csv.gz" % (W.ROOT, LAST.year)])
    i_date, i_code = header.index("report_date_as_yyyy_mm_dd"), header.index("cftc_contract_market_code")
    cut = [r for r in rows if not (r[i_code] == "088691" and r[i_date][:10] == LAST.isoformat())]
    buf = io.StringIO()
    csv.writer(buf, quoting=csv.QUOTE_ALL).writerows([header] + cut)
    FAKE.store["%slegacy/%d.csv.gz" % (W.ROOT, LAST.year)] = gzip.compress(buf.getvalue().encode())
    assert "088691" not in W.load_panel(FAKE, "b", log=lambda *_: None)["reports"]["legacy"]["markets"]
    kept = W.load_panel(FAKE, "b", extra={"legacy": {"088691"}}, log=lambda *_: None)["reports"]["legacy"]["markets"]["088691"]
    assert kept["dates"][-1] == (LAST - timedelta(weeks=1)).isoformat()


@test
def records_read_as_the_cftc_names_them_newest_first_and_only_after_the_day_asked():
    stock(FAKE)
    panel = W.load_panel(FAKE, "b", log=lambda *_: None)
    since = (LAST - timedelta(weeks=10)).isoformat()
    recs = W.records(panel, "tff", "13874A", cot_data.FIELDS["tff"], since)
    assert len(recs) == 10 and recs[0]["report_date_as_yyyy_mm_dd"] == LAST.isoformat() + "T00:00:00.000"
    assert set(recs[0]) == {"cftc_contract_market_code", "report_date_as_yyyy_mm_dd", "open_interest_all", *cot_data.FIELDS["tff"]}
    history = cot_data.parse_rows(recs, "tff", "13874A", TODAY)
    assert len(history) == 10 and history[-1]["date"] == LAST.isoformat() and history[-1]["status"] == "VALID"
    assert W.records(panel, "disagg", "13874A", cot_data.FIELDS["disagg"]) == []


@test
def a_missing_manifest_or_an_empty_report_is_unavailable_never_a_partial_panel():
    stock(FAKE)
    del FAKE.store[W.MANIFEST_KEY]
    for _ in range(2):
        try:
            W.load_panel(FAKE, "b", log=lambda *_: None)
        except W.Unavailable as exc:
            assert str(exc).startswith("BANK_")
        else:
            raise AssertionError("a bank that cannot be read was read")
        FAKE.store[W.MANIFEST_KEY] = json.dumps({"schema": "cftc-history.v1", "reports": {"legacy": {"years": {}}}}).encode()


@test
def prices_are_read_ascending_turned_over_when_quoted_the_other_way_and_never_a_bad_close():
    doc = [{"date": "2026-01-05", "close": 2.0}, {"date": "2026-01-02", "close": 4.0}, {"date": "2026-01-06", "close": 0}, {"date": "2026-01-07", "close": -3},
           {"date": "2026-01-08", "close": None}, {"date": "bad", "close": 5}, {"date": "2026-01-05", "close": 9.0}]
    ords, closes = W.price_series(doc, "fmp")
    assert closes == [4.0, 2.0] and ords == sorted(ords)
    assert W.price_series(doc, "fmp", invert=True)[1] == [0.25, 0.5]
    assert W.price_series({"rows": [["2026-01-02", 1, 2, 0.5, 1.5, 9]]}, "coin")[1] == [1.5]
    day = date(2026, 1, 5).toordinal()
    assert W.close_on(ords, closes, day) == 2.0 and W.close_on(ords, closes, day - 1) == 4.0 and W.close_on(ords, closes, day - 9) is None
    assert W.close_on(ords, closes, day + 11) is None and W.close_after(ords, closes, day - 3) == (day, 2.0) and W.close_after(ords, closes, day) is None


# ------------------------------------------------------------------------------------------------- the arithmetic
@test
def the_rank_is_v2s_midrank_and_needs_its_window():
    for prior, value in (([1, 2, 3, 4], 3), ([1, 1, 1], 1), ([5.5, 2.25], 9), ([0.1], -4)):
        assert M.midrank(prior, value) == cot_data.percentile_rank(prior, value)
    ords = [1000 + 7 * i for i in range(200)]
    values = [float(i % 37) for i in range(200)]
    ranks = M.ranks(ords, values)
    assert ranks["1y"] == M.midrank(values[-53:-1], values[-1]) and ranks["3y"] == M.midrank(values[-157:-1], values[-1])
    assert ranks["5y"] is None and ranks["10y"] is None and ranks["all"] == M.midrank(values[:-1], values[-1])   # 200 weeks do not span five years
    assert M.ranks(ords[:20], values[:20]) == {k: None for k, _ in M.WINDOWS}                                   # 19 earlier weeks: too few
    gap = values[:]
    gap[-1] = None
    assert M.ranks(ords, gap) == {k: None for k, _ in M.WINDOWS}


@test
def a_change_is_by_the_calendar_and_survives_a_report_dated_a_day_off():
    ords = [7 * i for i in range(30)]
    values = list(range(30))
    assert M.change(ords, values, -1, 7) == 1 and M.change(ords, values, -1, 28) == 4 and M.change(ords, values, -1, 91) == 13
    shifted = ords[:-2] + [ords[-2] - 1, ords[-1]]                 # last week's report dated the Monday
    assert M.change(shifted, values, -1, 7) == 1
    holes = ords[:20] + ords[26:]
    assert M.change(holes, values[:20] + values[26:], len(holes) - 1, 28) is None    # nothing near four weeks back: no figure
    assert M.change(ords, values[:-1] + [None], -1, 7) is None


@test
def streaks_and_flips():
    ords = [7 * i for i in range(12)]
    assert M.streak(ords, [5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5, 6]) == 6
    assert M.streak(ords, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 8, 7]) == -2
    assert M.streak(ords, [1] * 12) == 0
    flip = M.last_flip(ords, [3, 2, 1, -1, -2, -3, -1, 2, 4, 5, 6, 7])
    assert flip == {"weeks": 4, "now": False, "to": "long", "date_index": 7}
    now = M.last_flip(ords, [3, 2, 1, 1, 2, 3, 1, 2, 4, 5, 6, -7])
    assert now["now"] is True and now["to"] == "short" and now["weeks"] == 0
    assert M.last_flip(ords, [1] * 12) is None
    assert M.last_flip(ords, [3, 2, 1, 0, None, -3, -1, -2, -4, -5, -6, -7])["date_index"] == 5


@test
def a_weeks_rank_through_history_never_sees_a_later_week():
    ords = [7 * i for i in range(300)]
    values = [math.sin(i / 7.0) + i * 0.001 for i in range(300)]
    first = M.rolling_rank(ords, values)
    assert first[:78] == [None] * 78 and first[78] is not None
    changed = values[:200] + [v * 50 for v in values[200:]]
    assert M.rolling_rank(ords, changed)[:200] == first[:200]
    assert first[250] == M.midrank(values[250 - 156:250], values[250])


@test
def what_followed_is_counted_from_the_first_close_after_publication_one_case_per_run_of_extreme_weeks():
    n = 400
    ords = [7000 + 7 * i for i in range(n)]
    values = [math.sin(i / 11.0) for i in range(n)]
    p_ords = list(range(7000, 7000 + 7 * n + 400))
    p_closes = [100.0 + 0.05 * k for k in range(len(p_ords))]
    study = M.what_followed(ords, values, p_ords, p_closes)
    assert study["weeks_ranked"] == n - 78 and study["first_week_index"] == 78
    assert study["high"]["weeks"] > study["high"]["episodes"] >= 3 and study["low"]["episodes"] >= 3
    one = study["high"]["list"][0]
    entry_day = ords[one["i"]] + 3 + 1                                     # the day after the publication day
    entry = p_closes[p_ords.index(entry_day)]
    assert one["fwd"]["13"] == round(100 * (p_closes[p_ords.index(entry_day + 91)] / entry - 1), 2)
    gaps = [ords[b["i"]] - ords[a["i"]] for a, b in zip(study["high"]["list"], study["high"]["list"][1:])]
    assert all(g >= 91 for g in gaps)
    assert study["base"]["13"]["n"] > 250 and study["base"]["13"]["up"] == study["base"]["13"]["n"]           # the made-up price only rises
    late = M.what_followed(ords, values, p_ords[:len(p_ords) - 500], p_closes[:len(p_closes) - 500])
    assert all("26" not in e["fwd"] for e in late["high"]["list"] if ords[e["i"]] + 4 + 182 > p_ords[len(p_ords) - 501])
    assert M.what_followed(ords[:150], values[:150], p_ords, p_closes) is None                              # too short a record to say anything
    assert all("jump" not in e for side in ("high", "low") for e in study[side]["list"]) and "jump" not in study["base"]["13"]


@test
def a_window_that_holds_a_roll_or_a_dislocation_is_counted_and_marked():
    n = 400
    ords = [7000 + 7 * i for i in range(n)]
    values = [math.sin(i / 11.0) for i in range(n)]
    p_ords = list(range(7000, 7000 + 7 * n + 400))
    p_closes = [100.0 + 0.05 * k for k in range(len(p_ords))]
    plain = M.what_followed(ords, values, p_ords, p_closes)
    first = plain["high"]["list"][0]
    day = ords[first["i"]] + 3 + 1 + 40                                    # forty days into the first high episode: inside 13 and 26 weeks, after 4
    k = p_ords.index(day)
    p_closes = p_closes[:k] + [c * 0.6 for c in p_closes[k:]]              # the price gaps down 40% in a day, as a roll in steep backwardation can
    assert M.jump_days(p_ords, p_closes) == [day]
    study = M.what_followed(ords, values, p_ords, p_closes)
    one = study["high"]["list"][0]
    assert one["i"] == first["i"] and one["jump"] == ["13", "26"] and one["fwd"]["4"] == first["fwd"]["4"] and one["fwd"]["13"] < -30
    assert study["high"]["after"]["13"]["jump"] >= 1 and "jump" not in study["high"]["after"]["4"]
    assert study["high"]["after"]["13"]["n"] == plain["high"]["after"]["13"]["n"]                           # marked, never dropped
    dates = ["d%d" % i for i in range(n)]
    assert D.full_study(study, dates)["high"]["list"][0]["jump"] == ["13", "26"] and "jump" not in D.full_study(plain, dates)["high"]["list"][0]
    # a cash index, a currency or a coin has no roll: a large day in it is the market itself, and nothing is marked
    unmarked = M.what_followed(ords, values, p_ords, p_closes, mark_jumps=False)
    assert all("jump" not in e for e in unmarked["high"]["list"]) and "jump" not in unmarked["high"]["after"]["13"]
    assert unmarked["high"]["list"][0]["fwd"] == one["fwd"]


@test
def the_cftcs_calendar_moves_a_report_past_a_federal_holiday_and_a_report_is_current_until_the_next_is_due():
    assert C.release(date(2026, 11, 17)) == (date(2026, 11, 20), [])
    assert C.next_report(date(2026, 11, 17)) == {"positions_of": date(2026, 11, 24), "due": date(2026, 11, 30), "moved_by": ["Thanksgiving Day"]}
    assert C.current_limit_days(date(2026, 11, 17)) == 13 and C.current_limit_days(date(2026, 11, 24)) == 10
    assert C.release(date(2026, 12, 22)) == (date(2026, 12, 28), ["Christmas Day"])
    assert C.release(date(2026, 12, 29)) == (date(2027, 1, 4), ["New Year's Day"])
    assert C.next_positions(date(2023, 6, 27)) == date(2023, 7, 3)                         # the Tuesday was the Fourth of July: positions are Monday's
    assert C.release(date(2023, 7, 3)) == (date(2023, 7, 10), ["Independence Day"]) and C.next_positions(date(2023, 7, 3)) == date(2023, 7, 11)
    assert C.release(date(2025, 6, 17)) == (date(2025, 6, 23), ["Juneteenth"])
    assert C.release(date(2026, 1, 20)) == (date(2026, 1, 23), [])                         # a Monday holiday is before the positions day
    assert C.federal_holidays(2027)[date(2027, 12, 31)] == "New Year's Day"                # 1 January 2028 is a Saturday
    assert len(C.federal_holidays(2026)) == 11 and C.federal_holidays(2020).get(date(2020, 6, 19)) is None
    spans = [C.current_limit_days(date(2016, 1, 5) + timedelta(weeks=k)) for k in range(600)]
    assert min(spans) == 10 and max(spans) <= 14 and spans.count(10) > 480

    def row(report, today):
        history = [{"date": (report - timedelta(weeks=40 - i)).isoformat(), "ratio": i / 100.0, "spec_net": i, "open_int": 100, "status": "VALID"} for i in range(41)]
        return cot_data.summarize("ES", {"name": "S&P 500", "category": "equity_index"}, {"history": history, "report_type": "tff", "refresh_status": "FETCHED"}, today)
    held = row(date(2026, 11, 17), date(2026, 11, 29))                                     # twelve days old in Thanksgiving week: still the newest report there is
    assert held["status"] == "ok" and held["percentile"] == 100.0 and held["next_report_due"] == "2026-11-30" and held["current_for_days"] == 13
    assert row(date(2026, 11, 17), date(2026, 11, 30))["status"] == "ok" and row(date(2026, 11, 17), date(2026, 12, 1))["status"] == "stale_report"
    assert row(date(2026, 10, 6), date(2026, 10, 16))["status"] == "ok" and row(date(2026, 10, 6), date(2026, 10, 17))["status"] == "stale_report"   # an ordinary week: ten days, as before


@test
def a_price_says_what_it_is_and_a_stand_in_is_named_and_never_priced_into_dollars():
    by = {m["t"]: m for m in K.CORE.values()}
    assert all(m["px"] for m in K.CORE.values()), [m["t"] for m in K.CORE.values() if not m["px"]]
    assert [by[t]["kind"] for t in ("ES", "6E", "CL", "BTC", "MFS", "EMD", "NIY")] == ["index", "spot", "future", "coin", "fund", "index", "index"]
    stand = sorted(t for t, m in by.items() if m["stand"])
    assert stand == ["MFS", "MME", "SR1", "SR3", "TN", "UB", "ZW"]
    assert all(by[t]["size"] is None and by[t]["pxname"] and len(by[t]["stand"]) > 40 for t in stand)
    assert by["EMD"]["size"] == 100 and by["EMD"]["px"] == ("fmp", "^MID") and by["NIY"]["size"] is None       # yen: no dollar figure without the exchange rate
    assert by["UB"]["face"] == 100000 and by["SR3"]["face"] == 1000000                                         # rates are dollars by face value, price or no price
    try:
        K._m("X", "x", "eq", ("fmp", "EFA"), 50, stand="a stand-in")
    except AssertionError:
        pass
    else:
        raise AssertionError("a stand-in price was given a contract size")
    ords = list(range(7000, 7400))
    px = {"sym": "EFA", "label": "a fund", "inv": False, "what": "fund", "stand": "stands in", "ords": ords, "closes": [50.0 + 0.01 * k for k in range(400)]}
    block, at = D.price_block(px, [7350, 7357, 7364], 2, [100, 110, 120])
    assert block["what"] == "fund" and block["stand"] == "stands in" and at == px["closes"][364]


@test
def price_beside_open_interest_reads_as_the_textbook_has_it():
    assert M.oi_price_regime(0.02, 500) == "new buying" and M.oi_price_regime(0.02, -500) == "short covering"
    assert M.oi_price_regime(-0.02, 500) == "new selling" and M.oi_price_regime(-0.02, -500) == "long liquidation"
    assert M.oi_price_regime(None, 5) is None and M.oi_price_regime(0.01, 0) is None


# ------------------------------------------------------------------------------------------------- the market table
@test
def every_leader_has_one_ticker_a_class_and_columns_the_reports_carry():
    tickers = [m["t"] for m in K.CORE.values()]
    assert len(tickers) == len(set(tickers)) and all(m["cls"] in K.CLASS_LABEL for m in K.CORE.values())
    for code, m in K.CORE.items():
        assert not (m["size"] and m["face"]) and (not m["px"] or m["pxname"]) and (not m["size"] or m["px"]), code
    for t in K.DOLLAR_BET + ("DX",):
        assert K.CORE[K.TICKER_CODE[t]]["size"] and K.CORE[K.TICKER_CODE[t]]["px"]
    for report, groups in K.GROUPS.items():
        assert len(set(K.columns_of(report))) == len(K.columns_of(report))
    assert K.role_group("spec", "tff") == ("legacy", "nc") and K.role_group("fast", "tff") == ("tff", "lf") and K.role_group("fast", "disagg") == ("disagg", "mm")
    assert K.role_group("real", "disagg") is None and K.role_group("prod", "tff") is None and K.role_group("fast", None) is None
    assert K.safe_code("13874+") == "13874_" and K.safe_code("0643DF") == "0643DF"


@test
def a_contract_size_is_checked_against_the_cftcs_own_words():
    assert K.units_agree("50", "($50 X S&P 500 INDEX)") and K.units_agree("12,500,000", "(CONTRACTS OF JPY 12,500,000)")
    assert K.units_agree("0.10", "(Bitcoin X $0.10)") and K.units_agree("0.1", "(0.1 Index Points)") and K.units_agree("1000", "($1000 X INDEX)")
    assert not K.units_agree("50", "($500 X INDEX)") and not K.units_agree("5,000", "(CONTRACTS OF 50,000 POUNDS)") and K.units_agree(None, "x") is None


@test
def a_market_is_classed_by_name_first_then_the_cftcs_group_then_its_wording():
    assert K.class_of("13874A", "", "E-MINI S&P 500", "CME") == "eq" and K.class_of("1170E1", "OTHER FINANCIAL INSTRUMENTS", "VIX FUTURES", "E") == "vol"
    assert K.class_of("0643DF", "ELECTRICITY AND SOURCES", "PJM", "IFED") == "power" and K.class_of("x", "Interest Rates - U.S. Treasury", "n", "CBT") == "ust"
    assert K.class_of("13874U", "", "MICRO E-MINI S&P 500 INDEX", "CME") == "eq" and K.class_of("180LMB", "", "ZCASH PERP STYLE", "FREX") == "crypto"
    assert K.class_of("221602", "OTHER FINANCIAL INSTRUMENTS", "BBG COMMODITY", "CBT") == "other"


# ------------------------------------------------------------------------------------------------- the desk
def built():
    stock(FAKE)
    panel = W.load_panel(FAKE, "b", log=lambda *_: None)
    prices = W.load_prices(FAKE, "b", log=lambda *_: None)
    desk, docs = D.build(panel, prices, TODAY, log=lambda *_: None)
    return panel, prices, desk, docs


@test
def the_desk_lists_every_market_leaders_and_largest_first_with_each_groups_reading():
    panel, prices, desk, docs = built()
    rows = desk["markets"]
    assert desk["report_date"] == LAST.isoformat() and len(rows) == len(MARKETS) == len(docs)
    order = [k for k, _ in K.CLASSES]
    assert [order.index(m["cls"]) for m in rows] == sorted(order.index(m["cls"]) for m in rows)
    assert rows[0]["t"] == "ES" and rows[-1]["code"] == "0643DF" and rows[-1]["core"] is False and rows[-1]["cls"] == "power"
    es = rows[0]
    legacy = panel["reports"]["legacy"]["markets"]["13874A"]["cols"]
    nc = es["g"]["nc"]
    want = legacy["noncomm_positions_long_all"][-1] - legacy["noncomm_positions_short_all"][-1]
    assert nc["net"] == want and nc["pct"] == round(100.0 * want / legacy["open_interest_all"][-1], 2)
    assert nc["d1"] == want - (legacy["noncomm_positions_long_all"][-2] - legacy["noncomm_positions_short_all"][-2])
    assert set(es["g"]) == {"nc", "cm", "nr", "dl", "am", "lf", "or"} and set(rows[-1]["g"]) == {"nc", "cm", "nr", "pm", "sw", "mm", "or"}
    assert nc["p"]["3y"] is not None and nc["p"]["5y"] is not None and nc["p"]["10y"] is None and nc["lo3y"] <= nc["pct"] <= nc["hi3y"]
    assert es["usd"]["basis"] == "price on the report date" and es["usd"]["each"] == round(50 * W.close_on(prices["13874A"]["ords"], prices["13874A"]["closes"], LAST.toordinal()))
    assert nc["usd"] == round(want * 50 * W.close_on(prices["13874A"]["ords"], prices["13874A"]["closes"], LAST.toordinal()))
    assert len(es["spark"]["spec"]) == 52 and len(es["spark"]["fast"]) == 52 and es["px"]["sym"] == "^GSPC" and es["px"]["regime_1w"] in ("new buying", "short covering", "new selling", "long liquidation")
    assert rows[-1]["px"] is None and rows[-1]["usd"] is None and rows[-1]["study"] is None and rows[-1]["g"]["nc"]["usd"] is None
    assert es["study"]["spec"]["weeks"] in (WEEKS - 78, WEEKS - 79) and "list" not in es["study"]["spec"]["high"]      # the newest week has no close after its publication day until one is banked
    assert desk["summary"]["leaders"] == len(MARKETS) - 1 and desk["summary"]["markets"] == len(MARKETS)
    assert [c["key"] for c in desk["classes"]] == [k for k in order if any(m["cls"] == k for m in rows)]


@test
def a_markets_own_document_holds_its_whole_history_and_no_clock():
    panel, prices, desk, docs = built()
    doc = docs["13874A"]
    assert doc["schema"] == "cot-market.v1" and len(doc["legacy"]["dates"]) == WEEKS and doc["detail"]["report"] == "tff" and len(doc["detail"]["dates"]) == WEEKS
    assert set(doc["legacy"]["g"]) == {"nc", "cm", "nr"} and len(doc["legacy"]["g"]["nc"]["l"]) == WEEKS and len(doc["px"]["weekly"]) == WEEKS
    episodes = doc["study"]["spec"]["high"]["list"] + doc["study"]["spec"]["low"]["list"]
    assert episodes and all(set(e) == {"date", "rank", "fwd"} for e in episodes)
    assert "generated_at" not in json.dumps(doc) and json.dumps(doc, allow_nan=False)
    again = D.build(panel, prices, TODAY + timedelta(days=1), log=lambda *_: None)[1]["13874A"]
    assert json.dumps(again, sort_keys=True) == json.dumps(doc, sort_keys=True)           # the same report read a day later is the same document


@test
def the_dollar_bet_adds_the_currencies_turned_over_and_the_dollar_index_as_it_stands():
    panel, prices, desk, docs = built()
    bet = desk["dollar"]
    assert bet["available"] and bet["legs"] == list(K.DOLLAR_BET) + ["DX"] and bet["dates"][-1] == LAST.isoformat()
    now = bet["spec_now"]
    total = 0.0
    for leg in now["by"]:
        code = K.TICKER_CODE[leg["t"]]
        cols = panel["reports"]["legacy"]["markets"][code]["cols"]
        net = cols["noncomm_positions_long_all"][-1] - cols["noncomm_positions_short_all"][-1]
        usd = net * K.CORE[code]["size"] * W.close_on(prices[code]["ords"], prices[code]["closes"], LAST.toordinal())
        assert leg["net"] == net and leg["usd"] == round(usd)
        total += usd if leg["t"] == "DX" else -usd
    assert now["usd"] == round(total) and bet["spec"][-1] == round(total / 1e9, 3) and bet["fast_now"]["date"] == LAST.isoformat()
    panel["reports"]["legacy"]["markets"].pop(K.TICKER_CODE["6E"])
    assert D.dollar_bet(panel, prices)["available"] is False


@test
def a_detailed_report_a_week_behind_is_left_out_and_said_so_never_mixed_in():
    stock(FAKE)
    panel = W.load_panel(FAKE, "b", log=lambda *_: None)
    tff = panel["reports"]["tff"]["markets"]["13874A"]
    for name in ("dates", "ords"):
        tff[name] = tff[name][:-1]
    tff["cols"] = {c: v[:-1] for c, v in tff["cols"].items()}
    desk, docs = D.build(panel, W.load_prices(FAKE, "b", log=lambda *_: None), TODAY, log=lambda *_: None)
    es = next(m for m in desk["markets"] if m["t"] == "ES")
    assert set(es["g"]) == {"nc", "cm", "nr"} and es["detail_as_of"] == (LAST - timedelta(weeks=1)).isoformat() and "fast" not in es["spark"]
    assert docs["13874A"]["detail"] is None


# ------------------------------------------------------------------------------------------------- whole runs
def run(event=None, universe=("ES", "GC", "6E")):
    L.load_universe = lambda: ({k: dict(L.COT_CONTRACTS[k]) for k in universe}, "LOADED")
    sent = []
    L.send_telegram = lambda text: sent.append(text) or True
    out = L.lambda_handler(event or {}, None)
    return json.loads(out["body"]), sent


@test
def a_dry_run_computes_everything_and_writes_and_sends_nothing():
    stock(FAKE)
    body, sent = run({"dry_run": True})
    assert FAKE.puts == [] and sent == [] and body["desk_status"] == "DRY_RUN_NOTHING_WRITTEN" and body["bank"] == "LOADED"
    assert body["summary"]["n_processed"] == 3 and body["desk"]["markets"] == len(MARKETS) and body["desk"]["market_documents_changed"] == len(MARKETS)


@test
def a_run_publishes_v2_to_the_figure_then_the_desk_and_a_second_run_rewrites_no_market_document():
    stock(FAKE)
    body, sent = run()
    assert body["desk_status"] == "PUBLISHED" and body["summary"] == {**body["summary"], "n_processed": 3, "n_errors": 0, "n_unranked": 0}
    v2 = json.loads(FAKE.store["cot/extremes/current.json"])
    assert v2["schema_version"] == "cot-extremes.v2" and v2["engine"] == L.ENGINE and v2["execution_eligible"] is False and v2["engine_version"] == "3.1.0"
    panel = W.load_panel(FAKE, "b", log=lambda *_: None)
    since = (datetime.now(timezone.utc) - timedelta(weeks=264)).strftime("%Y-%m-%d")
    for row in v2["contracts"]:
        info = L.COT_CONTRACTS[row["contract"]]
        report = "tff" if info["category"] in L.FINANCIAL_CATS else "disagg"
        history = cot_data.parse_rows(W.records(panel, report, info["cftc_code"], cot_data.FIELDS[report], since)[:280], report, info["cftc_code"], TODAY)
        want = cot_data.summarize(row["contract"], info, {"history": history, "report_type": report, "refresh_status": "FETCHED"}, TODAY)
        assert row == want and row["status"] == "ok" and row["report_date"] == LAST.isoformat()
        # the weekly reports after `since` up to LAST, less the current one: 263 from Friday to Monday, 262 from Tuesday to
        # Thursday (the new Tuesday's report is not out, and the window has moved on a week). A fixed 263 held the fleet's deploys.
        assert row["n_prior_observations"] == ((LAST - date.fromisoformat(since)).days - 1) // 7 in (262, 263)
        assert v2["histories"][row["contract"]]["history"] == history and json.loads(FAKE.store["cot/history/%s.json" % row["contract"]])["history"] == history
    desk = json.loads(FAKE.store["data/cot-desk.json"])
    assert desk["schema"] == "cot-desk.v1" and desk["version"] == "3.1.0" and desk["first_read_at"] and len(desk["markets"]) == len(MARKETS)
    ids = {m["id"] for m in desk["markets"]}
    assert {k for k in FAKE.store if k.startswith("data/cot-desk/")} == {"data/cot-desk/%s.json" % i for i in ids} | {"data/cot-desk/state.json"}
    first_read = desk["first_read_at"]
    FAKE.puts.clear()
    body2, _ = run()
    assert body2["desk"]["market_documents_written"] == 0 and not [k for k in FAKE.puts if k.startswith("data/cot-desk/") and k not in ("data/cot-desk/state.json",)]
    assert json.loads(FAKE.store["data/cot-desk.json"])["first_read_at"] == first_read and "data/cot-desk.json" in FAKE.puts and "cot/extremes/current.json" in FAKE.puts


@test
def a_cluster_is_sent_once_per_report_and_never_on_a_quiet_or_dry_run():
    stock(FAKE)
    real = L.summarize

    def crowded(contract, info, document, today):
        row = real(contract, info, document, today)
        if row["status"] == "ok":
            row.update(percentile=99.0, extreme="high", category="equity_index", report_type="tff")
        return row
    L.summarize = crowded
    try:
        for event in ({"mode": "audit_refresh"}, {"dry_run": True}):
            body, sent = run(event)
            assert sent == [] and body["notification_status"] in ("SUPPRESSED_AUDIT_REFRESH", "DRY_RUN_NOTHING_SENT")
        body, sent = run()
        assert len(sent) == 1 and LAST.isoformat() in sent[0] and body["notification_status"] == "SENT"
        assert json.loads(FAKE.store["data/cot-desk/state.json"])["alerted_report"] == LAST.isoformat()
        body, sent = run()
        assert sent == [] and body["notification_status"] == "ALREADY_SENT_FOR_THIS_REPORT" and body["summary"]["n_cluster_alerts"] == 1
        # a report that is no longer new is never sent for, however it is ranked: an alert two weeks late is not news
        stock(FAKE, last=LAST - timedelta(weeks=2))

        def crowded_whatever_its_age(contract, info, document, today):
            row = real(contract, info, document, today)
            row.update(status="ok", percentile=99.0, extreme="high", category="equity_index", report_type="tff")
            return row
        L.summarize = crowded_whatever_its_age
        body, sent = run()
        assert sent == [] and body["notification_status"] == "NOT_SENT_REPORT_NO_LONGER_NEW" and body["summary"]["n_cluster_alerts"] == 1
        assert "alerted_report" not in json.loads(FAKE.store["data/cot-desk/state.json"])
    finally:
        L.summarize = real


@test
def one_contract_asked_for_never_replaces_the_publication_and_an_unknown_one_is_refused():
    stock(FAKE)
    L.load_universe = lambda: ({"ES": dict(L.COT_CONTRACTS["ES"])}, "LOADED")
    assert L.lambda_handler({"contract": "NOPE"}, None)["statusCode"] == 400
    out = json.loads(L.lambda_handler({"contract": "ES"}, None)["body"])
    assert out["scope"] == "SELECTED_CONTRACT" and out["contracts"][0]["status"] == "ok" and FAKE.puts == ["cot/history/ES.json"]     # its own history, as v2 did; nothing else


@test
def a_bank_that_cannot_be_read_gives_no_rank_and_no_desk_and_the_old_desk_is_left_standing():
    stock(FAKE)
    run()
    before = FAKE.store["data/cot-desk.json"]
    del FAKE.store[W.MANIFEST_KEY]
    FAKE.puts.clear()
    body, sent = run()
    assert body["bank"] == "BANK_MANIFEST_NOT_READ" and body["desk_status"] == "BANK_UNAVAILABLE" and body["summary"]["n_processed"] == 0
    v2 = json.loads(FAKE.store["cot/extremes/current.json"])
    assert all(r["status"] == "provider_unavailable" and r["percentile"] is None for r in v2["contracts"])
    assert all(h["refresh_status"] == "BANK_UNAVAILABLE" for h in v2["histories"].values())
    assert FAKE.store["data/cot-desk.json"] == before and FAKE.puts == ["cot/extremes/current.json"]


@test
def a_stale_report_is_shown_with_its_age_on_the_desk_while_v2_withholds_its_rank():
    old = LAST - timedelta(weeks=3)
    stock(FAKE, last=old)
    body, _ = run()
    v2 = json.loads(FAKE.store["cot/extremes/current.json"])
    assert all(r["status"] == "stale_report" and r["percentile"] is None for r in v2["contracts"])
    desk = json.loads(FAKE.store["data/cot-desk.json"])
    assert desk["report_date"] == old.isoformat() and desk["report_age_days"] == (TODAY - old).days and desk["markets"][0]["g"]["nc"]["p"]["3y"] is not None


@test
def the_engine_asks_nothing_outside_the_warehouse():
    for name in ("lambda_function.py", "cot_desk.py", "cot_math.py", "cot_markets.py", "cot_warehouse.py", "cot_data.py", "cot_calendar.py"):
        text = open(os.path.join(HERE, "..", "source", name), encoding="utf-8").read()
        assert "publicreporting" not in text and "cftc.gov" not in text, name
        if name != "lambda_function.py":
            assert "urllib" not in text and "http" not in text.replace("https://justhodl.ai", ""), name
    text = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    assert text.count("urlopen") == 1 and "api.telegram.org" in text                       # the one request it makes: its own alert


if __name__ == "__main__":
    failed = 0
    for fn in TESTS:
        try:
            fn()
            print("ok   " + fn.__name__)
        except Exception as exc:                      # noqa: BLE001
            failed += 1
            import traceback
            traceback.print_exc()
            print("FAIL " + fn.__name__ + ": " + type(exc).__name__ + " " + str(exc)[:300])
    print("%d tests passed" % (len(TESTS) - failed) if not failed else "%d of %d FAILED" % (failed, len(TESTS)))
    sys.exit(1 if failed else 0)
