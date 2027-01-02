"""The engines that used to ask the CFTC (or a vendor's copy of it) now read the warehouse's CFTC bank.

A made-up CFTC is banked by the bank's own code (justhodl-cftc-full-datasets), and each reader - the shared reader,
the positioning agent, the COT tracker, the COT feed, the crypto COT engine - is run against that bank in a made-up
bucket. Nothing leaves the process.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import csv
import importlib.util
import io
import json
import sys
import types
import urllib.parse

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
LAMBDAS = ROOT / "aws" / "lambdas"
TODAY = datetime.now(timezone.utc).date()
LAST = TODAY - timedelta(days=(TODAY.weekday() - 1) % 7)                 # the latest Tuesday
ENDED = LAST - timedelta(weeks=170)                                      # a market that stopped reporting years ago
FIRST = LAST - timedelta(weeks=215)

COMMON = ["id", "report_date_as_yyyy_mm_dd", "cftc_contract_market_code", "market_and_exchange_names", "open_interest_all", "nonrept_positions_long_all", "traders_tot_all"]
COLUMNS = {
    "tff": COMMON + ["dealer_positions_long_all", "dealer_positions_short_all", "asset_mgr_positions_long", "asset_mgr_positions_short",
                     "lev_money_positions_long", "lev_money_positions_short", "other_rept_positions_long", "other_rept_positions_short",
                     "change_in_asset_mgr_long", "change_in_asset_mgr_short", "change_in_lev_money_long", "change_in_lev_money_short",
                     "pct_of_oi_asset_mgr_long", "pct_of_oi_asset_mgr_short", "pct_of_oi_lev_money_long", "pct_of_oi_lev_money_short"],
    "disagg": COMMON + ["prod_merc_positions_long", "prod_merc_positions_short", "swap_positions_long_all", "swap__positions_short_all",
                        "m_money_positions_long_all", "m_money_positions_short_all", "other_rept_positions_long", "other_rept_positions_short"],
    "legacy": COMMON + ["noncomm_positions_long_all", "noncomm_positions_short_all", "comm_positions_long_all", "comm_positions_short_all"],
}
# market code -> (name, the detailed report it is in, last week reported)
MARKETS = {
    "13874A": ("E-MINI S&P 500 - CHICAGO MERCANTILE EXCHANGE", "tff", LAST),
    "133741": ("BITCOIN - CHICAGO MERCANTILE EXCHANGE", "tff", LAST),
    "146021": ("ETHER CASH SETTLED - CHICAGO MERCANTILE EXCHANGE", "tff", LAST),
    "132741": ("EURODOLLARS-3M - CHICAGO MERCANTILE EXCHANGE", "tff", ENDED),
    "067651": ("CRUDE OIL, LIGHT SWEET-WTI - NEW YORK MERCANTILE EXCHANGE", "disagg", LAST),
    "001602": ("WHEAT-SRW - CHICAGO BOARD OF TRADE", None, LAST),             # in the legacy report only
}


def figure(code, week, column, combined):
    """A made-up figure: steady by market and column, different every week, 1,000 more in the combined report."""
    base = sum(ord(ch) for ch in code + column) % 500
    return 10000 + 37 * base + 11 * week + (week * week) % 97 + (1000 if combined else 0)


def body(report, year):
    family, combined = report.replace("_combined", ""), report.endswith("_combined")
    cols = COLUMNS[family]
    out = io.StringIO()
    w = csv.writer(out, quoting=csv.QUOTE_ALL)
    w.writerow(cols)
    week, day = 0, FIRST
    while day <= LAST:
        for code, (name, detail, ended) in MARKETS.items():
            if day.year == year and day <= ended and (family == "legacy" or detail == family):
                row = []
                for col in cols:
                    if col == "id":
                        row.append("%s%s%s" % (day.strftime("%y%m%d"), code, "C" if combined else "F"))
                    elif col == "report_date_as_yyyy_mm_dd":
                        row.append(day.isoformat() + "T00:00:00.000")
                    elif col == "cftc_contract_market_code":
                        row.append(code)
                    elif col == "market_and_exchange_names":
                        row.append(name)
                    elif col == "other_rept_positions_short" and week % 9 == 0:
                        row.append("")                                           # the CFTC leaves a cell blank now and then
                    elif col.startswith("pct_of_oi"):
                        row.append("%.1f" % (figure(code, week, col, combined) % 400 / 10.0))
                    else:
                        row.append(str(figure(code, week, col, combined)))
                w.writerow(row)
        week += 1
        day += timedelta(weeks=1)
    return out.getvalue().encode()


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


def load(name, path, extra=()):
    """One engine's module, imported against the made-up bucket: boto3, its key reader and its vendor shims are stand-ins."""
    fake = FakeS3()
    saved = {k: sys.modules.get(k) for k in ("boto3", "managed_secret", "polygon_bankfirst", "fmp_bankfirst", "cot_universe")}
    saved_path = list(sys.path)
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: fake)
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "")
    sys.modules["polygon_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    sys.modules["fmp_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    sys.modules.pop("cot_universe", None)
    sys.path[:0] = [str(SHARED)] + [str(p) for p in extra]
    try:
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = saved_path
        for key, value in saved.items():
            if value is None:
                sys.modules.pop(key, None)
            else:
                sys.modules[key] = value
    return module, fake


def banked(s3):
    """Bank the made-up CFTC with the bank's own code: year files, manifest and the index of markets."""
    bank, _ = load("cftc_bank_for_readers", LAMBDAS / "justhodl-cftc-full-datasets" / "source" / "cftc_bank.py")

    def cftc(url, cap=None, timeout=None):
        assert bank.allowed(url), url
        parts = urllib.parse.urlsplit(url)
        report = next(r for r, spec in bank.REPORTS.items() if spec["dataset"] in parts.path)
        year = int(urllib.parse.parse_qs(parts.query)["$where"][0].split("'")[1][:4])
        raw = body(report, year)
        if parts.path.endswith(".json"):
            return json.dumps([{"n": str(max(0, len(raw.decode().splitlines()) - 1))}]).encode()
        return raw
    years = list(range(FIRST.year, LAST.year + 1))
    out = bank.run(s3, "b", datetime(LAST.year, LAST.month, LAST.day, 21, 40, tzinfo=timezone.utc) + timedelta(days=3), {"years": years}, None,
                   get=cftc, log=lambda *_: None, budget=600)
    assert out["failed"] == [] and out["markets_index"]["years_pending"] == 0, out
    return bank


def reader():
    spec = importlib.util.spec_from_file_location("cftc_bank_read_under_test", SHARED / "cftc_bank_read.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def weeks_since(day):
    return (LAST - day).days // 7


def test_the_shared_reader_gives_the_cftcs_rows_newest_first_as_its_api_did():
    s3 = FakeS3()
    banked(s3)
    R = reader()
    bank = R.Bank(s3, "b")
    assert bank.newest_report("tff") == LAST.isoformat() and bank.years("legacy_combined")[0] == LAST.year
    rows = bank.recent("tff", ["13874A", "133741"], limit=160)
    assert set(rows) == {"13874A", "133741"} and len(rows["133741"]) == 160
    dates = [r["report_date_as_yyyy_mm_dd"][:10] for r in rows["133741"]]
    assert dates[0] == LAST.isoformat() and dates == sorted(dates, reverse=True) and len(set(dates)) == 160
    one = rows["13874A"][0]
    assert one["cftc_contract_market_code"] == "13874A" and one["asset_mgr_positions_long"] == str(figure("13874A", 215, "asset_mgr_positions_long", False))
    blank = [r for r in rows["13874A"] if "other_rept_positions_short" not in r]
    assert blank and all(isinstance(v, str) and v != "" for r in rows["13874A"] for v in r.values())      # a blank cell is left out, as the API left it out
    since = (LAST - timedelta(weeks=5)).isoformat()
    assert len(bank.recent("legacy", ["067651"], since=since)["067651"]) == 6 and len(bank.recent("legacy", ["067651"], after=since)["067651"]) == 5
    assert len(bank.recent("disagg", ["067651"], after=since, limit=3)["067651"]) == 3
    assert bank.recent("disagg", ["13874A"], limit=8) == {}                                               # not a market of that report
    combined = bank.recent("tff_combined", ["13874A"], limit=1)["13874A"][0]
    assert int(combined["asset_mgr_positions_long"]) == int(one["asset_mgr_positions_long"]) + 1000
    newest = bank.latest("tff", ["13874A", "132741", "999999"])
    assert set(newest) == {"13874A", "132741"} and newest["132741"]["report_date_as_yyyy_mm_dd"][:10] == ENDED.isoformat()
    assert newest["13874A"]["report_date_as_yyyy_mm_dd"][:10] == LAST.isoformat()


def test_a_bank_that_is_missing_or_whose_index_is_not_whole_is_refused_never_guessed_around():
    R = reader()
    for call in (lambda b: b.recent("tff", ["13874A"], limit=1), lambda b: b.latest("tff", ["13874A"])):
        try:
            call(R.Bank(FakeS3(), "b"))
        except R.BankUnavailable as exc:
            assert str(exc).startswith("MANIFEST_NOT_READ_")
        else:
            raise AssertionError("read a bank that is not there")
    s3 = FakeS3()
    banked(s3)
    try:
        R.Bank(s3, "b").recent("no_such_report", ["13874A"], limit=1)
    except R.BankUnavailable as exc:
        assert str(exc) == "REPORT_NOT_HELD_no_such_report"
    else:
        raise AssertionError("read a report the bank does not hold")
    index = s3.store.pop(R.MARKETS_KEY)
    try:
        R.Bank(s3, "b").latest("tff", ["132741"])
    except R.BankUnavailable as exc:
        assert str(exc) == "MARKETS_INDEX_NOT_BUILT_tff"
    else:
        raise AssertionError("looked for a market's newest row without the index")
    s3.store[R.MARKETS_KEY] = index
    manifest = json.loads(s3.store[R.MANIFEST_KEY])
    manifest["markets_index"]["years_pending"] = 3
    s3.store[R.MANIFEST_KEY] = json.dumps(manifest).encode()
    try:
        R.Bank(s3, "b").latest("tff", ["132741"])
    except R.BankUnavailable as exc:
        assert str(exc) == "MARKETS_INDEX_INCOMPLETE"
    else:
        raise AssertionError("trusted an index still being built")


def test_the_positioning_agent_reads_the_bank_and_its_daily_rule_rebuilds_the_cache():
    agent, s3 = load("agent_under_test", LAMBDAS / "cftc-futures-positioning-agent" / "source" / "lambda_function.py")
    banked(s3)
    s3.puts.clear()
    data = agent.fetch_cftc_cot_data()
    assert set(data) == {"ES", "CL", "ZW"}                                 # the three of its 29 contracts the made-up CFTC reports
    assert [data[k]["report_type"] for k in ("ES", "CL", "ZW")] == ["tff", "disagg", "legacy"]      # a market neither detailed report carries falls to legacy
    es = data["ES"]
    assert 7 <= len(es["weekly_reports"]) <= 8 and es["current"]["report_date"] == LAST.isoformat()
    week = 215
    am = figure("13874A", week, "asset_mgr_positions_long", False) - figure("13874A", week, "asset_mgr_positions_short", False)
    lf = figure("13874A", week, "lev_money_positions_long", False) - figure("13874A", week, "lev_money_positions_short", False)
    group = lambda code, name: figure(code, week, name + "_positions_long_all", False) - figure(code, week, name + "_positions_short_all", False)
    # "speculator" is the CFTC's own non-commercial group, never asset managers or swap dealers added to the funds
    for key, code in (("ES", "13874A"), ("CL", "067651"), ("ZW", "001602")):
        assert data[key]["current"]["net_speculator"] == group(code, "noncomm") and data[key]["current"]["net_commercial"] == group(code, "comm")
        assert "non-commercial" in data[key]["speculator_group"]
    assert es["current"]["net_asset_manager"] == am and es["current"]["net_managed_money"] == lf and am + lf != es["current"]["net_speculator"]
    # a week the legacy report does not hold gives no reading
    rows, report = agent.bank_rows()["ES"]
    assert agent.parse_cot_records("ES", agent.COT_CONTRACTS["ES"], rows, report, {})["weekly_reports"] == []
    assert es["current"]["open_interest"] == figure("13874A", week, "open_interest_all", False) and s3.puts == []
    out = agent.lambda_handler({"source": "aws.events", "detail-type": "Scheduled Event"}, None)
    assert json.loads(out["body"]) == {"refreshed": True, "contracts": 3, "newest_report": LAST.isoformat()} and s3.puts == ["data/cftc-all-cache.json"]
    cache = json.loads(s3.store["data/cftc-all-cache.json"])
    assert cache["contracts"] == 3 and cache["source"] == "CFTC.gov" and cache["data"]["ES"] == json.loads(json.dumps(es)) and cache["cached_at"]
    served = json.loads(agent.lambda_handler({"rawPath": "/cot/all"}, None)["body"])
    assert served["from_cache"] is True and served["data"]["CL"]["report_type"] == "disagg"
    one = json.loads(agent.lambda_handler({"rawPath": "/debug/ES"}, None)["body"])
    assert one["raw_responses"]["tff"]["cftc_contract_market_code"] == "13874A" and one["raw_responses"]["disagg"] == "empty"
    # the bank cannot be read: nothing is fetched from anywhere else, and the cache that was good stays
    kept = s3.store["data/cftc-all-cache.json"]
    for key in [k for k in s3.store if k.startswith("data/warm/cftc/")]:
        del s3.store[key]
    s3.puts.clear()
    assert agent.fetch_cftc_cot_data() == {}
    assert json.loads(agent.lambda_handler({"source": "aws.events"}, None)["body"])["refreshed"] is False
    assert s3.puts == [] and s3.store["data/cftc-all-cache.json"] == kept


def test_the_cot_tracker_builds_its_document_from_the_bank_with_the_universe_it_always_listed():
    src = LAMBDAS / "justhodl-cot-tracker" / "source"
    tracker, s3 = load("tracker_under_test", src / "lambda_function.py", extra=[src])
    banked(s3)
    s3.puts.clear()
    universe = tracker.UNIVERSE
    assert len(universe) == 61 and len({u[0] for u in universe}) == 61 and len({u[1] for u in universe}) == 61
    assert ("ES", "13874A", "INDICES", "S&P 500 E-Mini (ES)") in universe or any(u[0] == "ES" and u[1] == "13874A" for u in universe)
    out = tracker.lambda_handler({}, None)
    assert out["statusCode"] == 200 and s3.puts == ["screener/cot-latest.json"]
    doc = json.loads(s3.store["screener/cot-latest.json"])
    by = {c["symbol"]: c for c in doc["contracts"]}
    assert set(by) == {"ES", "CL", "ZW", "BT"} and doc["latest_report_date"] == LAST.isoformat() and doc["n_contracts"] == 4      # BT is its Bitcoin row
    es, week = by["ES"], 215
    name, sector = next((u[3], u[2]) for u in universe if u[0] == "ES")
    assert es["name"] == name and es["sector"] == sector and es["exchange"] == MARKETS["13874A"][0] and es["latest_date"] == LAST.isoformat()
    oi = figure("13874A", week, "open_interest_all", False)
    nl, ns = figure("13874A", week, "noncomm_positions_long_all", False), figure("13874A", week, "noncomm_positions_short_all", False)
    assert es["open_interest_all"] == oi and es["noncomm_long"] == nl and es["noncomm_short"] == ns and es["noncomm_net"] == nl - ns
    assert es["net_pct_oi"] == round((nl - ns) / oi * 100, 2) and es["comm_long"] == figure("13874A", week, "comm_positions_long_all", False)
    assert es["n_weeks"] in (28, 29) and len(es["history"]) == 26 and es["history"][0]["date"] == LAST.isoformat() and es["z_score"] is not None
    for key in [k for k in s3.store if k.startswith("data/warm/cftc/")]:
        del s3.store[key]
    s3.puts.clear()
    assert tracker.lambda_handler({}, None)["statusCode"] == 503 and s3.puts == []                 # the last document stands


def test_the_cot_feed_reads_futures_only_and_combined_series_and_a_market_long_gone_from_the_bank():
    feed, s3 = load("feed_under_test", LAMBDAS / "justhodl-cot-feed" / "source" / "lambda_function.py")
    banked(s3)
    s3.store["data/tv-watchlists.json"] = json.dumps({"lists": [{"symbols": [
        "COT:13874A_F_AMP_L", "COT:13874A_FO_AMP_L", "COT3:067651_F_MMP_S", "COT:067651_F_SDP_S", "COT:132741_F_NCP_L", "COT:132741_FO_LMP_S",
        "COT:13874A_F_OI", "COT:999999_F_OI", "COT:13874A_F_ZZZ_L", "NASDAQ:AAPL"]}]}).encode()
    s3.puts.clear()
    out = feed.lambda_handler({}, None)
    assert out == {"resolved": 7, "wanted": 9} and s3.puts == ["data/cot-feed.json"]
    doc = json.loads(s3.store["data/cot-feed.json"])
    p, week = doc["prices"], 215
    assert p["13874A_F_AMP_L"] == {"value": float(figure("13874A", week, "asset_mgr_positions_long", False)), "col": "asset_mgr_positions_long", "ds": "gpe5-46if", "asof": LAST.isoformat()}
    assert p["13874A_FO_AMP_L"]["value"] == p["13874A_F_AMP_L"]["value"] + 1000 and p["13874A_FO_AMP_L"]["ds"] == "yw9f-hn96"
    assert p["067651_F_MMP_S"]["ds"] == "72hh-3qpy" and p["067651_F_MMP_S"]["col"] == "m_money_positions_short_all"
    assert p["067651_F_SDP_S"]["col"] == "swap__positions_short_all"                                  # the CFTC's own double underscore
    gone = weeks_since(ENDED)
    assert p["132741_F_NCP_L"] == {"value": float(figure("132741", 215 - gone, "noncomm_positions_long_all", False)), "col": "noncomm_positions_long_all",
                                    "ds": "6dca-aqww", "asof": ENDED.isoformat()}                    # not in the financial report's columns: found in legacy, years back
    assert p["132741_FO_LMP_S"]["asof"] == ENDED.isoformat() and p["132741_FO_LMP_S"]["ds"] == "yw9f-hn96"
    assert p["13874A_F_OI"]["col"] == "open_interest_all" and sorted(doc["misses"]) == [["13874A_F_ZZZ_L", "unmapped-field"], ["999999_F_OI", "no-column-or-market"]]
    assert doc["marker"] == "cot-feed v2.0 bank" and doc["bank_newest_report"]["legacy_combined"] == LAST.isoformat()
    # without the index of markets a market long gone could be missed: the feed leaves its last document rather than publish less
    del s3.store["data/warm/cftc/history/markets.json"]
    s3.puts.clear()
    out = feed.lambda_handler({}, None)
    assert out["error"] == "bank_unavailable" and out["code"].startswith("MARKETS_INDEX_NOT_BUILT") and s3.puts == []


def test_the_crypto_cot_engine_ranks_160_weeks_from_the_bank_and_leaves_its_document_when_the_bank_is_gone():
    crypto, s3 = load("crypto_under_test", LAMBDAS / "justhodl-crypto-cot" / "source" / "lambda_function.py")
    banked(s3)
    s3.puts.clear()
    out = crypto.lambda_handler({}, None)
    assert out["statusCode"] == 200 and s3.puts == ["data/crypto-cot-history.json", "data/crypto-cot.json"]
    doc = json.loads(s3.store["data/crypto-cot.json"])
    assert doc["version"] == "1.1" and doc["btc"]["report_date"] == LAST.isoformat() and doc["eth"]["report_date"] == LAST.isoformat()
    nets = [figure("133741", w, "asset_mgr_positions_long", False) - figure("133741", w, "asset_mgr_positions_short", False) for w in range(215, 215 - 160, -1)]
    assert doc["btc"]["asset_mgr"]["net"] == nets[0] and doc["btc"]["asset_mgr"]["net_pctile_3y"] == round(100 * sum(1 for x in nets if x <= nets[0]) / 160)
    assert doc["btc"]["open_interest"] == figure("133741", 215, "open_interest_all", False)
    assert doc["btc"]["asset_mgr"]["pct_oi_long"] == figure("133741", 215, "pct_of_oi_asset_mgr_long", False) % 400 / 10.0
    assert doc["btc"]["asset_mgr"]["wk_change"] == figure("133741", 215, "change_in_asset_mgr_long", False) - figure("133741", 215, "change_in_asset_mgr_short", False)
    assert json.loads(s3.store["data/crypto-cot-history.json"])["series"][-1]["date"] == LAST.isoformat() and "warehouse" in doc["sources"][0]
    kept = dict(s3.store)
    for key in [k for k in s3.store if k.startswith("data/warm/cftc/")]:
        del s3.store[key]
    s3.puts.clear()
    assert crypto.lambda_handler({}, None)["statusCode"] == 503 and s3.puts == []
    assert s3.store["data/crypto-cot.json"] == kept["data/crypto-cot.json"] and s3.store["data/crypto-cot-history.json"] == kept["data/crypto-cot-history.json"]


def test_none_of_them_asks_the_cftc_or_a_vendor_for_positions_any_more():
    sources = {
        "agent": LAMBDAS / "cftc-futures-positioning-agent" / "source" / "lambda_function.py",
        "tracker": LAMBDAS / "justhodl-cot-tracker" / "source" / "lambda_function.py",
        "universe": LAMBDAS / "justhodl-cot-tracker" / "source" / "cot_universe.py",
        "feed": LAMBDAS / "justhodl-cot-feed" / "source" / "lambda_function.py",
        "crypto": LAMBDAS / "justhodl-crypto-cot" / "source" / "lambda_function.py",
        "reader": SHARED / "cftc_bank_read.py",
    }
    for name, path in sources.items():
        text = path.read_text(encoding="utf-8")
        assert "publicreporting" not in text and "cftc.gov/resource" not in text, name
        assert chr(64) not in text, name + " carries no contact address"
        if name != "agent":                                                # the agent still prices eleven markets from the Polygon bank-first shim
            assert "urllib" not in text and "urlopen" not in text and "http" not in text.lower().replace("https://justhodl.ai", ""), name
    tracker = sources["tracker"].read_text(encoding="utf-8")
    assert "FMP_KEY" not in tracker and "financialmodelingprep" not in tracker and "managed_secret" not in tracker
    assert "from cftc_bank_read import" in sources["agent"].read_text(encoding="utf-8")
