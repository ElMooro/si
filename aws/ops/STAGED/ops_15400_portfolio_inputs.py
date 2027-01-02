"""ops 15400 - read-only: inputs for the Portfolio engine (Khalid, 2026-12-22 04:12 UTC: "build an engine called portfolio: which
consists of stocks, etfs, crypto ... predict future returns in 1 M, 3M, 1 year ... run different scenarios").

Reads, changes nothing. Dividend-adjusted daily closes since 1995 for the starter mix, the hedges and the factors (risk engine's
private bank first, FMP for the rest), FRED series, the three coin treasury companies' own SEC facts and filing list, and the
documents of the engines the portfolio will read. The packet travels in a gzip DATA block in this report.
"""
import base64
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_15400_portfolio_inputs"
BUCKET = "justhodl-dashboard-live"
SHELF = ["SPY", "QQQ", "IWM", "EFA", "EEM", "VNQ", "XLK", "XLF", "XLV", "XLP", "XLE", "XLU", "SMH", "TLT", "IEF", "SHY", "BIL", "AGG",
         "TIP", "LQD", "HYG", "GLD", "SLV", "USO", "DBC", "UUP", "BTCUSD", "ETHUSD", "SOLUSD", "NVDA", "BRK-B", "RSP"]
EXTRA = ["MSTR", "BMNR", "BTBT", "WYFI", "SBET", "COIN", "SHV", "SGOV", "DBMF", "KMLM", "CTA", "BTAL", "TAIL", "CAOS", "SH", "VIXY",
         "USMV", "SCHD", "IBIT", "ETHA", "VIXM", "FXY", "GDX", "MARA", "RIOT", "STRC", "STRK", "STRF", "STRD"]
FRED = ["DTB3", "DGS3MO", "DGS2", "DGS10", "BAA10Y", "DTWEXBGS", "DTWEXAFEGS", "DTWEXM", "DCOILWTICO", "VIXCLS", "WALCL", "WTREGEN", "RRPONTSYD", "USREC", "DFF",
        "DFEDTARU", "DFEDTAR", "NFCI", "WRESBAL"]
CIKS = {"MSTR": 1050446, "BMNR": 1829311, "BTBT": 1710350}
TAGS = ["CryptoAssetNumberOfUnits", "CryptoAssetFairValue", "CryptoAssetFairValueNoncurrent", "CryptoAssetFairValueCurrent", "CryptoAssetCost",
        "IndefiniteLivedIntangibleAssetsExcludingGoodwill", "CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
        "LongTermDebt", "LongTermDebtNoncurrent", "ConvertibleNotesPayable", "ConvertibleDebtNoncurrent", "ConvertibleLongTermNotesPayable", "DebtInstrumentFaceAmount",
        "DebtInstrumentCarryingAmount", "NotesPayable", "Liabilities", "Assets", "StockholdersEquity", "MinorityInterest", "PreferredStockValue", "PreferredStockValueOutstanding",
        "TemporaryEquityCarryingAmountAttributableToParent", "TemporaryEquityLiquidationPreference", "PreferredStockLiquidationPreferenceValue",
        "RedeemablePreferredStockCarryingAmount", "CommonStockSharesOutstanding", "WeightedAverageNumberOfDilutedSharesOutstanding", "WeightedAverageNumberOfSharesOutstandingBasic",
        "PaymentsOfDividendsPreferredStockAndPreferenceStock", "DividendsPreferredStock", "InterestExpense", "Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax",
        "NetIncomeLoss", "NetCashProvidedByUsedInOperatingActivities", "ProceedsFromIssuanceOfCommonStock", "StockIssuedDuringPeriodSharesNewIssues", "Investments",
        "EquitySecuritiesFvNiCurrentAndNoncurrent", "DigitalAssets", "LongTermInvestments"]
DOCS = ["data/floor-audit.json", "data/crypto-treasuries.json", "data/crypto-treasuries/history.json", "data/regime-verdict.json", "data/decision-desk.json",
        "data/combined-score.json", "data/tool-verdicts.json", "data/portfolio-builder.json", "data/quant-tools.json", "data/asset-picker.json", "data/risk-reward/picks.json",
        "data/best-trades.json", "data/quant-tools/timing.json", "data/combined-score/trend.json", "data/sell-signals.json", "data/liquidity-history.json",
        "data/risk-engine/_state.json", "data/live-scorecard.json", "data/buy-check.json", "data/portfolio.json", "data/portfolio-engine.json"]


def load(raw):
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def trim(x, depth=0, lst=60):
    if isinstance(x, dict):
        return {k: trim(v, depth + 1, lst) for k, v in x.items()} if depth < 9 else "<depth>"
    if isinstance(x, list):
        if len(x) > lst:
            return [trim(v, depth + 1, lst) for v in x[:lst]] + ["<%d more>" % (len(x) - lst)]
        return [trim(v, depth + 1, lst) for v in x]
    if isinstance(x, str) and len(x) > 400:
        return x[:400] + "..."
    if isinstance(x, float):
        return round(x, 5)
    return x


def http(url, headers=None, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {"User-Agent": "JustHodl-Portfolio/1.0"}), timeout=timeout) as h:
                raw = h.read()
                return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def sig(v, n=7):
    return float("%.*g" % (n, v))


with report(NAME) as r:
    import boto3
    from managed_secret import managed_secret
    import edgar
    s3 = boto3.client("s3", region_name="us-east-1")
    fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fkey = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    r.heading("Portfolio engine inputs (read only)")
    out = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "bars": {}, "fred": {}, "sec": {}, "docs": {}, "notes": {}}

    def shelf(sym):
        try:
            d = load(s3.get_object(Bucket=BUCKET, Key="risk-engine-bank/v1/%s.json.gz" % urllib.parse.quote(sym, safe=""))["Body"].read())
            return sym, [[x[0], sig(x[1])] for x in d.get("rows") or []], "bank"
        except Exception as e:  # noqa: BLE001
            return sym, [], "bank: " + str(e)[:80]

    def fmp_rows(sym, kind):
        got = {}
        for a, b in (("1990-01-01", "2009-12-31"), ("2010-01-01", "2026-12-31")):
            q = "symbol=%s&from=%s&to=%s&apikey=%s" % (urllib.parse.quote(sym), a, b, fmp)
            for x in json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/%s?%s" % (kind, q))) or []:
                c = x.get("adjClose", x.get("price", x.get("close")))
                if isinstance(c, (int, float)) and c > 0:
                    got[x["date"][:10]] = [x["date"][:10], sig(c), x.get("volume")]
        return sorted(got.values())

    def extra(sym):
        try:
            return sym, fmp_rows(sym, "dividend-adjusted"), "fmp"
        except Exception as e:  # noqa: BLE001
            return sym, [], "fmp: " + type(e).__name__

    with ThreadPoolExecutor(max_workers=8) as ex:
        for sym, rows, src in list(ex.map(shelf, SHELF)) + list(ex.map(extra, EXTRA)):
            out["bars"][sym] = rows
            r.log("%s %s %d %s %s" % (sym, src, len(rows), rows[0][0] if rows else "", rows[-1][:2] if rows else ""))
    r.section("coins, deep history")
    for pre in ("data/crypto-deep-history", "crypto-deep-history", "data/warm/crypto-deep"):
        got = s3.list_objects_v2(Bucket=BUCKET, Prefix=pre, MaxKeys=30).get("Contents") or []
        r.log("%s %s" % (pre, [[o["Key"], o["Size"]] for o in got][:30]))
    for a, b in (("BTC-USD", "BTC"), ("ETH-USD", "ETH")):
        try:
            d = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=9999999999&interval=1d" % a, {"User-Agent": "Mozilla/5.0"}))
            x = d["chart"]["result"][0]
            rows = [[time.strftime("%Y-%m-%d", time.gmtime(t)), sig(c)] for t, c in zip(x["timestamp"], x["indicators"]["quote"][0]["close"]) if c]
            out["bars"]["Y:" + b] = rows
            r.log("Yahoo %s %d %s %s" % (a, len(rows), rows[0], rows[-1]))
        except Exception as e:  # noqa: BLE001
            r.log("Yahoo %s %s" % (a, str(e)[:100]))
    r.section("FRED")

    def fred(sid):
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": fkey, "file_type": "json", "observation_start": "1962-01-01"})))
            return sid, [[o["date"], float(o["value"])] for o in d["observations"] if o["value"] not in (".", "")]
        except Exception as e:  # noqa: BLE001
            return sid, "error " + type(e).__name__
    with ThreadPoolExecutor(max_workers=2) as ex:
        for sid, pts in ex.map(fred, FRED):
            out["fred"][sid] = pts if isinstance(pts, list) else []
            r.log("%s %s %s" % (sid, len(pts), pts[-1] if isinstance(pts, list) else ""))
    r.section("SEC")
    for t, cik in CIKS.items():
        x = {"facts": {}, "filings": []}
        try:
            f = edgar.companyfacts(cik)
            for tax in f.get("facts") or {}:
                for tag, body in f["facts"][tax].items():
                    if tag in TAGS or "Crypto" in tag or "Digital" in tag or "Bitcoin" in tag or "Ether" in tag or "Preferred" in tag or tag.startswith("EntityCommon"):
                        for unit, rows in (body.get("units") or {}).items():
                            x["facts"]["%s:%s|%s" % (tax, tag, unit)] = [[z.get("start"), z.get("end"), z.get("val"), z.get("form"), z.get("filed")] for z in rows][-60:]
            r.log("%s facts %d of %d" % (t, len(x["facts"]), sum(len(v) for v in f.get("facts", {}).values())))
        except Exception as e:  # noqa: BLE001
            r.log("%s facts %s" % (t, str(e)[:120]))
        try:
            s = json.loads(http("https://data.sec.gov/submissions/CIK%010d.json" % cik, {"User-Agent": "JustHodl Research admin@justhodl.ai"}))
            rec = s["filings"]["recent"]
            x["name"], x["former"] = s.get("name"), s.get("formerNames")
            x["files"] = s["filings"].get("files")
            for i in range(len(rec["form"])):
                x["filings"].append([rec["filingDate"][i], rec["form"][i], rec["items"][i], rec["accessionNumber"][i], rec["primaryDocument"][i], rec["primaryDocDescription"][i]])
            r.log("%s %s filings %d since %s" % (t, x["name"], len(x["filings"]), x["filings"][-1][0]))
        except Exception as e:  # noqa: BLE001
            r.log("%s filings %s" % (t, str(e)[:120]))
        out["sec"][t] = x
        time.sleep(0.5)
    r.section("quotes")
    try:
        out["quotes"] = json.loads(http("https://financialmodelingprep.com/stable/batch-quote?symbols=MSTR,BMNR,BTBT,WYFI,SPY,BTCUSD,ETHUSD,STRC,STRK,STRF,STRD&apikey=" + fmp))
        out["profiles"] = [json.loads(http("https://financialmodelingprep.com/stable/profile?symbol=%s&apikey=%s" % (t, fmp))) for t in CIKS]
        out["mcap"] = {}
        for t in CIKS:
            out["mcap"][t] = [[z.get("date"), z.get("marketCap")] for z in json.loads(http(
                "https://financialmodelingprep.com/stable/historical-market-capitalization?symbol=%s&limit=5000&from=2020-01-01&to=2026-12-31&apikey=%s" % (t, fmp))) or []]
            r.log("%s market value rows %d" % (t, len(out["mcap"][t])))
    except Exception as e:  # noqa: BLE001
        r.log("quotes %s" % type(e).__name__)
    r.section("documents")
    for k in DOCS:
        try:
            o = s3.get_object(Bucket=BUCKET, Key=k)
            raw = o["Body"].read()
            out["docs"][k] = {"written": o["LastModified"].isoformat(), "bytes": len(raw), "doc": trim(load(raw), 0, 400 if "treasur" in k or "floor" in k else 40)}
            r.log("%s %s %d" % (k, o["LastModified"].isoformat()[:16], len(raw)))
        except Exception as e:  # noqa: BLE001
            r.log("%s %s" % (k, str(e)[:80]))
    lam = boto3.client("lambda", region_name="us-east-1")
    for fn in ("justhodl-portfolio", "justhodl-portfolio-engine", "MLPredictor", "justhodl-portfolio-builder"):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
            r.log("%s runtime %s memory %s layers %s" % (fn, c["Runtime"], c["MemorySize"], [x["Arn"] for x in c.get("Layers") or []]))
        except Exception as e:  # noqa: BLE001
            r.log("%s %s" % (fn, str(e)[:80]))
    raw = gzip.compress(json.dumps(out, default=str, separators=(",", ":")).encode(), 9)
    b64 = base64.b64encode(raw).decode()
    r.lines.append("<!-- DATA 15400-portfolio-inputs.json.gz %d bytes" % len(raw))
    for i in range(0, len(b64), 3000):
        r.lines.append(b64[i:i + 3000])
    r.lines.append("DATA-END -->")
    r.ok("packet %d bytes" % len(raw))
