"""justhodl-em-baskets - emerging and frontier market currencies and bonds, each as one basket.

Khalid, 2026-12-23: "Add metrics to gauge emerging markets currencies as a basket and emerging markets bonds as a basket and
frontier markets currenciens as a basket and frontier markets bonds as a basket".

CURRENCIES  Equal weights, set back to equal each month end, on MSCI's country lists as they stood in each month (eb_lists).
            Month ends since December 1994 (BIS), every session since February 2008 (Financial Modeling Prep, checked against
            the BIS month by month).  Currencies pegged to the dollar or the euro are left out of the headline line and kept
            in a second one.
DOLLAR BONDS  Emerging: the average of four long-lived emerging market bond funds from 1993, then the EMB fund, interest
            included.  Frontier, and emerging without frontier: built bond by bond from BlackRock's own dated holdings
            (eb_bonds), countries weighted equally.  Yields and spreads over Treasuries come from the same bonds.
LOCAL BONDS  Emerging: fund prices in dollars and the yield of a local-currency fund's bonds.  Frontier: no price index is
            published free; two frontier local-currency funds' prices since March 2022, and yields from the IMF.

Nothing is estimated: a member with no price is left out and counted.  Reads the warehouse first (currencies, Treasury curve,
S&P 500), asks BlackRock only for days it does not hold yet, and keeps every download in a private bank, em-baskets-bank/v1/.
Writes data/em-baskets.json, data/em-baskets/history.json and data/warm/em-baskets/series.json.gz (search and chart).
Starts nothing, logs no signal."""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from io import BytesIO

import eb_build as E
import eb_core as C
import eb_holdings as H
import eb_lists as L

ENGINE, VERSION = "justhodl-em-baskets", "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, HIST, LIB = "data/em-baskets.json", "data/em-baskets/history.json", "data/warm/em-baskets/series.json.gz"
BANK = "em-baskets-bank/v1/"
FMP = "data/warm/fmp/historical-price-eod-full/USD%s.json.gz"
BIS = "data/warm/bis/xru/monthly.json.gz"
CURVE = "data/warm/treasury-par/curve.json.gz"
SPX = "data/quant-tools/spx.json"
BIS_API = "https://stats.bis.org/api/v1/data/WS_XRU/M.../all?startPeriod=1994-12&endPeriod=2000-02&format=csv"
EMBI = "https://cdn.bancentral.gov.do/documents/entorno-internacional/documents/Serie_Historica_Spread_del_EMBI.xlsx"
IMF = "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,MFS_IR/%s.%s.M"
IMF_KINDS = {"bill": "GSTBILY_RT_PT_A_PT", "bond": "S13BOND_RT_PT_A_PT"}
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=%d&interval=1d&events=div"
FUNDS = E.EARLY_FUNDS + ("EMB", E.LOCAL_OLD, E.LOCAL_NEW, "CEW") + E.FRONTIER_LOCAL + (E.FRONTIER_FUND,)
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")      # the site's own door to FRED
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}


def client():
    import boto3
    return boto3.client("s3")


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def put_json(s3, key, doc, encoded=True, age=600):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json", "CacheControl": "max-age=%d" % age}
    if encoded:
        kw["ContentEncoding"] = "gzip"
    else:
        kw["ContentType"] = "application/gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=45, tries=3, headers=None):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            err = ex
            if ex.code in (400, 401, 403, 404):
                break
        except Exception as ex:  # noqa: BLE001
            err = ex
        time.sleep(3 * (k + 1))
    raise err


# ------------------------------------------------------------------------------------------------ readers (pure)
def bis_csv(text):
    """{area: {month: units for a dollar}}, end of month"""
    import csv
    from io import StringIO
    out = {}
    for r in csv.DictReader(StringIO(text)):
        if r.get("COLLECTION") == "E" and r.get("OBS_VALUE"):
            v = float(r["OBS_VALUE"])
            if C.fin(v) and v > 0:
                out.setdefault(r["REF_AREA"], {})[r["TIME_PERIOD"]] = v
    return out


def xlsx_rows(raw):
    """the first sheet of a workbook as rows of cells"""
    z = zipfile.ZipFile(BytesIO(raw))
    words = [re.sub(r"<[^>]+>", "", x) for x in re.findall(r"<si>(.*?)</si>", z.read("xl/sharedStrings.xml").decode("utf-8"), re.S)]
    out = []
    for row in re.findall(r"<row [^>]*>(.*?)</row>", z.read("xl/worksheets/sheet1.xml").decode("utf-8"), re.S):
        q = {}
        for ref, attrs, body in re.findall(r'<c r="([A-Z]+)\d+"([^>/]*)>(.*?)</c>', row, re.S):
            v = re.search(r"<v>([^<]*)</v>", body)
            if v:
                q[ref] = words[int(v.group(1))] if 't="s"' in attrs else v.group(1)
        out.append(q)
    return out


def embi_rows(raw):
    """[(day, J.P. Morgan EMBI Global Diversified spread in percentage points)]"""
    rows = xlsx_rows(raw)
    col = next((k for r in rows[:6] for k, v in r.items() if v.strip().lower() == "global"), None)
    out = {}
    for r in rows:
        try:
            d = date(1899, 12, 30) + timedelta(days=int(float(r["A"])))
            v = float(r[col])
        except (KeyError, ValueError, OverflowError):
            continue
        if 1990 < d.year < 2100 and 0 < v < 60:
            out[d.isoformat()] = v
    return sorted(out.items())


def imf_xml(raw):
    """{country: [(month, value)]} of an SDMX answer"""
    text = raw.decode("utf-8", "replace")
    out = {}
    for attrs, body in re.findall(r"<Series\s([^>]*)>(.*?)</Series>", text, re.S):
        c = re.search(r'COUNTRY="([A-Z]{3})"', attrs)
        if not c:
            continue
        rows = []
        for o in re.findall(r"<Obs\s([^>]*?)/?>", body):
            p, v = re.search(r'TIME_PERIOD="(\d{4})-M?(\d{2})"', o), re.search(r'OBS_VALUE="([^"]+)"', o)
            try:
                rows.append(["%s-%s" % p.groups(), float(v.group(1))])
            except (AttributeError, ValueError):
                pass
        if rows:
            out[c.group(1)] = sorted(rows)
    return out


def yahoo_rows(raw):
    v = json.loads(raw)["chart"]["result"][0]
    adj = v["indicators"]["adjclose"][0]["adjclose"]
    out = {}
    for t, p in zip(v["timestamp"], adj):
        if C.fin(p) and p > 0:
            out[datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d")] = round(p, 6)
    return [[d, out[d]] for d in sorted(out)]


# ------------------------------------------------------------------------------------------------ inputs
class Inputs:
    def __init__(self, s3, now, log):
        self.s3, self.now, self.log, self.notes = s3, now, log, {}

    def kept(self, name, make, every_days=0, good=lambda x: bool(x)):
        """make() when the kept copy is older than `every_days`; the kept copy when that fails"""
        key = BANK + name + ".json.gz"
        old = get_json(self.s3, key) or {}
        if old.get("v") and every_days and old.get("on", "") > (self.now - timedelta(days=every_days)).date().isoformat():
            return old["v"]
        try:
            v = make()
            if not good(v):
                raise ValueError("nothing in the answer")
            put_json(self.s3, key, {"on": self.now.date().isoformat(), "v": v}, encoded=False)
            return v
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)%s" % (repr(ex)[:90], ", kept copy of %s used" % old["on"] if old.get("v") else "")
            return old.get("v")

    def fx(self):
        early = self.kept("bis_early", lambda: bis_csv(http(BIS_API, 90).decode()), 36500, lambda v: len(v) > 100) or {}
        areas = (get_json(self.s3, BIS) or {}).get("areas") or {}
        month, codes = {}, {}
        for iso, ccy, _s in L.EM + L.FM:
            if iso in month:
                continue
            a, f = L.AREA[iso], L.EURO_RATE.get(ccy, 1.0)
            m = dict(early.get(a) or {})
            q = (areas.get(a) or {}).get("E") or {}
            m.update({d[:7]: v for d, v in zip(q.get("d") or [], q.get("v") or []) if C.fin(v) and v > 0})
            month[iso] = [(k + "-28", v * f) for k, v in sorted(m.items())]
            codes[iso] = ccy
        with ThreadPoolExecutor(12) as pool:
            got = dict(zip(codes, pool.map(lambda i: get_json(self.s3, FMP % codes[i]), codes)))
        daily = {}
        for iso, rows in got.items():
            daily[iso] = sorted({r["date"]: r["close"] for r in rows or [] if C.fin(r.get("close")) and r["close"] > 0}.items())
        return month, daily

    def holdings(self, fund, deadline, days_back=12):
        """the kept days of one fund, brought up to date"""
        key = BANK + "h/%s.json.gz" % fund
        bank = get_json(self.s3, key) or {}
        last, today = max(bank) if bank else "2007-12-01", self.now.date()
        want = []
        for k in range(days_back, 0, -1):
            d = today - timedelta(days=k)
            if d.weekday() < 5 and d.isoformat() > last:
                want.append(d.isoformat())
        added = []
        for d in want:
            if time.time() > deadline:
                self.notes["holdings " + fund] = "stopped at %s for time" % d
                break
            try:
                day, rows, odd = H.read(json.loads(http(H.url(fund, d), 60)))
            except Exception as ex:  # noqa: BLE001
                self.notes["holdings " + fund] = "%s: %s" % (d, repr(ex)[:80])
                break
            if odd:
                self.notes["countries not known in " + fund] = odd
            if day == d and len(rows) >= 0.5 * len(bank.get(last) or []):
                bank[d] = rows
                added.append(d)
            time.sleep(0.6)
        if added:
            put_json(self.s3, key, bank, encoded=False)
        self.log("%s: %d days kept to %s, added %s" % (fund, len(bank), max(bank) if bank else None, added))
        return bank

    def imf(self):
        def make():
            out = {}
            for kind, code in IMF_KINDS.items():
                for iso, rows in imf_xml(http(IMF % ("+".join(E.FM_LOCAL), code), 90, headers={"User-Agent": "JustHodl/1.0", "Accept": "application/xml"})).items():
                    out.setdefault(iso, {})[kind] = rows
                time.sleep(1)
            return out
        return self.kept("imf_yields", make, 6, lambda v: len(v) >= 10) or {}

    def funds(self):
        out = {}
        for t in FUNDS:
            v = self.kept("funds/" + t, lambda t=t: yahoo_rows(http(YAHOO % (t, int(self.now.timestamp())), 45)), 0, lambda v: len(v) > 900)
            if v:
                out[t] = [tuple(x) for x in v]
            time.sleep(0.3)
        return out

    def dtwexem(self):
        def make():
            obs = json.loads(http(RESOLVER + "/series?id=FRED%3ADTWEXEMEGS", 60, headers={"User-Agent": "JustHodl/1.0"})).get("obs") or []
            return sorted([str(o[0])[:10], float(o[1])] for o in obs if o[1] is not None)
        return self.kept("dtwexemegs", make, 6, lambda v: len(v) > 1000) or []


def run(event, now, log=print):
    t0, s3 = time.time(), client()
    q = Inputs(s3, now, log)
    month, daily = q.fx()
    log("currencies: %d with month ends, %d with daily closes, %.0f s" % (sum(1 for v in month.values() if v), sum(1 for v in daily.values() if v), time.time() - t0))
    deadline = t0 + 330
    with ThreadPoolExecutor(3) as pool:
        banks = list(pool.map(lambda f: q.holdings(f, deadline), ("EMB", "EMHY", "LEMB")))
    funds = q.funds()
    spx = get_json(s3, SPX) or {}
    embi = q.kept("embi", lambda: embi_rows(http(EMBI, 60)), 0, lambda v: len(v) > 3000) or []
    inp = {"fx_month": month, "fx_day": daily, "banks": banks[:2], "lemb": banks[2], "curve": (get_json(s3, CURVE) or {}).get("rows") or {}, "funds": funds,
           "spx": list(zip(spx.get("d") or [], spx.get("c") or [])), "embi": {"Global": [tuple(x) for x in embi]}, "imf": q.imf(), "dtwexem": q.dtwexem()}
    for k in ("curve", "spx"):
        if len(inp[k]) < 1000:
            raise RuntimeError("the %s is missing" % k)
    log("inputs read in %.0f s; notes %s" % (time.time() - t0, q.notes))
    doc, hist, lib, facts = E.build(inp, now.isoformat(timespec="seconds"))
    missing = [k for k in E.HEAD if k not in doc["lines"]]
    if missing:
        raise RuntimeError("no figure for %s" % missing)                 # the last good page stays
    doc.update(engine=ENGINE, version=VERSION, notes=q.notes, sources=SOURCES)
    if (event or {}).get("dry"):
        return {"ok": True, "dry": True, "read": doc["read"], "notes": q.notes}
    sizes = {"doc": put_json(s3, DOC, doc), "hist": put_json(s3, HIST, hist, age=1800), "lib": put_json(s3, LIB, lib, encoded=False)}
    log("wrote %s in %.0f s" % (sizes, time.time() - t0))
    return {"ok": True, "as_of": doc["as_of"], "bonds_as_of": doc["bonds_as_of"], "read": doc["read"], "head": {k: [doc["lines"][k]["v"], doc["lines"][k]["moves"]] for k in doc["head"]},
            "from": {k: v["from"] for k, v in doc["lines"].items()}, "checks": doc["checks"], "notes": q.notes, "bytes": sizes, "seconds": round(time.time() - t0, 1)}


SOURCES = [
    ["Bank for International Settlements, US dollar exchange rates", "https://data.bis.org/topics/XRU"],
    ["Financial Modeling Prep, daily currency closes", "https://site.financialmodelingprep.com/"],
    ["BlackRock, dated holdings of EMB, EMHY and LEMB", "https://www.ishares.com/us/products/239572/ishares-jp-morgan-usd-emerging-markets-bond-etf"],
    ["US Treasury par yield curve", "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/TextView?type=daily_treasury_yield_curve"],
    ["International Monetary Fund, interest rates (MFS_IR)", "https://data.imf.org/"],
    ["Yahoo Finance, fund prices with interest", "https://finance.yahoo.com/quote/EMB/"],
    ["Central Bank of the Dominican Republic, EMBI Global Diversified spread", "https://www.bancentral.gov.do/"],
    ["MSCI market classification (currency lists)", "https://www.msci.com/indexes/index-resources/market-classification"],
    ["Loomis Sayles, Frontier Emerging Markets Debt (J.P. Morgan NEXGEM country list)", "https://www.loomissayles.com/"],
]


def lambda_handler(event, context):
    r = run(event, datetime.now(timezone.utc))
    print(json.dumps(r, default=str)[:3500])
    return r
