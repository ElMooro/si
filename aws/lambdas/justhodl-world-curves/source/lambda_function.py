"""justhodl-world-curves - the world's yield curves: every important slope and every important gap between countries.

Khalid, 2026-12-23: "Add another engine for yield curves it should cover all important yields curves worlwide starting from us
yield curves to btp bund to yield curve between different european countries to the important onws for carey trade ... make
sure each have a chart with history dating back to at least 1996".

US slopes since 1962; European countries against Germany and against each other; the gaps the carry trade lives on (10-year,
2-year and overnight), each beside its currency; every country's own curve; and the world as one: how many curves are upside
down.  The arithmetic is in wc_core and wc_build, the lists in wc_catalog, the file readers in wc_read.

Publishers' own numbers only.  Two publishers become one line only where they agree on the months both have (wc_core.join);
nothing is filled in, a day or month one side lacks is left out, and the page marks every join and how often a line is
published.  Reads the warehouse first, then the central banks' open files; keeps every download in a private bank,
world-curves-bank/v1/, so a publisher that does not answer costs a day, not a line.
Writes data/world-curves.json, data/world-curves/spark.json, data/world-curves/h/<ID>.json and
data/warm/world-curves/series.json.gz (search and chart).  Starts nothing, logs no signal."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import wc_build as B
import wc_catalog as K
import wc_core as C
import wc_read as R

ENGINE, VERSION = "justhodl-world-curves", "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, SPARK, LIB = "data/world-curves.json", "data/world-curves/spark.json", "data/warm/world-curves/series.json.gz"
HIST = "data/world-curves/h/%s.json"
WHOLE = "data/world-curves/y/%s.json"                              # a country's yields of every maturity, day by day (compare-graphs.html)
MOF = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/"
BANK = "world-curves-bank/v1/"
PAR = "data/warm/treasury-par/curve.json.gz"
NAT = "data/warm/natstats/%s/series.json.gz"
OFF = "data/warm/official-yields/%s.json"
TE = "data/warm/te-yields/%s-10y.json"
FMP = "data/warm/fmp/historical-price-eod-full/%s.json.gz"
BIS = "data/warm/bis/xru/monthly.json.gz"
SPX = "data/quant-tools/spx.json"
GILT_ALL, GILT_NOW, OIS_ALL = ("data/warm/boe-full/curves/" + x for x in ("glcnominalddata.zip", "latest-yield-curve-data.zip", "oisddata.zip"))
OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_FINMARK,4.0/.M.IRLT+IR3TIB+IRSTCI.PA.....?format=csvfile&dimensionAtObservation=AllDimensions"
BUBA = "https://api.statistiken.bundesbank.de/rest/data/BBSIS/%s.I.ZST.ZI.EUR.S1311.B.A604.R%sXX.R.A.A._Z._Z.A?format=csv"
BDE = "https://www.bde.es/webbe/es/estadisticas/compartido/datos/csv/%s.csv"
ECB_YC = "https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.G_N_%s.SV_C_YM.%s?format=csvdata&detail=dataonly"
ECB_FM = "https://data-api.ecb.europa.eu/service/data/FM/M.U2.EUR.4F.BB.U2_2Y+U2_10Y.YLD?format=csvdata&detail=dataonly"
ECB_IRS = "https://data-api.ecb.europa.eu/service/data/IRS/M.GR.L.L40.CI.0000.EUR.N.Z?format=csvdata&detail=dataonly"
SNB = "https://data.snb.ch/api/cube/rendeiduebd/data/csv/en"
BOC = "https://www.bankofcanada.ca/valet/observations/BD.CDN.2YR.DQ.YLD,BD.CDN.5YR.DQ.YLD,BD.CDN.10YR.DQ.YLD,BD.CDN.LONG.DQ.YLD/csv?start_date=2001-01-01"
STATCAN = "https://www150.statcan.gc.ca/n1/tbl/csv/10100145-eng.zip"
HKMA = "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/efbn/efbn-yield-daily?pagesize=1000&offset=%d"
ICELAND = "https://www.sedlabanki.is/xmltimeseries/Default.aspx?DagsFra=2020-01-01&GroupID=20&Type=xml"
IMF = "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,MFS_IR/KOR+MYS.S13BOND_RT_PT_A_PT.M"
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&api_key=%s"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC?period1=-315619200&period2={}&interval=1d"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
TENORS = ("3M", "6M", "1Y", "2Y", "3Y", "5Y", "7Y", "10Y", "20Y", "30Y")
MUST = ("US2S10S", "US3M10Y", "BTPBUND", "OATBUND", "BONOBUND", "GILTBUND", "CUSJP10", "CUSJP2", "NUSJP", "DE2S10S", "GB2S10S", "JP2S10S", "WINV")


def client():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=32))


def get_raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def get_json(s3, key):
    try:
        return json.loads(get_raw(s3, key))
    except Exception:  # noqa: BLE001
        return None


def put_json(s3, key, doc, encoded=True, age=600):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json" if encoded else "application/gzip", "CacheControl": "max-age=%d" % age}
    if encoded:
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=60, tries=3, headers=None):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers or UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            err = RuntimeError("HTTP %d" % ex.code)                # the address may hold a key: never in a message
            if ex.code in (400, 401, 403, 404):
                break
        except Exception as ex:  # noqa: BLE001
            err = RuntimeError(type(ex).__name__)
        time.sleep(3 * (k + 1))
    raise err


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


# ------------------------------------------------------------------------------------------------ inputs
class Inputs:
    def __init__(self, s3, now, log):
        self.s3, self.now, self.log, self.notes, self.src = s3, now, log, {}, {}

    def kept(self, name, make, every_days=0, good=lambda x: bool(x)):
        """make() when the kept copy is older than `every_days`; the kept copy when that fails"""
        key = BANK + name + ".json.gz"
        old = get_json(self.s3, key) or {}
        if old.get("v") and every_days and old.get("on", "") > (self.now - timedelta(days=every_days)).date().isoformat():
            return old["v"]
        try:
            v = make()
            if not good(v):
                raise ValueError("nothing usable in the answer")
            put_json(self.s3, key, {"on": self.now.date().isoformat(), "v": v}, encoded=False)
            return v
        except Exception as ex:  # noqa: BLE001
            self.notes[name] = "not read today (%s)%s" % (str(ex)[:80], ", kept copy of %s used" % old["on"] if old.get("v") else "")
            return old.get("v")

    def add(self, prefix, rows_by_name):
        for k, rs in (rows_by_name or {}).items():
            if rs:
                self.src[prefix + k] = rs

    # -- the warehouse
    def treasury(self):
        rows = (get_json(self.s3, PAR) or {}).get("rows") or {}
        self.add("par:", {t: C.rows([(d, v.get(t)) for d, v in rows.items()], "D") for t in TENORS})

    def national(self):
        want = {n.split(":", 1)[1]: n.split(":")[0] for q in list(K.Y.values()) + [z for c in B.K_CURVE.values() for z in c.values()] for n in q}
        for slug, p in (("ns-riksbank", "riks"), ("ns-singapore", "sg"), ("ns-south-africa", "za"), ("ns-rba", "rba"), ("ns-taiwan", "twcb")):
            doc = get_json(self.s3, NAT % slug) or {}
            got = 0
            for x in doc.get("series") or []:
                if want.get(x["id"]) == p:
                    f = "E" if p == "sg" else x.get("freq") if x.get("freq") in ("D", "M") else "D"
                    self.src["%s:%s" % (p, x["id"])] = C.rows(x["obs"], f)
                    got += 1
                elif p == "twcb" and x["id"].startswith("AUCTION."):  # Taiwan's Treasury auctions, one series a maturity
                    self.src["twa:" + x["id"][8:]] = x["obs"]
            if not got:
                self.notes[slug] = "nothing read from the warehouse"
        old = (get_json(self.s3, BANK + "rba_before_2013.json.gz") or {}).get("v") or {}
        for i, rs in old.items():                                  # the Reserve Bank's own older workbook, kept once
            now = self.src.get("rba:" + i) or []
            self.src["rba:" + i] = [x for x in rs if not now or x[0] < now[0][0]] + now

    def closes(self):
        names = sorted({n[3:] for q in K.Y.values() for n in q if n.startswith("tv:")} | {"%s-%s" % (c.lower(), t.lower()) for c in K.NAMES for t in TENORS})
        with ThreadPoolExecutor(24) as pool:
            for n, doc in zip(names, pool.map(lambda n: get_json(self.s3, OFF % (n + "-tv")), names)):
                rs = R.tv(doc)
                if rs:
                    self.src["tv:" + n] = rs
        self.src["twcl:2"] = self.src.get("tv:tw-2y") or []
        for t in ("2", "10", "30"):
            self.src["mof:" + t] = R.tv(get_json(self.s3, OFF % ("jp-%sy-mof" % t)))
        self.src["te:italy"] = R.tv(get_json(self.s3, TE % "italy"))

    def england(self):
        """the Bank of England's own workbooks: the archive when it changes, the running month every day"""
        def tag(key):
            try:
                return self.s3.head_object(Bucket=BUCKET, Key=key)["ETag"]
            except Exception:  # noqa: BLE001
                return None
        for name, key, whole in (("gilts", GILT_ALL, R.boe_zip), ("ois", OIS_ALL, R.boe_ois)):
            bank = get_json(self.s3, BANK + name + ".json.gz") or {"tag": None, "v": {}}
            t, before, was = tag(key), len(bank["v"]), bank["tag"]
            try:
                if t and t != bank["tag"]:
                    raw = get_raw(self.s3, key)
                    bank["v"].update(whole(raw, True) if name == "gilts" and bank["v"] else whole(raw))
                    bank["tag"] = t
                now = get_raw(self.s3, GILT_NOW)
                bank["v"].update(R.boe_zip(now) if name == "gilts" else R.boe_ois(now))
            except Exception as ex:  # noqa: BLE001
                self.notes["bank of england " + name] = str(ex)[:90]
            if len(bank["v"]) != before or bank["tag"] != was:
                put_json(self.s3, BANK + name + ".json.gz", bank, encoded=False)
            v = bank["v"]
            if name == "ois":
                self.src["boe:ois3"] = C.rows(list(v.items()), "D")
            else:
                for m in ("1", "2", "3", "5", "7", "10", "20", "25", "30"):
                    self.src["boe:" + m] = C.rows([(d, q.get(m)) for d, q in v.items()], "D")

    # -- the publishers
    def publishers(self):
        def buba():
            out = {}
            for f in "DM":
                for y in ("01", "02", "03", "05", "07", "10", "20", "30"):
                    out[f + y] = R.bundesbank(http(BUBA % (f, y)), "D" if f == "D" else "E")
            return out

        def tables():
            out = {}
            for t in ("be2632", "be2633", "be2634", "be2635", "be2636", "ti_1_3"):
                out.update(R.bde(http(BDE % t)))
            want = {n[4:] for q in list(K.Y.values()) + [z for c in B.K_CURVE.values() for z in c.values()] for n in q if n.startswith("bde:")}
            return {k: v for k, v in out.items() if k in want}

        def ecb():
            out = {}
            for tag, n, ask in (("A", "AAA", "+".join("SR_" + t for t in TENORS)), ("C", "ALL", "SR_2Y+SR_10Y")):
                for k, v in R.ecb(http(ECB_YC % (tag, ask), 150), "D").items():
                    out["YC.%s.%s" % (n, k.rsplit("SR_", 1)[1].rstrip("Y"))] = v
            out.update(R.ecb(http(ECB_FM), "M"))
            out.update(R.ecb(http(ECB_IRS), "M"))
            return out

        def bank_of_canada():
            return R.boc(http(BOC))

        def hong_kong():
            recs = []
            for k in range(14):                                    # a thousand days to an answer
                q = ((json.loads(http(HKMA % (1000 * k))) or {}).get("result") or {}).get("records") or []
                recs += q
                if len(q) < 1000:
                    break
            return {k: v for k, v in R.hkma(recs).items() if k in ("91d", "2y")}

        jobs = {"oecd": ("oecd:", lambda: {"%s:%s" % k: v for k, v in R.oecd(http(OECD, 150)).items() if k[0] in set(K.ISO.values())}, 0, lambda v: len(v) > 80),
                "bundesbank": ("buba:", buba, 0, lambda v: len(v) == 16 and all(v.values())), "banco_de_espana": ("bde:", tables, 0, lambda v: len(v) >= 20), "ecb": ("ecb:", ecb, 0, lambda v: len(v) >= 6),
                "snb": ("snb:", lambda: R.snb(http(SNB)), 3, lambda v: len(v.get("10") or []) > 5000), "bank_of_canada": ("boc:", bank_of_canada, 0, lambda v: len(v) == 4),
                "statistics_canada": ("sc:", lambda: R.statcan(http(STATCAN, 150), {"v80691322", "v80691326", "v80691327"}), 36500, lambda v: len(v) == 3),
                "iceland": ("isl:", lambda: R.sedlabanki(http(ICELAND, 120), K.ISLAND), 0, lambda v: len(v) == len(K.ISLAND) and len(v["2"]) > 1500),
                "ministry_of_finance": ("mofa:", lambda: R.mof(http(MOF + "historical/jgbcme_all.csv", 90), http(MOF + "jgbcme.csv", 40)), 0, lambda v: len(v.get("10") or []) > 9000), "hkma": ("hk:", hong_kong, 3, lambda v: len(v.get("2y") or []) > 3000), "imf": ("imf:", lambda: R.imf(http(IMF, 90, headers={"User-Agent": "JustHodl/1.0", "Accept": "application/xml"}), {"KOR", "MYS"}), 6, lambda v: len(v) == 2)}
        with ThreadPoolExecutor(5) as pool:
            got = {n: pool.submit(self.kept, n, j[1], j[2], j[3]) for n, j in jobs.items()}
            for n, f in got.items():
                self.add(jobs[n][0], f.result())

    def fred(self):
        """what only FRED keeps: US yields before 1990, recession months, older exchange rates"""
        ids = ["DGS3MO", "DGS1", "DGS2", "DGS5", "DGS10", "DGS30", "DTB3", "DGS6MO", "DGS3", "DGS7", "DGS20", "USREC"] + [x for x, _s in K.FX.values() if not x.startswith("bis:")]
        key = {}

        def one(i):
            if not key:
                key["k"] = fred_key()
            return [[o["date"], float(o["value"])] for o in json.loads(http(FRED % (i, key["k"]), 60)).get("observations") or [] if o.get("value") not in (None, "", ".")]
        out = {}
        for i in ids:                                              # one at a time: the free lane has a pace
            early = i.startswith("DGS") or i == "DTB3"
            out[i] = self.kept("fred/" + i, lambda i=i: one(i), 30 if early else 0, lambda v: len(v) > 300) or []
            time.sleep(0.15)
        for i in ids[:11]:
            rs = C.rows(out[i], "D")
            self.src["fred:" + i] = R.bill_as_bond(rs) if i == "DTB3" else rs
        return out

    def currencies(self, fred):
        """{currency: [[day, dollars for one unit]]}: the Federal Reserve's or the BIS's rates, then daily closes"""
        areas = (get_json(self.s3, BIS) or {}).get("areas") or {}
        codes = [c for c in K.FX]

        def closes(c):
            for k, flip in (("USD" + c, True), (c + "USD", False)):
                q = get_json(self.s3, FMP % k)
                v = sorted({r["date"]: r["close"] for r in q or [] if C.fin(r.get("close")) and r["close"] > 0}.items())
                if len(v) > 500:
                    return [[d, 1 / x if flip else x] for d, x in v]
            return []
        with ThreadPoolExecutor(10) as pool:
            day = dict(zip(codes, pool.map(closes, codes)))
        out = {"USD": []}
        for c, (i, sign) in K.FX.items():
            if i.startswith("bis:"):
                q = (areas.get(i[4:]) or {}).get("E") or {}
                old = [[C.month_end(d[:7]), 1 / v] for d, v in zip(q.get("d") or [], q.get("v") or []) if C.fin(v) and v > 0]
            else:
                old = [[d, 1 / v if sign == 1 else v] for d, v in fred.get(i) or [] if v > 0]
            new = day.get(c) or []
            if old and new:
                last = [v for d, v in old if d <= new[-1][0]]
                if last and abs(last[-1] / next((v for d, v in reversed(new) if d <= old[-1][0]), last[-1]) - 1) > 0.05:
                    self.notes["currency " + c] = "the two publishers differ, only the central bank's rate is used"
                    new = []
                elif C.gap_days(old[-1][0], new[-1][0]) < 40 and not i.startswith("bis:"):
                    new = [x for x in new if x[0] > old[-1][0]]    # the Federal Reserve's daily rate, then the closes it has not published yet
            cut = new[0][0] if new else "9999"
            out[c] = [x for x in old if x[0] < cut] + new
            if not out[c]:
                self.notes["currency " + c] = "no rate"
        return out

    def stocks(self):
        def monthly():
            v = json.loads(http(YAHOO.format(int(self.now.timestamp())), 40))["chart"]["result"][0]
            out = {}
            for t, p in zip(v["timestamp"], v["indicators"]["quote"][0]["close"]):
                if C.fin(p) and p > 0:                             # the month keeps its last close
                    out[(datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=t)).strftime("%Y-%m")] = round(p, 2)
            return [[C.month_end(m), v_] for m, v_ in sorted(out.items())]
        old = self.kept("gspc_monthly", monthly, 6, lambda v: len(v) > 700) or []
        q = get_json(self.s3, SPX) or {}
        day = [[d, c] for d, c in zip(q.get("d") or [], q.get("c") or [])]
        return [x for x in old if not day or x[0] < day[0][0]] + day


def bands(usrec):
    """[[first month, last month]] of every US recession"""
    out, on = [], False
    for d, v in usrec:
        if v >= 0.5:
            if on:
                out[-1][1] = d[:7]
            else:
                out.append([d[:7], d[:7]])
        on = v >= 0.5
    return out


def run(event, now, log=print):
    t0, s3 = time.time(), client()
    q = Inputs(s3, now, log)
    with ThreadPoolExecutor(7) as pool:
        todo = {n: pool.submit(getattr(q, n)) for n in ("treasury", "national", "closes", "england", "publishers", "fred", "stocks")}
        got = {}
        for n, f in todo.items():
            got[n] = f.result()
            log("%s read at %.0f s" % (n, time.time() - t0))
    fred = got["fred"]
    fx = q.currencies(fred)
    rec = [b for b in bands(fred.get("USREC") or []) if b[1] >= "1953"]
    doc, hist, spark, lib = B.build(q.src, fx, got["stocks"], [b[0] for b in rec], now.isoformat(timespec="seconds"))
    missing = [k for k in MUST if k not in hist]
    stale = [x["id"] for x in doc["lines"] if x["id"] in MUST and x["stale"]]
    log("built %d lines at %.0f s; notes %s %s" % (len(hist), time.time() - t0, q.notes, doc["build_notes"]))
    if missing:
        raise RuntimeError("no figure for %s" % missing)           # the last good page stays
    whole = B.whole_curves(q.src, now.date().isoformat())
    doc["whole"] = [[c, w["from"], w["m"]] for c, w in whole.items()]
    doc.update(engine=ENGINE, version=VERSION, notes=q.notes, bands=rec, sources=SOURCES)
    out = {"ok": True, "as_of": doc["as_of"], "count": doc["count"], "read": doc["read"], "late": doc["late"], "stale": [x["id"] for x in doc["lines"] if x["stale"]], "must_stale": stale, "notes": q.notes, "build_notes": doc["build_notes"], "whole": {c: [w["from"], len(w["gap"]), "/".join(w["m"])] for c, w in whole.items()}}
    if (event or {}).get("dry"):
        return dict(out, dry=True, seconds=round(time.time() - t0, 1))
    with ThreadPoolExecutor(16) as pool:                           # the charts' files first, the page's document last
        size = sum(pool.map(lambda k: put_json(s3, HIST % k, hist[k], age=1800), hist))
        size2 = sum(pool.map(lambda k: put_json(s3, WHOLE % k, whole[k], age=1800), whole))
    sizes = {"h": size, "whole": size2, "spark": put_json(s3, SPARK, spark, age=1800), "lib": put_json(s3, LIB, lib, encoded=False), "doc": put_json(s3, DOC, doc)}
    log("wrote %s in %.0f s" % (sizes, time.time() - t0))
    return dict(out, bytes=sizes, seconds=round(time.time() - t0, 1))


SOURCES = [
    ["US Treasury, par yield curve since 1990", "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/TextView?type=daily_treasury_yield_curve"],
    ["FRED, constant maturity yields before 1990, 3-month bills, recessions, exchange rates (Board of Governors H.15, H.10; NBER)", "https://fred.stlouisfed.org/"],
    ["Deutsche Bundesbank, zero curve of German government securities", "https://www.bundesbank.de/en/statistics/money-and-capital-markets/interest-rates-and-yields"],
    ["Banco de España, government yields by country (Boletín Estadístico, chapter 26)", "https://www.bde.es/webbe/en/estadisticas/"],
    ["Sveriges Riksbank, Swedish and international government bonds", "https://www.riksbank.se/en-gb/statistics/interest-rates-and-exchange-rates/"],
    ["OECD, financial market statistics (10-year, 3-month and overnight rates)", "https://data-explorer.oecd.org/"],
    ["European Central Bank, euro area yield curves and benchmark yields", "https://data.ecb.europa.eu/"],
    ["Bank of England, yield curves (gilts and overnight swaps)", "https://www.bankofengland.co.uk/statistics/yield-curves"],
    ["Japan Ministry of Finance, government bond yields", "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/"],
    ["Bank of Canada and Statistics Canada, benchmark bond yields", "https://www.bankofcanada.ca/rates/interest-rates/canadian-bonds/"],
    ["Reserve Bank of Australia, capital market yields (F2)", "https://www.rba.gov.au/statistics/tables/"],
    ["Swiss National Bank, Confederation bond yields", "https://data.snb.ch/en"],
    ["Hong Kong Monetary Authority, Exchange Fund Bills and Notes", "https://apidocs.hkma.gov.hk/"],
    ["Singapore Department of Statistics; South African Reserve Bank", "https://tablebuilder.singstat.gov.sg/"],
    ["Central Bank of the Republic of China (Taiwan), Treasury auctions since 2005, the 10-year since 1994, money market rates", "https://cpx.cbc.gov.tw/"],
    ["Central Bank of Iceland, constant-maturity Treasury bond yields since 2020", "https://cb.is/statistics/market-securities"],
    ["International Monetary Fund, interest rates (Korea before 2000, Malaysia)", "https://data.imf.org/"],
    ["Trading Economics, Italian 10-year daily closes since 1991 (kept in the warehouse)", "https://tradingeconomics.com/italy/government-bond-yield"],
    ["TradingView, daily closes where the official number comes monthly", "https://www.tradingview.com/markets/bonds/"],
]


def lambda_handler(event, context):
    r = run(event, datetime.now(timezone.utc))
    print(json.dumps(r, default=str)[:6000])
    return r
