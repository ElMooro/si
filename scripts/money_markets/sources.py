"""Every money market figure, read from the office that publishes it.  {id: {YYYY-MM-DD: value}}; monthly figures stand on the month's first day.

Banks and engines JustHodl already has are read, not copied: money fund flows, what the funds hold (SEC filings), the Fed's own lending, the dealer
survey repo rate since 1998, the central banks' policy rates.  A source that doesn't answer keeps its last good copy (private money-markets-bank/v1/)
and the page says how old that is.  No paid source is asked."""
import csv
import datetime as dt
import gzip
import io
import json
import os
import re
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(HERE, "..", "boom_signs"), os.path.join(HERE, "..", "..", "aws", "shared")]
import store as S  # noqa: E402

BANK = "money-markets-bank/v1/"
WEB = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}
CP = {"fin": "RIFSPPFAAD%sNB", "nf": "RIFSPPNAAD%sNB", "a2": "RIFSPPNA2P2D%sNB", "ab": "RIFSPPAAAD%sNB"}
TERMS = ("01", "07", "15", "30", "60", "90")
FRED = ("SOFR SOFR1 SOFR25 SOFR75 SOFR99 SOFRVOL DFF EFFRVOL OBFR OBFRVOL IORB IOER RRPONTSYAWARD DFEDTAR DFEDTARU DFEDTARL RRPONTSYD "
        "DTB4WK DTB3 DTB6 DTB1YR COMPOUT FINCP NFINCP ABCOMP DTBSPCKCT1NWW DTBSPCKCT2NWW MKT14MKTAMT MKT59MKTAMT MKT1020MKTAMT MKT2140MKTAMT MKT4180MKTAMT MKTGT80MKTAMT "
        "TEDRATE DED3 DCD90 IR3TIB01USM156N LTDACBW027SBOG DPSACBW027SBOG WRESBAL TOTRESNS WTREGEN SNDR NDR3MCD NDR12MCD MMNDR AMERIBOR AMBOR30T AMBOR90T "
        "IUDSOIA USREC").split() + [p % t for p in CP.values() for t in TERMS]
ENDED = {"IOER", "DFEDTAR", "TEDRATE", "DED3", "DCD90"}                       # closed series: read once, kept
OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_FINMARK,4.0/.M.IR3TIB+IRSTCI.PA.....?startPeriod=%s&dimensionAtObservation=AllDimensions&format=csvfile"
TODAY = dt.date.today


def ask(url, timeout=60, tries=3):
    return S.web(url, timeout, WEB, tries)


def text(url, **k):
    b = ask(url, **k)
    return (gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b).decode("utf-8-sig", "replace")


def num(x):
    try:
        v = float(str(x).replace(",", ""))
        return v if v == v else None
    except ValueError:
        return None


def iso(s):
    """'31-Dec-2026', '24 Dec 2026', '12/31/2026', '31/12/2026' with its own pattern -> 2026-12-31"""
    for f in ("%Y-%m-%d", "%d-%b-%Y", "%d %b %Y", "%m/%d/%Y"):
        try:
            return dt.datetime.strptime(s.strip(), f).strftime("%Y-%m-%d")
        except ValueError:
            pass
    return None


# ---- readers: pure, tested on saved answers -------------------------------------------------------------------------------------------
def fred_rows(doc):
    return {o["date"]: float(o["value"]) for o in doc["observations"] if o["value"] not in (".", "")}


def ecb(body):
    return {r["TIME_PERIOD"]: float(r["OBS_VALUE"]) for r in csv.DictReader(io.StringIO(body)) if num(r["OBS_VALUE"]) is not None}


def buba(body):
    out = {}
    for ln in body.splitlines():
        p = ln.split(";")
        if re.match(r"\d{4}-\d\d-\d\d$", p[0]) and len(p) > 1 and num(p[1].replace(",", ".")) is not None:
            out[p[0]] = float(p[1].replace(",", "."))
    return out


def boj(body):
    out = {}
    for r in csv.reader(io.StringIO(body)):
        if len(r) >= 8 and r[0] == "STRDCLUCON" and num(r[7]) is not None:
            out["%s-%s-%s" % (r[6][:4], r[6][4:6], r[6][6:8])] = float(r[7])
    return out


def snb(body):
    out = {}
    for r in csv.reader(io.StringIO(body), delimiter=";"):
        if len(r) == 3 and r[1] in ("SARON", "LZ") and num(r[2]) is not None:
            out.setdefault(r[1], {})[r[0]] = float(r[2])
    return out


def boc(doc):
    out = {}
    for o in doc["observations"]:
        for k, v in o.items():
            if k != "d" and num(v.get("v")) is not None:
                out.setdefault(k, {})[o["d"]] = float(v["v"])
    return out


def rba(body):
    """the table's own titles say which column is which"""
    rows = list(csv.reader(io.StringIO(body)))
    head = next(r for r in rows if r and r[0] == "Title")
    want = {"over": "Interbank Overnight Cash Rate", "m3": "EOD 3-month BABs/NCDs", "ois": "3-month OIS", "policy": "Cash Rate Target"}
    col = {k: head.index(n) for k, n in want.items() if n in head}
    out = {k: {} for k in col}
    for r in rows:
        d = iso(r[0]) if r else None
        if d:
            for k, c in col.items():
                if c < len(r) and num(r[c]) is not None:
                    out[k][d] = float(r[c])
    return out


def norges(body):
    out = {}
    for r in csv.DictReader(io.StringIO(body), delimiter=";"):
        if r.get("INSTRUMENT_TYPE") == "NOWA" and r.get("TENOR") == "ON" and r.get("UNIT_MEASURE") == "R" and num(r["OBS_VALUE"]) is not None:
            out[r["TIME_PERIOD"]] = float(r["OBS_VALUE"])
    return out


def cnb(body):
    """Prague's fixings: a pair of columns (bid, offer) for every term; the offer is PRIBOR"""
    ls = body.strip().splitlines()
    terms = [t for t in ls[0].split("|") if t.strip()]
    i, j = 2 + 2 * terms.index("1 day"), 2 + 2 * terms.index("3 months")
    out = {"over": {}, "m3": {}}
    for ln in ls[2:]:
        p = ln.split("|")
        d = iso(p[0])
        if d and len(p) > j:
            for k, c in (("over", i), ("m3", j)):
                if num(p[c]) is not None:
                    out[k][d] = float(p[c])
    return out


def shibor(doc):
    out = {"over": {}, "m3": {}}
    for r in doc.get("records") or []:
        for k, c in (("over", "ON"), ("m3", "3M")):
            if num(r.get(c)) is not None:
                out[k][r["showDateCN"]] = float(r[c])
    return out


def sgs(rows):
    return {"%s-%s-%s" % (r["data"][6:], r["data"][3:5], r["data"][:2]): float(r["valor"]) for r in rows if num(r["valor"]) is not None}


def hkma(doc):
    out = {"over": {}, "m3": {}}
    for r in doc["result"]["records"]:
        for k, c in (("over", "ir_overnight"), ("m3", "ir_3m")):
            if num(r.get(c)) is not None:
                out[k][r["end_of_day"]] = float(r[c])
    return out


def oecd(body):
    out = {}
    for r in csv.DictReader(io.StringIO(body)):
        v = num(r["OBS_VALUE"])
        if v is not None:
            out.setdefault(("o3:" if r["MEASURE"] == "IR3TIB" else "o0:") + r["REF_AREA"], {})[r["TIME_PERIOD"] + "-01"] = v
    return out


def bills(body):
    """the Treasury's own closing bill rates, every maturity it sells (discount basis, like commercial paper)"""
    out = {}
    for r in csv.DictReader(io.StringIO(body)):
        d = iso(r["Date"])
        for k, v in r.items():
            m = re.match(r"(\d+) WEEKS BANK DISCOUNT", k or "")
            if m and d and num(v) is not None:
                out.setdefault("b:" + m.group(1), {})[d] = float(v)
    return out


def nyfed(doc):
    return {r["effectiveDate"]: float(r["percentRate"]) for r in doc["refRates"] if r.get("percentRate") is not None}


# ---- askers: each gets its last good copy and gives the new one -----------------------------------------------------------------------
def since(old, back=75, first="1990-01-01"):
    """from when to ask: everything the first time, then the last weeks again (sources revise)"""
    last = max((max(v) for v in old.values() if v), default=None)
    return first if not last else (dt.date.fromisoformat(last) - dt.timedelta(days=back)).isoformat()


def merge(old, new):
    out = {k: dict(v) for k, v in old.items()}
    for k, v in new.items():
        out.setdefault(k, {}).update(v)
    return out


def get_fred(old):
    out, bad = {}, []

    def one(i):
        have = old.get(i) or {}
        if i in ENDED and have:
            return i, {}
        q = {"series_id": i, "observation_start": since({i: have}, 75, "1950-01-01")}
        return i, fred_rows(S.fred("series/observations", **q))
    with ThreadPoolExecutor(4) as ex:
        for f in [ex.submit(one, i) for i in FRED]:
            try:
                i, v = f.result()
                out[i] = v
            except Exception as e:  # noqa: BLE001
                bad.append(str(e)[:60])
    if len(bad) > len(FRED) // 3:
        raise RuntimeError("FRED refused %d of %d: %s" % (len(bad), len(FRED), bad[0]))
    return merge(old, out)


def get_bills(old):
    out = {}
    y = TODAY().year
    for k in ([y - 1] if not old or TODAY().month < 3 else []) + [y]:
        try:
            out = merge(out, bills(text("https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/%d/all?type=daily_treasury_bill_rates&field_tdr_date_value=%d&page&_format=csv" % (k, k))))
        except Exception:  # noqa: BLE001
            if k != y or TODAY().timetuple().tm_yday > 7:                   # the new year's file starts with its first trading day
                raise
    return merge(old, out)


def get_nyfed(old):
    out = {}
    for k in ("tgcr", "bgcr"):
        a = since({k: old.get(k) or {}}, 30, "2018-04-01")
        out[k] = nyfed(json.loads(text("https://markets.newyorkfed.org/api/rates/secured/%s/search.json?startDate=%s&endDate=%s" % (k, a, TODAY().isoformat()))))
    return merge(old, out)


def get_euro(old):
    a = since({k: v for k, v in old.items() if k == "over"}, 60, "2019-10-01")
    out = {"over": ecb(text("https://data-api.ecb.europa.eu/service/data/EST/B.EU000A2X2A25.WT?format=csvdata&detail=dataonly&startPeriod=" + a)),
           "policy": ecb(text("https://data-api.ecb.europa.eu/service/data/FM/D.U2.EUR.4F.KR.DFR.LEV?format=csvdata&detail=dataonly&startPeriod=" + (a if old else "1999-01-01")))}
    b = since({k: v for k, v in old.items() if k == "m3"}, 60, "1998-12-30")
    out["m3"] = buba(text("https://api.statistiken.bundesbank.de/rest/data/BBIG1/D.D0.EUR.MMKT.EURIBOR.M03.BID._Z?format=csv&startPeriod=" + b))
    return merge(old, out)


def get_japan(old):
    a = since(old, 60, "1998-01-01")
    return merge(old, {"over": boj(text("https://www.stat-search.boj.or.jp/api/v1/getDataCode?format=csv&lang=en&db=FM01&code=STRDCLUCON&startDate=" + a[:4] + a[5:7]))})


def get_swiss(old):
    q = snb(text("https://data.snb.ch/api/cube/snbgwdzid/data/csv/en?fromDate=" + since(old, 60, "1999-06-01")))
    return merge(old, {"over": q.get("SARON", {}), "policy": q.get("LZ", {})})


def get_canada(old):
    a = since(old, 60, "1997-01-01")
    q = boc(json.loads(text("https://www.bankofcanada.ca/valet/observations/AVG.INTWO,V39079/json?start_date=" + a)))
    t = boc(json.loads(text("https://www.bankofcanada.ca/valet/observations/V80691344/json?start_date=" + a)))
    return merge(old, {"over": q.get("AVG.INTWO", {}), "policy": q.get("V39079", {}), "bill": t.get("V80691344", {})})


def get_australia(old):
    return merge(old, rba(text("https://www.rba.gov.au/statistics/tables/csv/f1-data.csv")))


def get_sweden(old):
    a = since(old, 40, "2021-09-01")
    return merge(old, {"over": {r["date"]: float(r["rate"]) for r in json.loads(text("https://api.riksbank.se/swestr/v1/all/SWESTR?fromDate=" + a)) if r.get("rate") is not None}})


def get_norway(old):
    return merge(old, {"over": norges(text("https://data.norges-bank.no/api/data/SHORT_RATES/B.NOWA.ON.R?format=csv&locale=en&startPeriod=" + since(old, 40, "2011-09-01")))})


def get_czech(old):
    out, y = {}, TODAY().year
    for k in range(2000 if not old else y - (TODAY().month < 3), y + 1):
        try:
            out = merge(out, cnb(text("https://www.cnb.cz/en/financial-markets/money-market/pribor/fixing-of-interest-rates-on-interbank-deposits-pribor/year.txt?year=%d" % k)))
        except Exception:  # noqa: BLE001
            if k != y:                                                      # the new year's file starts with its first fixing
                raise
    return merge(old, out)


def get_china(old):
    a = max(since(old, 30, "2026-01-01"), (TODAY() - dt.timedelta(days=360)).isoformat())
    return merge(old, shibor(json.loads(text("https://www.chinamoney.com.cn/ags/ms/cm-u-bk-shibor/ShiborHis?lang=en&startDate=%s&endDate=%s" % (a, TODAY().isoformat())))))


def get_brazil(old):
    a = dt.date.fromisoformat(since(old, 40, "1996-01-01"))
    out = {}
    while a <= TODAY():                                                     # ten years a question at most
        b = min(TODAY(), a + dt.timedelta(days=3600))
        out.update(sgs(json.loads(text("https://api.bcb.gov.br/dados/serie/bcdata.sgs.1178/dados?formato=json&dataInicial=%s&dataFinal=%s" % (a.strftime("%d/%m/%Y"), b.strftime("%d/%m/%Y"))))))
        a = b + dt.timedelta(days=1)
    return merge(old, {"over": out})


def get_hongkong(old):
    out, n = {"over": {}, "m3": {}}, 0
    want = 60 if old else 9000
    while n < want:
        q = hkma(json.loads(text("https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/hk-interbank-ir-daily?segment=hibor.fixing&pagesize=%d&offset=%d&sortby=end_of_day&sortorder=desc" % (min(1000, want), n))))
        out = merge(out, q)
        n += 1000
        if len(q["over"]) < 900:
            break
    return merge(old, out)


def get_oecd(old):
    return merge(old, oecd(text(OECD % ("%d-01" % (TODAY().year - 2) if old else "1957-01"), timeout=150)))


def get_funds(old):
    """what the money funds hold, pay and lend, from every month of SEC filings already read; a month read once is kept"""
    s = S.s3()
    pre = "data/warm/sec-datasets/derived/nmfp/"
    keys = [x["Key"] for p in s.get_paginator("list_objects_v2").paginate(Bucket=S.BUCKET, Prefix=pre) for x in p.get("Contents", [])]
    out = dict(old)
    new = sorted(k for k in keys if k[len(pre):][:7] not in out or k == max(keys))

    def one(k):
        q = S.doc(k)
        return q["month"], {"n": q["funds"], "net": q.get("net_assets_ex_feeders"), "types": q["by_type"], "hold": [[h["category"], h["value"]] for h in q["holdings"]], "repo": {a: q["repo"].get(a) for a in ("total", "treasury", "via_ficc", "federal_reserve")},
                            "lent": q["repo"]["counterparties"][:12], "unsecured": [q["unsecured"]["total"], q["unsecured"]["issuers"][:12]]}
    with ThreadPoolExecutor(8) as ex:
        out.update(dict(ex.map(one, new)))
    return out


SRC = {"fred": ("Federal Reserve, New York Fed and Treasury, through FRED", get_fred), "bills": ("US Treasury, daily bill rates", get_bills), "nyfed": ("New York Fed, tri-party and broad repo rates", get_nyfed),
       "funds": ("SEC filings of every money market fund", get_funds), "oecd": ("OECD, overnight and 3-month rates by country", get_oecd), "EA": ("European Central Bank and Bundesbank", get_euro), "JP": ("Bank of Japan", get_japan),
       "CH": ("Swiss National Bank", get_swiss), "CA": ("Bank of Canada", get_canada), "AU": ("Reserve Bank of Australia", get_australia), "SE": ("Riksbank", get_sweden), "NO": ("Norges Bank", get_norway), "CZ": ("Czech National Bank", get_czech),
       "CN": ("China Foreign Exchange Trade System", get_china), "BR": ("Central Bank of Brazil", get_brazil), "HK": ("Hong Kong Monetary Authority", get_hongkong)}
DOCS = {"flows": "data/money-fund-flows/history.json", "flow_now": "data/money-fund-flows.json", "fedm": "data/fed-buying/money-history.json", "loans": "data/fed-buying/loans.json", "money": "data/fed-buying/money.json",
        "gc": "data/repo-history/GC_SURVEY.json", "policy": "data/central-banks/history.json", "banks": "data/central-banks.json", "spx": "data/quant-tools/spx.json"}


def load(name):
    try:
        return json.loads(S.raw(BANK + "src/" + name + ".json.gz"))
    except Exception as e:  # noqa: BLE001
        if "NoSuchKey" in str(e) or "404" in str(e):
            return {}
        raise


def save(name, d):
    S.s3().put_object(Bucket=S.BUCKET, Key=BANK + "src/" + name + ".json.gz", Body=gzip.compress(json.dumps(d, separators=(",", ":")).encode(), 6), ContentType="application/octet-stream", CacheControl="no-store")


def newest(d):
    return max((max(v) for v in d.values() if isinstance(v, dict) and v and re.match(r"\d{4}-\d\d", max(v))), default=max(d, default=None) if d else None)


def everything(log=print, write=True):
    """(all sources, documents already made, [{k, name, at, newest, ok}])"""
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    def one(k):
        t, box = time.time(), load(k)
        old = box.get("d") or {}
        try:
            d = SRC[k][1](old)
            if sum(map(len, d.values())) < .9 * sum(map(len, old.values())):
                raise RuntimeError("the answer shrank")
            if write:
                save(k, {"at": now, "d": d})
            return k, d, now, None, time.time() - t
        except Exception as e:  # noqa: BLE001
            return k, old, box.get("at"), re.sub(r"https?://\S+", "", str(e))[:90] or type(e).__name__, time.time() - t
    D, state = {}, []
    with ThreadPoolExecutor(16) as ex:
        for k, d, at, err, sec in ex.map(one, SRC):
            D[k] = d
            state.append({"k": k, "name": SRC[k][0], "at": at, "newest": newest(d), "ok": err is None})
            log("%-6s %6.1f s  %d lines, newest %s%s" % (k, sec, len(d), newest(d), "" if err is None else "  KEPT COPY: " + err))
    docs = {}
    for k, key in DOCS.items():
        docs[k] = S.doc(key)
    return D, docs, state
