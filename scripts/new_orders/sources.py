"""Every new orders series, read from the office that publishes it.  {id: {YYYY-MM: value}}; quarterly figures stand on the quarter's last month.

A source that doesn't answer keeps its last good copy (private new-orders-bank/v1/), and the page says how old that is.  No paid source is asked."""
import csv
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
import cbi  # noqa: E402
import china  # noqa: E402
import store as S  # noqa: E402

BANK = "new-orders-bank/v1/"
PRIVATE = "justhodl-ai-857687956942"
M3 = ("AMTM", "AMDM", "A31S", "A31A", "A31C", "AANM", "A32S", "A33S", "A33C", "A33D", "A33E", "A33H", "A33I", "A33M", "A34S", "A34H", "A34K", "A34X", "ACRP", "A35S", "A35A", "A35B", "A35C", "A36S", "AMVP", "ABTP", "ANAP", "ADAP",
      "A36Z", "A37S", "ATGP", "ACMS", "ADEF", "AITI", "ACDG", "ACOG", "ATCG", "ANDE", "ADXT", "ADXD", "AMXT", "AMXD")
FRED = {"DGORDER": "1992", "NEWORDER": "1992", "NOCDFSA066MSFRBPHI": "1968", "NOFDFSA066MSFRBPHI": "1968", "UOCDFSA066MSFRBPHI": "1968", "NOCDISA066MSFRBNY": "2001", "NOFDISA066MSFRBNY": "2001", "NOBNDIF066MSFRBPHI": "2011", "SOANDI": "1967",
        "AMNMNO": "1992", "USREC": "1910", "PCUOMFGOMFG": "1984", "WPSFD41312": "1980", "PCU331331": "1984", "PCU332332": "1984", "PCU333333": "2003", "PCU334334": "2003", "PCU335335": "2003", "PCU336336": "2003", "PCU337337": "1984", "PCU339339": "2003", "IPMAN": "1972", "MANEMP": "1939", "INDPRO": "1919"}
OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_BTS,4.0/..OB+OI+XR.PB.C.....?startPeriod=1955&dimensionAtObservation=AllDimensions&format=csvfile"
Q = {"Q1": "03", "Q2": "06", "Q3": "09", "Q4": "12"}


def ask(url, body=None, timeout=90):
    r = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(), headers=dict(S.UA, **({"Content-Type": "application/json"} if body is not None else {})))
    for k in range(3):
        try:
            with urllib.request.urlopen(r, timeout=timeout) as f:
                return f.read()
        except Exception:  # noqa: BLE001
            if k == 2:
                raise
            time.sleep(5 * (k + 1))


def num(x):
    try:
        return float(str(x).replace(",", ""))
    except ValueError:
        return None


# ---- readers: pure, tested on saved answers -------------------------------------------------------------------------------------------
def oecd(text):
    """ISO3:ob (order books), ISO3:oi (orders this month), ISO3:xr (export orders); the monthly series where a country has both"""
    out, freq = {}, {}
    for r in csv.DictReader(io.StringIO(text)):
        v = num(r["OBS_VALUE"])
        if v is None or r["ACTIVITY"] != "C":
            continue
        k = r["REF_AREA"] + ":" + r["MEASURE"].lower()
        f = r["FREQ"]
        t = r["TIME_PERIOD"] if f == "M" else r["TIME_PERIOD"][:5] + Q[r["TIME_PERIOD"][5:]]
        out.setdefault(k + "/" + f, {})[t] = v
    best = {}
    for k in {x[:-2] for x in out}:
        m, q = out.get(k + "/M"), out.get(k + "/Q")
        use = "M" if m and (not q or max(m) >= max(q)[:4]) else "Q"
        best[k], freq[k] = out[k + "/" + use], use
    return best, freq


def statcan(doc):
    """Canada: new and unfilled orders, manufacturing, seasonally adjusted, C$ million"""
    out = {}
    for x in doc:
        o = x.get("object") or {}
        k = {"2.2.1": "CAN:orders", "3.2.1": "CAN:backlog", "1.2.1": "CAN:sales", "2.2.2": "CAN:nondurable"}.get(".".join(str(o.get("coordinate", "")).split(".")[1:4]))
        if k:
            out[k] = {p["refPer"][:7]: float(p["value"]) / 1000 for p in o["vectorDataPoint"] if p.get("value") is not None}
    return out


def ons(body):
    """UK: new orders in construction, all new work, volume seasonally adjusted, 2024 = 100"""
    import openpyxl
    rows = list(openpyxl.load_workbook(io.BytesIO(body), read_only=True, data_only=True)["Table 1"].iter_rows(values_only=True))
    h = next(r for r in rows if r and str(r[0]).strip() == "Time period")
    at = next(i for i, x in enumerate(h) if re.match(r"(?i)all new work|all work", re.sub(r"\s+", " ", str(x or "")).strip()))
    out = {}
    for r in rows:
        m = re.match(r"(Jan|Apr|Jul|Oct)\w* to \w+ (\d{4})", str(r[0] or "").strip()) if r else None
        if m and isinstance(r[at], (int, float)):
            out["%s-%s" % (m.group(2), {"Jan": "03", "Apr": "06", "Jul": "09", "Oct": "12"}[m.group(1)])] = float(r[at])
    return {"GBR:construction": out}


def buba(text):
    out = {}
    for line in text.splitlines():
        p = line.split(",")
        if re.match(r"\d{4}-\d\d$", p[0]) and num(p[1]) is not None:
            out[p[0]] = num(p[1])
    return out


def moea(text):
    """Taiwan: export orders by where they come from, US$ million"""
    W = {"00": "TWN:orders", "01": "TWN:usa", "04": "TWN:japan", "05": "TWN:china", "16": "TWN:asean", "17": "TWN:europe", "18": "TWN:other"}
    out = {}
    for r in csv.reader(io.StringIO(text)):
        if len(r) >= 5 and r[1] in W and re.match(r"\d{5}$", r[3]) and num(r[4]) is not None:
            out.setdefault(W[r[1]], {})["%d-%s" % (1911 + int(r[3][:3]), r[3][3:])] = num(r[4])
    return out


def pxweb(doc, pick=0):
    """{(keys without the month): {month: value}} of a statistical office's table"""
    out = {}
    for x in doc["data"]:
        t = next(k for k in x["key"] if re.match(r"\d{4}M\d\d$", k))
        v = num(x["values"][pick])
        if v is not None:
            out.setdefault(tuple(k for k in x["key"] if k != t), {})[t.replace("M", "-")] = v
    return out


def splice(old, new):
    """the older series brought to the newer one's level over their first shared year"""
    both = sorted(set(old) & set(new))[:12]
    if not both:
        return new
    f = sum(new[m] for m in both) / sum(old[m] for m in both)
    return dict({m: v * f for m, v in old.items() if m < both[0]}, **new)


def cabinet(doc):
    """Japan: machinery orders, 280 companies, seasonally adjusted, billion yen; machine tools as booked"""
    sa, kinds = doc["sa"], doc["kinds"]
    q = {"JPN:orders": "private_ex_ships", "JPN:core": "core_private_ex_volatile", "JPN:overseas": "overseas", "JPN:all": "total"}
    out = {k: {m: v[c] / 1000 for m, v in sa.items() if v.get(c) is not None} for k, c in q.items()}
    out["JPN:tools"] = {m: v["machine_tools"] / 1000 for m, v in kinds.items() if v.get("machine_tools") is not None}
    return out


# ---- what is asked each day -------------------------------------------------------------------------------------------------------------
def seed():
    with open(os.path.join(HERE, "seed.json")) as f:
        return json.load(f)


def get_oecd(old):
    out, f = oecd(ask(OECD, timeout=150).decode("utf-8-sig"))
    return dict(out, **{"freq": f})


def get_china(old):
    out = dict(seed()["china"], **(old.get("CHN:orders") or {}))
    for page in ("index.html", "index_1.html", "index_2.html"):
        for u in china.links(S.web(china.BASE + page, 60).decode("utf8", "replace"))[:1]:
            out.update(china.read(S.web(u, 60).decode("utf8", "replace")))
            return {"CHN:orders": out}
    raise RuntimeError("no release on the first three pages")


def get_cbi(old):
    """asked only while this month's or last month's balance is missing, one page and at most two releases a day"""
    out = dict(seed()["cbi"], **(old.get("GBR:orders_said") or {}))
    seen = list(old.get("read") or [])
    now = time.strftime("%Y-%m")
    if max(out) < (now if time.gmtime().tm_mday >= 17 else cbi.before(now)):
        new = [u for u in cbi.links(S.web("https://www.cbi.org.uk/media-centre/", 60, tries=1).decode("utf8", "replace")) if u not in seen][:2]
        for u in new:
            got = cbi.read(S.web("https://www.cbi.org.uk" + u, 60, tries=1).decode("utf8", "replace"))
            out.update(got)
            if got or "industrial-trends" not in u:
                seen.append(u)
    return {"GBR:orders_said": out, "read": seen[-200:]}


def get_canada(old):
    q = [{"productId": 16100047, "coordinate": "1.%s.0.0.0.0.0.0" % c, "latestN": 700} for c in ("1.2.1", "2.2.1", "3.2.1", "2.2.2")]
    return statcan(json.loads(ask("https://www150.statcan.gc.ca/t1/wds/rest/getDataFromCubePidCoordAndLatestNPeriods", q)))


def get_uk(old):
    return ons(ask("https://www.ons.gov.uk/file?uri=/businessindustryandtrade/constructionindustry/datasets/newordersintheconstructionindustry/current/bulletindataset7.xlsx"))


def get_germany(old):
    out = {}
    for k, r in {"DEU:orders": "A2P300000.F.C.I21.L", "DEU:construction": "P2XF00000.B2.C.I21.A"}.items():
        out[k] = buba(ask("https://api.statistiken.bundesbank.de/rest/data/BBDE1/M.DE.Y.AEA1.%s?format=csv&lang=en" % r).decode("utf-8-sig"))
    try:                                                                    # at home and from abroad: kept by the national statistics lane
        d = S.doc("data/warm/natstats/ns-germany-bundesbank/series.json.gz")
        for k, r in {"DEU:home": "BBDE1.M.DE.Y.AEB1.A2P300000.F.C.I21.A", "DEU:abroad": "BBDE1.M.DE.Y.AEB5.A2P300000.F.C.I21.A"}.items():
            v = found(d, r)
            if v:
                out[k] = v
    except Exception:  # noqa: BLE001 - the two parts are an extra
        pass
    return out


def found(d, sid):
    """{month: value} of one series wherever a lane's file keeps it"""
    stack = [d]
    while stack:
        x = stack.pop()
        if isinstance(x, dict):
            if sid in x:
                x = x[sid]
                for k in ("obs", "data", "values", "history", "points"):
                    if isinstance(x, dict) and k in x:
                        x = x[k]
                if isinstance(x, dict):
                    return {k[:7]: float(v) for k, v in x.items() if re.match(r"\d{4}-\d\d", str(k)) and num(v) is not None}
                return {str(p[0])[:7]: float(p[1]) for p in x if isinstance(p, (list, tuple)) and num(p[1]) is not None}
            stack += list(x.values())
        elif isinstance(x, list):
            stack += [y for y in x if isinstance(y, (dict, list))]
    return None


def get_taiwan(old):
    import importlib.util as iu
    p = os.path.join(HERE, "..", "..", "aws", "lambdas", "justhodl-taiwan-moea", "source", "lambda_function.py")
    s = iu.spec_from_file_location("tw_moea", p)
    m = iu.module_from_spec(s)
    s.loader.exec_module(m)
    return moea(m.fetch_csv(m.F_EXPORT_ORDERS))


def get_finland(old):
    q = {"query": [{"code": "toimiala_17_20220818", "selection": {"filter": "item", "values": ["C"]}}, {"code": "contentscode", "selection": {"filter": "item", "values": ["teul-Kausitasoitettu"]}}], "response": {"format": "json"}}
    d = pxweb(json.loads(ask("https://statfin.stat.fi/PXWeb/api/v1/en/StatFin/teul/14mi.px", q).decode("utf-8-sig")))
    return {"FIN:orders": d[("C",)]}


def get_sweden(old):
    b, out = "https://api.scb.se/OV0104/v1/doris/en/ssd/NV/NV0501/", {}
    for t, c, s, n in (("NV0501A/IndOrd2010M", "NV0501BD", "SNI2007", "B+C"), ("NV0501C/IndOrd2000M", "NV0501E3", "SNI2002", "C+D")):
        if t.startswith("NV0501C") and old.get("old"):
            out[t] = old["old"]                                             # a closed table: read once
            continue
        q = {"query": [{"code": "Marknad", "selection": {"filter": "item", "values": ["TOTALA"]}}, {"code": s, "selection": {"filter": "item", "values": [n]}}, {"code": "ContentsCode", "selection": {"filter": "item", "values": [c]}}], "response": {"format": "json"}}
        out[t] = pxweb(json.loads(ask(b + t, q).decode("utf-8-sig")))[("TOTALA", n)]
    new, was = out["NV0501A/IndOrd2010M"], out["NV0501C/IndOrd2000M"]
    return {"SWE:orders": splice(was, new), "old": was}


def get_japan(old):
    return cabinet(S.doc("data/warm/early-warning/machinery-orders.json.gz"))


def get_fred(old):
    out, ids = {}, dict({r + p: "1992" for r in M3 for p in ("NO", "UO", "VS", "TI")}, **FRED)
    ids.pop("AMDMNO")                                                       # the durable goods total has a name of its own: DGORDER
    phys = {}
    try:
        phys = S.doc(S.ROOT + "phys.json.gz")                               # the booms and busts engine read most of these this morning
    except Exception:  # noqa: BLE001
        pass
    today = time.strftime("%Y-%m-%d")

    def one(i):
        have, w = old.get("us:" + i) or {}, phys.get("m3:" + i)
        try:
            o = S.fred("series/observations", series_id=i, observation_start="1910-01-01", observation_end=today)["observations"]
            v = {x["date"][:7]: float(x["value"]) for x in o if x["value"] not in (".", "")}
            return i, v if len(v) >= len(have) - 2 else have
        except Exception:  # noqa: BLE001
            return i, w if w and len(w) >= len(have) else have
    with ThreadPoolExecutor(5) as p:                                        # the store spaces the questions out
        out.update(p.map(one, ids))
    lost = [i for i, v in out.items() if not v]
    if lost:
        raise RuntimeError("no " + ", ".join(lost[:4]))
    return {"us:" + k: v for k, v in out.items()}


def book(body, col, date=0):
    """{month: value} of one column of a workbook whose first row names the columns"""
    import datetime as dt
    import openpyxl
    rows = list(openpyxl.load_workbook(io.BytesIO(body), read_only=True, data_only=True).worksheets[0].iter_rows(values_only=True))
    k = [str(x or "").strip().lower() for x in rows[0]].index(col.lower())
    out = {}
    for r in rows[1:]:
        d = r[date]
        if isinstance(d, str):
            m = re.match(r"([A-Za-z]{3})[a-z]*-(\d\d)$", d.strip())
            d = dt.datetime.strptime(m.group(1).title() + m.group(2), "%b%y") if m else None
        if d and num(r[k]) is not None:
            out["%d-%02d" % (d.year, d.month)] = num(r[k])
    return out


def get_regional(old):
    """the Dallas, Richmond and Kansas City Feds' own files; Kansas City's page doesn't answer programs, so its line comes from the watchlist barometers' bank"""
    out = {"us:dallas": book(ask("https://www.dallasfed.org/~/media/Documents/research/surveys/tmos/documents/index_sa.xls"), "Vnwo"),
           "us:richmond": book(ask("https://www.richmondfed.org/-/media/RichmondFedOrg/region_communities/regional_data_analysis/regional_economy/surveys_of_business_conditions/manufacturing/data/mfg_historicaldata.xlsx"), "sa_mfg_new_orders_c")}
    out["us:kc"] = barometer(["ECONOMICS:USKFNORDI"])["ECONOMICS:USKFNORDI"]["v"]
    return out


_B = {}


def barometer(ids):
    """series of the watchlist barometers' private bank by ticker: {ticker: {v: {month: value}, name, unit, by}}"""
    import datetime as dt
    import numpy as np
    if not _B:
        z = np.load(io.BytesIO(S.s3().get_object(Bucket=PRIVATE, Key="watch-barometers/v1/bank.npz")["Body"].read()), allow_pickle=False)
        _B.update(z=z, doc=json.loads(bytes(z["meta"]).decode()))
        _B["at"] = {s: i for i, s in enumerate(_B["doc"]["ids"])}
        _B["arr"] = {k: z[k] for k in ("off", "day", "val")}
    out, a, day0 = {}, _B["arr"], dt.date(1970, 1, 1)
    for s in ids:
        i = _B["at"].get(s)
        if i is not None:
            q = slice(a["off"][i], a["off"][i + 1])
            m = _B["doc"]["m"].get(s) or {}
            out[s] = {"v": {(day0 + dt.timedelta(days=int(d))).isoformat()[:7]: float(v) for d, v in zip(a["day"][q], a["val"][q])}, "name": m.get("name"), "unit": m.get("unit"), "by": m.get("p"), "via": m.get("via")}
    return out


def get_firsts(old):
    """what was first printed for the three totals: the only honest way to test them"""
    out = {}
    for i in ("AMTMNO", "DGORDER", "NEWORDER"):
        o = S.fred("series/observations", series_id=i, observation_start="1992-01-01", realtime_start="1992-01-01", realtime_end="9999-12-31", output_type=4)["observations"]
        out["first:" + i] = {x["date"][:7]: float(x["value"]) for x in o if x["value"] not in (".", "")}
        out["told:" + i] = {x["date"][:7]: x["realtime_start"] for x in o if x["value"] not in (".", "")}
    return out


def month_of(t):
    """the month a bar belongs to.  A bar stamped at its exchange's midnight reads as the evening before in our clock (21:00, 23:00, 15:00 in Japan, 18:30 in India);
    US bars of older days carry the open (13:30, 14:30) and the running bar the minute of its last trade: those two are taken as they stand"""
    return time.strftime("%Y-%m", time.gmtime(t + 43200 if t % 1800 == 0 and t % 86400 >= 54000 else t))


def get_market(old):
    """the S&P 500 with dividends and without, and each country's main index: month-end closes, kept private"""
    import jh_pass  # noqa: F401  (the site's sign-in door)
    out = {}

    def one(kv):
        k, sym = kv
        try:
            d = json.loads(S.web("https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=%s&range=max&interval=%s" % (urllib.request.quote(sym), "1d" if k.startswith("sp") else "1mo"), 90, tries=2))
            w = {}
            for b in d.get("bars") or []:
                if b.get("close"):
                    w[month_of(b["time"])] = float(b["close"])
            if len(w) > 60:
                out["px:" + k] = w
                if k == "sp":
                    out["day:sp"] = {time.strftime("%Y-%m-%d", time.gmtime(b["time"])): float(b["close"]) for b in d["bars"] if b.get("close") and b["time"] > 0}
        except Exception:  # noqa: BLE001
            pass
    with ThreadPoolExecutor(6) as p:
        list(p.map(one, dict(INDEX, sp="^GSPC", sptr="^SP500TR").items()))
    if "px:sp" not in out:
        raise RuntimeError("no S&P 500")
    return dict({k: v for k, v in old.items() if k.startswith(("px:", "day:"))}, **out)


INDEX = {"CAN": "^GSPTSE", "MEX": "^MXX", "BRA": "^BVSP", "GBR": "^FTSE", "DEU": "^GDAXI", "FRA": "^FCHI", "ITA": "FTSEMIB.MI", "NLD": "^AEX", "ESP": "^IBEX", "CHE": "^SSMI", "AUT": "^ATX", "BEL": "^BFX", "FIN": "^OMXH25", "SWE": "^OMX",
         "TUR": "XU100.IS", "JPN": "^N225", "CHN": "000001.SS", "IDN": "^JKSE", "KOR": "^KS11", "IND": "^BSESN", "NOR": "OSEBX.OL", "NZL": "^NZ50", "AUS": "^AORD", "TWN": "^TWII", "IRL": "^ISEQ", "PRT": "PSI20.LS", "GRC": "GD.AT", "ZAF": "^J203.JO", "DNK": "^OMXC25"}

# name: (reader, who publishes it, address, how many days its newest month may trail before the page says so)
FEEDS = {
    "fred": (get_fred, "US Census Bureau (M3) and the regional Federal Reserve banks, through FRED", "https://www.census.gov/manufacturing/m3/index.html"),
    "regional": (get_regional, "Federal Reserve Banks of Dallas, Richmond and Kansas City", "https://www.dallasfed.org/research/surveys/tmos"),
    "firsts": (get_firsts, "First prints of the US figures, ALFRED (St. Louis Fed)", "https://alfred.stlouisfed.org/"),
    "oecd": (get_oecd, "OECD business tendency surveys (CC BY 4.0)", "https://data-explorer.oecd.org/"),
    "china": (get_china, "National Bureau of Statistics of China", "https://www.stats.gov.cn/english/PressRelease/"),
    "cbi": (get_cbi, "Confederation of British Industry, press releases", "https://www.cbi.org.uk/media-centre/"),
    "canada": (get_canada, "Statistics Canada, table 16-10-0047", "https://www150.statcan.gc.ca/t1/tbl1/en/tv.action?pid=1610004701"),
    "uk": (get_uk, "UK Office for National Statistics", "https://www.ons.gov.uk/businessindustryandtrade/constructionindustry"),
    "germany": (get_germany, "Deutsche Bundesbank and Destatis", "https://www.bundesbank.de/en/statistics"),
    "taiwan": (get_taiwan, "Taiwan Ministry of Economic Affairs", "https://www.moea.gov.tw/"),
    "finland": (get_finland, "Statistics Finland (CC BY 4.0)", "https://stat.fi/en/statistics/teul"),
    "sweden": (get_sweden, "Statistics Sweden", "https://www.scb.se/en/"),
    "japan": (get_japan, "Cabinet Office of Japan, machinery orders", "https://www.esri.cao.go.jp/en/stat/juchu/juchu-e.html"),
    "market": (get_market, "Index closes, Yahoo Finance", ""),
}


def load(name):
    try:
        return S.doc(BANK + "src/" + name + ".json.gz")
    except Exception as ex:  # noqa: BLE001
        if "NoSuchKey" in str(ex) or "404" in str(ex) or "not exist" in str(ex):
            return {}
        raise


def save(name, d):
    import gzip
    S.s3().put_object(Bucket=S.BUCKET, Key=BANK + "src/" + name + ".json.gz", Body=gzip.compress(json.dumps(d, separators=(",", ":"), allow_nan=False).encode(), 6), ContentType="application/octet-stream", CacheControl="no-store")


def everything(log=print, write=True):
    """-> ({id: {month: value}}, {source: {ok, name, url, newest}}, {ISO3:measure: M or Q})"""
    def one(n):
        old = load(n)
        t0 = time.time()
        try:
            new = FEEDS[n][0](old)
            if not new:
                raise RuntimeError("nothing came")
            for k, v in old.items():                                         # a shorter answer than yesterday's is a broken one
                if isinstance(v, dict) and k in new and k != "freq" and len(new[k]) < .9 * len(v):
                    raise RuntimeError("%s came back with %d of %d months" % (k, len(new[k]), len(v)))
            if write:
                save(n, new)
            log("%s: %d series, %.0f s" % (n, len(new), time.time() - t0))
            return n, new, True, None
        except Exception as ex:  # noqa: BLE001
            log("%s: kept the last good copy (%s)" % (n, str(ex)[:90]))
            return n, old, False, str(ex)[:90]
    D, state, freq = {}, {}, {}
    with ThreadPoolExecutor(6) as p:
        for n, d, ok, why in p.map(one, FEEDS):
            freq.update(d.get("freq") or {})
            D.update({k: v for k, v in d.items() if k not in ("freq", "read", "old") and v})
            months = [max(v) for k, v in d.items() if isinstance(v, dict) and v and k not in ("freq", "old") and not k.startswith(("told", "day"))]
            state[n] = {"ok": ok, "name": FEEDS[n][1], "url": FEEDS[n][2], "newest": max(months)[:7] if months else None}
    uk = D.get("GBR:ob") or {}
    said = D.pop("GBR:orders_said", None) or seed()["cbi"]
    first = "2020-08"                                                        # the OECD's copy of the CBI's survey runs to March 2021, the press releases carry on
    D["GBR:orders"] = dict({m: v for m, v in uk.items() if m < first}, **{m: v for m, v in said.items() if m >= first})
    return D, state, freq
