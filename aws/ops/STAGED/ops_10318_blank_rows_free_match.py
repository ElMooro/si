"""ops 10318 - READ-ONLY matcher. Khalid, 2026-12-18 14:51 UTC: "Make sure to map all the free ones. Thats why i told you
yesterday we had a wrong mapping for the missing ones more than anything".

For each of the 3,862 watchlist ids still blank on Dec 18 (ops 10317 census) this probe looks for the same series under
another code, in sources that are free or already in the system, and checks it against TradingView's own last value
(the public scanner: close + description; not the chart socket, which refuses everything):

  E1  ECONOMICS rows: World Bank and IMF DataMapper indicators for the same country and measure (the ops 7986 table),
      compared at the precision of the less precise of the two numbers (7986 compared at TradingView's precision, so
      53.76 vs IMF's 53.8 counted as different) over the last 7 actual years.
  E2  ECONOMICS rows: every series in the search library (2.47M docs) whose name has the country and the measure
      (with trader synonyms: policy rate for interest rate, monetary base for M0 ...), opened through the series
      service and compared as level, YoY, MoM or QoQ, also in thousands/millions/billions.
  M1  market rows: Yahoo spellings of the code (venue suffix, ^code, =F, =X) and Yahoo's own search by the
      description, compared with the last five daily closes (0.4%).
  M2  market rows: library series with the same name, compared the same way.
  N   rows TradingView gives no value for (ICE, INDEX, NASDAQ indexes...): Yahoo search hits whose own name equals the
      description, kept as name-only candidates.
  X   spreads and formulas: which parts are still blank.

Only ids from providers the series service resolves itself are opened (fred:, oecd:, imf:, worldbank:, bis: ...);
TradingView-form ids are never opened, so nothing reaches the held tv-bars feed. Writes nothing but its report.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import array
import base64
import gzip
import importlib.util
import json
import math
import re
import sys
import threading
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))

BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/128 Safari/537.36"
T0 = time.time()
BUDGET_S = 47 * 60
RESOLVED = {"regionalfed", "defillama", "cboeindex", "imf", "oecd", "bis", "bisfx", "cftc", "ustpar", "official-yields", "fred",
            "te", "eurostat", "ecb", "nyfed", "ofr", "ofr-fsi", "ofr-hfm", "ofr-bsrm", "boj", "statcan", "worldbank", "treasury",
            "boe", "census", "bls", "eia", "lib"}
STOP = set("the of and for in on to by a an with from at per all its as or be is index".split())


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, str(ROOT / rel))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


E86 = _load("ops7986", "aws/ops/STAGED/ops_7986_econ_value_match.py")
E85 = _load("ops7985", "aws/ops/STAGED/ops_7985_free_equivalents_probe.py")
A = _load("ops6846", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")

# TradingView measure words -> other spellings the free sources use (all tried; the value check decides)
SYN = {
    "interest rate": ["policy rate", "central bank policy rate", "monetary policy rate", "policy interest rate", "interest rate",
                      "discount rate", "key rate"],
    "money supply m0": ["monetary base", "reserve money", "base money", "currency in circulation", "m0"],
    "money supply m1": ["m1", "narrow money"], "money supply m2": ["m2"], "money supply m3": ["m3", "broad money"],
    "unemployed persons": ["unemployed persons", "number of unemployed", "unemployed", "unemployment persons"],
    "government debt to gdp": ["general government gross debt gdp", "government debt gdp", "central government debt gdp"],
    "industrial production": ["industrial production", "production industry", "production of total industry",
                              "industrial production index"],
    "industrial production mom": ["industrial production", "production industry", "production of total industry"],
    "manufacturing production": ["manufacturing production", "production manufacturing", "production in total manufacturing"],
    "manufacturing production mom": ["manufacturing production", "production manufacturing"],
    "retail sales yoy": ["retail sales", "retail trade", "retail trade volume", "retail sales volume"],
    "retail sales mom": ["retail sales", "retail trade", "retail trade volume"],
    "business confidence": ["business confidence", "industrial confidence", "business climate", "business tendency",
                            "business confidence indicator", "manufacturing confidence"],
    "capacity utilization": ["capacity utilization", "capacity utilisation", "utilisation capacity"],
    "gold reserves": ["gold reserves", "monetary gold", "reserve assets gold", "gold tonnes"],
    "central bank balance sheet": ["central bank total assets", "central bank assets", "monetary authorities assets",
                                   "balance sheet total assets", "total assets"],
    "loan growth": ["loans private sector", "credit private sector", "bank lending"],
    "loans to private sector": ["loans private sector", "credit private sector", "domestic credit private sector"],
    "core inflation rate": ["core inflation", "consumer prices excluding food energy", "cpi excluding food energy",
                            "hicp excluding energy food", "core consumer prices", "all items less food energy"],
    "interbank rate": ["interbank rate", "3 month interbank", "money market rate", "euribor", "interbank"],
    "consumer confidence": ["consumer confidence", "consumer sentiment"],
    "leading economic index": ["leading indicator", "composite leading indicator", "leading index"],
    "producer prices change": ["producer prices", "ppi"], "producer prices": ["producer prices", "ppi"],
    "inflation rate": ["consumer prices", "cpi", "inflation"], "inflation rate mom": ["consumer prices", "cpi"],
    "balance of trade": ["trade balance", "balance of trade", "net exports goods"],
    "current account": ["current account balance", "current account"],
    "foreign exchange reserves": ["foreign exchange reserves", "reserve assets", "total reserves"],
    "construction output": ["construction output", "production in construction", "construction production"],
    "housing starts": ["housing starts", "dwellings started"], "building permits": ["building permits", "permits"],
    "new orders": ["new orders", "manufacturing new orders", "orders manufacturing"],
    "car registrations": ["car registrations", "passenger car registrations", "new passenger cars"],
    "deposit interest rate": ["deposit rate", "deposit interest rate"], "lending rate": ["lending rate", "lending interest rate"],
    "unemployment rate": ["unemployment rate", "unemployment"], "youth unemployment rate": ["youth unemployment"],
    "gdp growth rate": ["gross domestic product", "gdp"], "gdp annual growth rate": ["gross domestic product", "gdp"],
    "wage growth": ["wages", "earnings", "labour costs"], "employment change": ["employment", "employed persons"],
    "exports": ["exports"], "imports": ["imports"], "corporate tax rate": ["corporate tax"],
}
PCT_CODE = re.compile(r"(YY|MM|QQ)$")


def http(url, data=None, headers=None, timeout=30):
    req = urllib.request.Request(url, data=data, headers=dict({"User-Agent": UA}, **(headers or {})))
    with urllib.request.urlopen(req, timeout=timeout) as h:
        return h.read()


def left():
    return BUDGET_S - (time.time() - T0)


def toks(s):
    return [t for t in re.split(r"[^0-9a-z]+", (s or "").lower().replace("&", " ")) if t and t not in STOP]


# ------------------------------------------------------------------ value comparison
def sig(v):
    s = ("%.10g" % abs(v)).split("e")[0].replace(".", "").lstrip("0").rstrip("0")
    return max(1, len(s))


def rsig(x, n):
    return 0.0 if x == 0 else round(x, -int(math.floor(math.log10(abs(x)))) + (n - 1))


def same(a, b):
    """equal at the precision of the less precise number (min 2 significant digits), or within 0.3%"""
    try:
        a, b = float(a), float(b)
    except Exception:  # noqa: BLE001
        return False
    if a == 0 or b == 0:
        return False
    if abs(a / b - 1) <= 0.003:
        return True
    n = min(sig(a), sig(b))
    return n >= 2 and math.isclose(rsig(a, n), rsig(b, n), rel_tol=1e-9)


def scaled_same(tv, v):
    for f in (1, 1e3, 1e6, 1e9, 1e-3, 1e-6, 1e-9, 1e12, 1e-12):
        if same(tv, v * f):
            return f
    return None


def series(sid):
    try:
        d = json.loads(http(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=35))
    except Exception as e:  # noqa: BLE001
        return {"err": type(e).__name__}
    obs = [(str(o[0])[:10], float(o[1])) for o in (d.get("obs") or []) if isinstance(o, (list, tuple)) and len(o) > 1 and o[1] is not None]
    if not obs:
        return {"err": (d.get("error") or "no obs")[:80]}
    return {"obs": obs[-40:], "freq": d.get("freq") or d.get("frequency"), "name": d.get("name") or d.get("title")}


def freq_of(obs):
    if len(obs) < 3:
        return "A"
    try:
        from datetime import date
        ds = [date.fromisoformat(o[0][:10]) for o in obs[-6:]]
        gap = sorted((ds[i + 1] - ds[i]).days for i in range(len(ds) - 1))[len(ds) // 2 - 1]
    except Exception:  # noqa: BLE001
        return "?"
    return "D" if gap <= 4 else "W" if gap <= 9 else "M" if gap <= 40 else "Q" if gap <= 120 else "A"


def econ_check(tv, obs, code):
    """which transform of the source equals TradingView's value: (mode, value, date, scale) or None"""
    if not obs:
        return None
    f = freq_of(obs)
    vals = [o[1] for o in obs]
    tail = list(range(len(obs) - 1, max(-1, len(obs) - 4), -1))
    want_pct = bool(PCT_CODE.search(code))
    for i in tail:                                         # the level as published (also a % series published as such)
        s = scaled_same(tv, vals[i])
        if s and (not want_pct or s == 1):
            return ("price", vals[i], obs[i][0], s)
    lag = {"M": {"yoy": 12, "mom": 1, "qoq": 3}, "Q": {"yoy": 4, "qoq": 1}, "A": {"yoy": 1}}.get(f, {})
    order = ["yoy", "mom", "qoq"] if code.endswith("YY") else ["mom", "qoq", "yoy"] if code.endswith("MM") else \
        ["qoq", "yoy"] if code.endswith("QQ") else ["yoy", "mom", "qoq"]
    for mode in order:
        k = lag.get(mode)
        if not k:
            continue
        for i in tail:
            if i - k >= 0 and vals[i - k]:
                v = (vals[i] / vals[i - k] - 1) * 100
                if same(tv, v):
                    return (mode, round(v, 4), obs[i][0], 1)
    return None


def fresh(date, freq):
    d = str(date or "")[:10]
    return d >= ("2023-01-01" if freq in ("A",) else "2024-06-01" if freq == "Q" else "2025-01-01")


# ------------------------------------------------------------------ the search library
def load_library(s3, r):
    man = json.loads(s3.get_object(Bucket=BUCKET, Key="data/search-lib/manifest.json")["Body"].read())
    ndocs, chunk, base = int(man["docs"]), int(man["chunk"]), man["base"]
    nchunks = (ndocs + chunk - 1) // chunk
    docs = [None] * ndocs

    def one(c):
        for k in range(3):
            try:
                d = json.loads(s3.get_object(Bucket=BUCKET, Key="%sd/%d.json" % (base, c))["Body"].read())
                for j, row in enumerate(d["r"]):
                    docs[d["b"] + j] = row
                return 1
            except Exception:  # noqa: BLE001
                time.sleep(1 + k)
        return 0
    with ThreadPoolExecutor(48) as ex:
        got = sum(ex.map(one, range(nchunks)))
    r.log("library %s: %d docs in %d chunks (%d read) in %ds" % (man.get("gen"), ndocs, nchunks, got, time.time() - T0))
    post = defaultdict(lambda: array.array("I"))
    keep = 0
    for i, row in enumerate(docs):
        if not row:
            continue
        sid = str(row[0])
        pre = sid.split(":", 1)[0].lower() if ":" in sid else ""
        if pre not in RESOLVED:
            docs[i] = None
            continue
        keep += 1
        for t in set(toks(row[1])):
            post[t].append(i)
    r.log("library docs a series service resolves itself: %d, tokens %d" % (keep, len(post)))
    return docs, post


def lib_search(docs, post, must, variants, limit=4, min_score=0.67):
    """docs whose name holds every word of one of `must` (country spellings; [] = none needed) and most words of a variant"""
    best = {}
    must = must or [[]]
    for mw in must:
        for v in variants:
            vt = [t for t in toks(v)]
            q = list(dict.fromkeys(mw + vt))
            if not q:
                continue
            sizes = sorted(q, key=lambda t: len(post.get(t, ())))
            if not post.get(sizes[0]):
                continue
            pool = None
            for t in sizes[:2]:
                p = post.get(t)
                if not p:
                    continue
                if len(p) > 400000:
                    continue
                s = set(p)
                pool = s if pool is None else (pool & s if mw or len(pool & s) else pool)
            if not pool:
                continue
            for i in list(pool)[:30000]:
                row = docs[i]
                if not row:
                    continue
                dt = set(toks(row[1]))
                if mw and not all(t in dt for t in mw):
                    continue
                hit = sum(1 for t in vt if t in dt)
                sc = hit / max(1, len(vt)) - 0.015 * max(0, len(dt) - len(mw) - len(vt))
                if hit / max(1, len(vt)) >= min_score and sc > best.get(i, -9):
                    best[i] = sc
    out = sorted(best.items(), key=lambda x: -x[1])[:limit]
    return [(docs[i][0], docs[i][1], round(s, 3)) for i, s in out]


# ------------------------------------------------------------------ TradingView scanner (reference values + names)
def tv_scan(ids, r):
    got = {}
    cols = ["close", "description", "currency", "type"]
    for k in range(0, len(ids), 200):
        part = ids[k:k + 200]
        body = json.dumps({"symbols": {"tickers": part, "query": {"types": []}}, "columns": cols}).encode()
        try:
            d = json.loads(http("https://scanner.tradingview.com/global/scan", body,
                                {"Content-Type": "application/json", "Origin": "https://www.tradingview.com",
                                 "Referer": "https://www.tradingview.com/"}))
            for row in d.get("data") or []:
                got[row.get("s")] = row.get("d") or []
        except Exception as e:  # noqa: BLE001
            r.log("scanner batch %d: %s %s" % (k, type(e).__name__, str(e)[:100]))
        time.sleep(0.8)
    return got


def ysearch(q):
    try:
        d = json.loads(http("https://query2.finance.yahoo.com/v1/finance/search?quotesCount=6&newsCount=0&q=" +
                            urllib.parse.quote(q[:60]), timeout=15))
        return [(x.get("symbol"), x.get("longname") or x.get("shortname") or "", x.get("quoteType"), x.get("exchange"))
                for x in d.get("quotes") or [] if x.get("symbol")]
    except Exception:  # noqa: BLE001
        return None


def norm_name(s):
    return " ".join(toks(re.sub(r"\b(inc|plc|ag|se|sa|nv|ltd|corp|corporation|etf|ucits|acc|dist)\b", " ", (s or "").lower())))


def expr_parts(i):
    return re.findall(r"[A-Z][A-Z0-9_]*:[A-Z0-9_.!]+", i)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_10318_blank_rows_free_match") as r:
        try:
            blank = json.loads((ROOT / "aws/ops/STAGED/ops_10317_blank_watchlist_ids.json").read_text())
            exprs = [i for i in blank if E85.is_expr(i) or not re.fullmatch(r"[A-Z][A-Z0-9_]*:[^\s]+", i)]
            plain = [i for i in blank if i not in set(exprs)]
            r.kv(blank=len(blank), plain=len(plain), formulas=len(exprs))

            r.section("1. TradingView scanner: reference value and name")
            tv = tv_scan(plain, r)
            with_close = {k: v for k, v in tv.items() if v and v[0] is not None}
            r.kv(scanner_rows=len(tv), scanner_with_value=len(with_close))
            ns_c = defaultdict(lambda: [0, 0, 0])
            for i in plain:
                n = i.split(":")[0]
                ns_c[n][0] += 1
                ns_c[n][1] += 1 if i in tv else 0
                ns_c[n][2] += 1 if i in with_close else 0
            r.log("namespace ids / named / valued: %s" % sorted(ns_c.items(), key=lambda x: -x[1][0])[:40])

            matches, equiv, nameonly, tried = {}, {}, {}, defaultdict(list)

            def add(i, how, to, kind, mode="price", val=None, date=None, name="", scale=1):
                if i not in matches:
                    matches[i] = {"how": how, "to": to, "kind": kind, "mode": mode, "val": val, "date": date, "name": (name or "")[:120],
                                  "scale": scale, "tv": (tv.get(i) or [None])[0], "desc": ((tv.get(i) or [None, ""])[1] or "")[:100]}

            # ---------------- E1 World Bank / IMF DataMapper
            r.section("2. ECONOMICS rows: World Bank and IMF DataMapper, compared at the coarser precision")
            raw = json.loads(E86.http(E86.WB + "/country?format=json&per_page=400"))
            names = {}
            for c in raw[1]:
                names[c["name"]] = c["id"]
                names.setdefault(re.sub(r",.*$", "", c["name"]), c["id"])
            names.update(E86.ALIASES)
            iso_names = defaultdict(set)
            for n, c in names.items():
                iso_names[c].add(n)
            by_len = sorted(names, key=len, reverse=True)

            def country(desc):
                for n in by_len:
                    if desc.lower().startswith(n.lower() + " "):
                        return n, names[n]
                return None, None
            econ = {i: v for i, v in with_close.items() if i.startswith("ECONOMICS:")}
            plan = {}
            for i, v in econ.items():
                bare = i.split(":", 1)[1]
                cn, iso = country(v[1] or "")
                suf = next((k for k in sorted(E86.MEASURES, key=len, reverse=True) if bare.endswith(k) and len(bare) - len(k) == 2), None)
                if iso and suf and E86.MEASURES[suf]:
                    plan[i] = (iso, suf, float(v[0]))
            need = sorted({s for (_, suf, _) in plan.values() for s in E86.MEASURES[suf]})
            data = {}
            for kind, ind in need:
                try:
                    if kind == "wb":
                        pts, page, pages = defaultdict(dict), 1, 1
                        while page <= pages:
                            j = json.loads(E86.http("%s/country/all/indicator/%s?format=json&per_page=20000&date=2015:2026&page=%d" % (E86.WB, ind, page)))
                            pages = int((j[0] or {}).get("pages") or 1)
                            for row in j[1] or []:
                                if row.get("value") is not None:
                                    pts[row["countryiso3code"]][row["date"]] = float(row["value"])
                            page += 1
                        data[(kind, ind)] = pts
                    else:
                        j = json.loads(E86.http("%s/%s" % (E86.DM, ind)))
                        vals = (j.get("values") or {}).get(ind) or {}
                        data[(kind, ind)] = {c: {y: float(x) for y, x in ys.items() if x is not None} for c, ys in vals.items()}
                except Exception as e:  # noqa: BLE001
                    r.log("%s %s failed: %s" % (kind, ind, str(e)[:100]))
                    data[(kind, ind)] = {}
                time.sleep(0.3)
            yr = time.gmtime().tm_year
            for i, (iso, suf, tvv) in plan.items():
                for kind, ind in E86.MEASURES[suf]:
                    ys = (data.get((kind, ind)) or {}).get(iso) or {}
                    years = sorted((y for y in ys if y.isdigit() and int(y) < yr), reverse=True)[:7]
                    hit = next((y for y in years if same(ys[y], tvv)), None)
                    if hit and years and int(years[0]) >= 2022:
                        add(i, "E1", ("worldbank" if kind == "wb" else "imfdm"), "alias", "price", ys[hit], hit,
                            "%s %s %s" % (kind, ind, iso), 1)
                        matches[i]["iso3"], matches[i]["ind"], matches[i]["latest_year"] = iso, ind, years[0]
                        break
            r.kv(e1_planned=len(plan), e1_matched=sum(1 for m in matches.values() if m["how"] == "E1"))

            # ---------------- library
            r.section("3. the search library")
            docs, post = load_library(s3, r)

            todo = []   # (tv id, candidate id, candidate name, score, lane)
            ec_names = defaultdict(list)
            for i, v in tv.items():
                if i in matches or not v or len(v) < 2 or not v[1]:
                    continue
                desc = v[1]
                if i.startswith("ECONOMICS:"):
                    cn, iso = country(desc)
                    if not iso:
                        continue
                    concept = desc[len(cn):].strip().lower()
                    concept = re.sub(r"\byoy\b", "", concept).strip()
                    key = re.sub(r"\s+", " ", concept)
                    variants = SYN.get(key) or SYN.get(key.replace(" mom", "")) or [key]
                    if key not in variants:
                        variants = variants + [key]
                    must = [toks(n) for n in sorted(iso_names.get(iso, {cn}), key=len)[:4]]
                    cands = lib_search(docs, post, must, variants, limit=4)
                    ec_names[key].append(i)
                    for cid, cname, sc in cands:
                        todo.append((i, cid, cname, sc, "E2"))
                else:
                    cands = lib_search(docs, post, [], [re.sub(r"\s+", " ", desc)], limit=2, min_score=0.85)
                    for cid, cname, sc in cands:
                        todo.append((i, cid, cname, sc, "M2"))
            del post
            r.log("measures among unmatched ECONOMICS rows: %s" % sorted(((k, len(v)) for k, v in ec_names.items()), key=lambda x: -x[1])[:60])
            r.kv(library_candidates=len(todo))
            cache = {}
            lock = threading.Lock()

            def fetch(cid):
                if cid in cache or left() < 600:
                    return
                s = series(cid)
                with lock:
                    cache[cid] = s
            uniq = list(dict.fromkeys(c[1] for c in todo))
            with ThreadPoolExecutor(12) as ex:
                list(ex.map(fetch, uniq))
            r.log("library series opened %d of %d (errors %d)" % (len(cache), len(uniq), sum(1 for v in cache.values() if "err" in v)))
            for i, cid, cname, sc, lane in todo:
                if i in matches:
                    continue
                s = cache.get(cid) or {}
                obs = s.get("obs")
                tvv = (tv.get(i) or [None])[0]
                tried[i].append([cid, sc, (obs[-1] if obs else s.get("err"))])
                if not obs:
                    continue
                f = freq_of(obs)
                if tvv is not None:
                    if lane == "E2":
                        hit = econ_check(float(tvv), obs, i.split(":", 1)[1])
                        if hit and fresh(obs[-1][0], f):
                            add(i, "E2", cid, "econmap", hit[0], hit[1], hit[2], cname, hit[3])
                            continue
                    else:
                        if any(abs(o[1] / float(tvv) - 1) <= 0.004 for o in obs[-5:] if tvv) and fresh(obs[-1][0], "D"):
                            add(i, "M2", cid, "lib", "price", obs[-1][1], obs[-1][0], cname)
                            continue
                if lane == "E2" and sc >= 0.99 and fresh(obs[-1][0], f) and i not in equiv:
                    equiv[i] = {"to": cid, "name": cname[:120], "last": obs[-1], "freq": f, "tv": tvv,
                                "desc": ((tv.get(i) or [None, ""])[1] or "")[:90]}
            r.kv(e2_matched=sum(1 for m in matches.values() if m["how"] == "E2"), m2_matched=sum(1 for m in matches.values() if m["how"] == "M2"),
                 econ_equivalent_unverified=len([k for k in equiv if k not in matches]))

            # ---------------- Yahoo
            r.section("4. market rows: Yahoo spellings and Yahoo search")
            mk = [i for i in plain if not i.startswith("ECONOMICS:") and i not in matches]
            ycache = {}

            def yq(sym):
                if sym in ycache or left() < 300:
                    return ycache.get(sym)
                ycache[sym] = E85.yahoo(sym)
                return ycache[sym]
            guesses = {i: E85.candidates(i) for i in mk}
            with ThreadPoolExecutor(8) as ex:
                list(ex.map(yq, list(dict.fromkeys(s for g in guesses.values() for s in g))))
            for i, g in guesses.items():
                tvv = (tv.get(i) or [None])[0]
                for sym in g:
                    y = ycache.get(sym)
                    if y and tvv is not None and E85.close_enough(tvv, y["c"], tol=0.004):
                        add(i, "M1", sym, "yahoo", "price", y["c"][-1], y.get("t"), sym)
                        break
            r.kv(m1_guess_matched=sum(1 for m in matches.values() if m["how"] == "M1"))
            srch = {}
            todo_s = [i for i in mk if i not in matches and (tv.get(i) or [None, None])[1:2] and (tv.get(i) or [None, ""])[1]]
            for i in todo_s:
                if left() < 420:
                    r.warn("time budget: Yahoo search stopped at %d of %d" % (len(srch), len(todo_s)))
                    break
                srch[i] = ysearch(tv[i][1]) or []
                time.sleep(0.25)
            want = list(dict.fromkeys(s[0] for v in srch.values() for s in v[:4]))
            with ThreadPoolExecutor(8) as ex:
                list(ex.map(yq, want))
            for i, hits in srch.items():
                tvv = (tv.get(i) or [None])[0]
                desc = norm_name(tv[i][1])
                for sym, nm, qt, exch in hits[:4]:
                    y = ycache.get(sym)
                    if y and tvv is not None and E85.close_enough(tvv, y["c"], tol=0.004):
                        add(i, "M1s", sym, "yahoo", "price", y["c"][-1], y.get("t"), nm)
                        break
                    if tvv is None and y and desc and norm_name(nm) == desc and i not in nameonly:
                        nameonly[i] = {"to": sym, "name": nm, "type": qt, "exch": exch, "last": y["c"][-1], "desc": tv[i][1][:90]}
            r.kv(m1_search_matched=sum(1 for m in matches.values() if m["how"] == "M1s"), name_only=len(nameonly))

            # ---------------- formulas
            r.section("5. spreads and formulas")
            bset = set(blank)
            parts = Counter()
            for e in exprs:
                for p in expr_parts(e):
                    parts["blank part, now matched" if p in matches else "blank part" if p in bset else "part prices"] += 1
            r.log("formula parts: %s" % dict(parts))

            # ---------------- summary
            r.section("6. summary")
            by_ns = defaultdict(Counter)
            for i in plain:
                n = i.split(":")[0]
                by_ns[n]["blank"] += 1
                if i in matches:
                    by_ns[n]["matched:" + matches[i]["how"]] += 1
                elif i in equiv:
                    by_ns[n]["equivalent"] += 1
                elif i in nameonly:
                    by_ns[n]["name_only"] += 1
            for n, c in sorted(by_ns.items(), key=lambda x: -x[1]["blank"])[:45]:
                r.log("%-14s %s" % (n, dict(c)))
            r.kv(matched=len(matches), equivalent=len([k for k in equiv if k not in matches]), name_only=len(nameonly),
                 minutes=round((time.time() - T0) / 60, 1))
            for i, m in list(matches.items())[:60]:
                r.log("match %s -> %s %s (tv %s, src %s %s %s)" % (i, m["to"], m["mode"], m["tv"], m["val"], m["date"], m["name"][:50]))
            A.embed(r, "match", {"matches": matches, "equiv": equiv, "nameonly": nameonly,
                                 "tv": {k: v[:4] for k, v in tv.items()}, "tried": {k: v[:4] for k, v in tried.items()},
                                 "exprs": exprs})
            r.ok("read-only match of blank rows done")
        except SystemExit:
            raise
        except Exception as e:  # noqa: BLE001
            import traceback
            r.fail("%s: %s %s" % (type(e).__name__, e, traceback.format_exc()[-800:]))


if __name__ == "__main__":
    main()
