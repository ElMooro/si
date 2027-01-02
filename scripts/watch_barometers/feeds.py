"""feeds - where the rows' histories come from, and how they stay fresh for next to nothing.

US stocks and funds: the private Sharadar day files the warehouse already receives (one or two files a day).
Everything else: the symbol directory's own reader (the code behind the chart), run here on GitHub's machine with every write, outside
call and engine start switched off, so it can only read what the banks already hold. A row is read again only when a newer figure can
be out. Once a day the oldest daily rows (at most ASK) are handed to the directory's own top-up, the same job the chart would start."""
from __future__ import annotations

import datetime as D
import io
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

import grid as G
import store as ST
from model import CORE

ROOT = Path(__file__).resolve().parents[2]
US = re.compile(r"^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA|NYSEMKT|CBOE|OTC):([A-Z][A-Z0-9.]{0,6})$")
ASK = 150
LEVEL = re.compile(r"index|production|gdp|gross domestic", re.I)
GROWTH = re.compile(r"growth|per ?cent|rate", re.I)


# TradingView codes the saved map matches to a different figure: broad money is not a central bank's balance sheet, the value of
# imports is not their price, factory output is not new orders. Better blank than wrong.
NOT_THE_SAME = {("CBBS", "FM.LBL.BMNY.CN"), ("IPRI", "TM.VAL.MRCH.XD.WD"), ("NO", "NV.IND.MANF.KD.ZG"), ("CU", "NV.IND.MANF.ZS"),
                ("INBR", "FR.INR.LEND"), ("BR", "FR.INR.LEND"), ("GDPQQ", "NY.GDP.MKTP.KD.ZG"), ("CPR", "FR.INR.RINR"), ("FO", "BX.KLT.DINV.CD.WD"),
                ("MTO", "TM.VAL.MRCH.CD.WT")}                                # machine tool orders are not a country's imports


# and the same for answers known only by their name: code ending -> words that give the mismatch away (xxBR are bankruptcies, not a bank rate)
WRONG_NAME = {"BR": r"interest rate|lending", "INTR": r"long-term|10-year", "INBR": r"^reserves", "BCOI": r"ease of doing", "IPRI": r"import value",
              "LEI": r"coincident", "MTO": r"merchandise imports"}


OFFICE = ("fred", "worldbank", "eurostat", "oecd", "imf", "bis", "census", "bls", "bea", "eia", "ecb", "lib")
NOT_HIS = {"ATHEX:FTSE"}                                 # Athens' large-cap index: the directory answers with London's


def stranger(sid, name, provider):
    """A US ticker answered with a statistic or a coin that happens to share its letters (IDNA is a fund, not jobs in Idaho)."""
    return sid in NOT_HIS or bool(US.match(sid) and (((provider or "").lower() in OFFICE and "AMERIBOR" not in (name or "")) or re.search(r"/USD\b", name or "")))


def another_thing(sid, name):
    w = WRONG_NAME.get(sid.split(":")[-1][2:]) if sid.startswith("ECONOMICS:") else None
    return bool(w and re.search(w, name or "", re.I))


def is_change(m, v):
    """A source that already answers with the change (its unit or its code says so, or a value of nought or less, which no level has)."""
    return bool(re.search(r"growth rate|percent change|per cent change", str(m.get("unit")), re.I) or "TradingView economics code" in str(m.get("name"))
                or re.search(r"(GYSA?|GPSA?|GY|GP)[MQ]$|65[79][A-Z]$|:G[Y1]$|YOY|POP_PCH", str(m.get("via"))) or (np.nanmin(v) <= 0 if len(v) else False))


def same_maturity(row, fred):
    """The OECD's 10-year and 3-month rates stand for those maturities only, never for a 3-, 5- or 30-year bond."""
    if not row.startswith("TVC:"):
        return True
    return not (("IRLTLT01" in fred and not row.endswith("10Y")) or ("IR3TIB01" in fred and not row.endswith("03MY")))


def ways(saved=None):
    """The reviewed routes of the chart itself: {row: (series id, mode)}. `saved` is the site's symbol map (data/symbol-map.json)."""
    out = {"PINK:" + x.upper(): ("lib:ns-pink-sheet/" + x, None) for x in ("lead", "zinc")}
    for a, e in ((saved or {}).get("map") or {}).items():
        i = str(e.get("id") or "")
        if e.get("source") == "WORLDBANK" and "|" in i:
            c, k = i.split("|", 1)
            if (a.split(":")[-1][2:], k) not in NOT_THE_SAME:
                out[a] = ("worldbank:%s:%s" % (k, c), None)
        elif e.get("source") == "FRED" and re.match(r"^[A-Z0-9_]+$", i) and same_maturity(a, i):
            out[a] = ("fred:" + i, None)
    raw = (ROOT / "jh-chart-tvwatch.js").read_text(encoding="utf-8")
    for a, b in re.findall(r"([A-Z0-9_]+:[^|\"\\\s]{1,60})\|([A-Za-z0-9_]+:[^|\"\\\s]{1,160})(?=\\n|\")", raw):
        out[a] = (b, None)
    js = (ROOT / "jh-econ-map.js").read_text(encoding="utf-8")
    doc = json.JSONDecoder().raw_decode(js[js.index("{", js.index("JH_ECON_MAP")):])[0]
    for a, e in doc["map"].items():
        out[a] = (e["id"], e.get("mode") if e.get("mode") != "price" else None)
    # his country rows matched to the publisher's own series: same country, same measure, read against TradingView's latest figure
    for a, (i, mode) in nations().items():
        if out.get(a, ("worldbank:",))[0].startswith("worldbank:"):       # the publisher's own series goes before the World Bank's few yearly points
            out[a] = (i, mode)
    return out


def nations():
    return json.loads((Path(__file__).resolve().parent / "nations.json").read_text(encoding="utf-8"))


def mode_of(sid, name, mode):
    """A TradingView code that ends in YY or MM is a change; a source that answers with the level is turned into it."""
    if mode in ("yoy", "mom", "chg"):
        return mode
    n = name or ""
    if sid.startswith("ECONOMICS:") and sid.endswith(("YY", "MM", "GDPG")) and LEVEL.search(n) and not GROWTH.search(n):
        return "mom" if sid.endswith("MM") else "yoy"
    return None


def weekly(days, vals):
    """The last reading of each week (Saturday to Friday)."""
    w = {}
    for d, v in zip(days, vals):
        if v == v:
            w[(int(d) + 5) // 7] = (int(d), float(v))
    x = [w[k] for k in sorted(w)]
    return np.array([a for a, _ in x], np.int32), np.array([b for _, b in x], np.float64)


class Bank:
    """id -> weekly history, with what is known about its source. Kept private: it holds licensed closes."""
    KEY = "watch-barometers/v1/bank.npz"

    def __init__(b):
        b.h, b.m, b.state = {}, {}, {}

    @classmethod
    def load(cls):
        b, raw = cls(), ST.private(cls.KEY)
        if raw:
            b.read(raw)
        return b

    def read(b, raw):
        import io
        z = np.load(io.BytesIO(raw), allow_pickle=False)
        doc = json.loads(bytes(z["meta"]).decode())
        ids, off, day, val = doc["ids"], z["off"], z["day"], z["val"]
        b.m, b.state = doc["m"], doc["state"]
        b.h = {s: (day[off[i]:off[i + 1]], val[off[i]:off[i + 1]]) for i, s in enumerate(ids) if not another_thing(s, b.m.get(s, {}).get("name")) and not stranger(s, b.m.get(s, {}).get("name"), b.m.get(s, {}).get("p"))}

    def bytes(b):
        import io
        ids = sorted(b.h)
        off = np.cumsum([0] + [len(b.h[s][0]) for s in ids])
        f = io.BytesIO()
        np.savez_compressed(f, off=off.astype(np.int64), day=np.concatenate([b.h[s][0] for s in ids]).astype(np.int32),
                            val=np.concatenate([b.h[s][1] for s in ids]).astype(np.float64),
                            meta=np.frombuffer(json.dumps({"ids": ids, "m": b.m, "state": b.state}, separators=(",", ":")).encode(), np.uint8))
        return f.getvalue()

    def series(b):
        out = {}
        for s, (d, v) in b.h.items():
            m = b.m.get(s, {})
            mode = m.get("mode")
            out[s] = (d, v, None if mode in ("yoy", "mom") and is_change(m, v) else mode, m.get("name"), m.get("unit"))
        return out


def due(b, ids, today):
    """Rows that may have something newer than the bank holds, oldest first; (id, days behind)."""
    out = []
    for s in ids:
        m = b.m.setdefault(s, {})
        tried = today - m.get("tried", -10 ** 6)
        if s not in b.h:
            if tried >= 30:
                out.append((s, 9999))
            continue
        if m.get("p") in ("sharadar", "curves"):
            continue
        d = b.h[s][0]
        sp, age = m.get("sp") or G.spacing(d), today - int(d[-1])
        if sp <= 8:
            fresh, again = (1, 1 if s.startswith("FRED:") or s in CORE else 4) if age < 60 else (0, 20)
        elif sp <= 45:
            fresh, again = (40, 2) if age < 400 else (0, 30)
        elif sp <= 120:
            fresh, again = (125, 5) if age < 900 else (0, 45)
        else:
            fresh, again = 370, 30
        if age > fresh and tried >= again:
            out.append((s, age))
    return sorted(out, key=lambda x: -x[1])


def once(kw):
    """A shared list at the top of data/ (data/<name>.json), asked for whole: the same bytes serve every row of a run."""
    return set(kw) <= {"Bucket", "Key"} and bool(re.fullmatch(r"data/[^/]+\.json", kw.get("Key") or ""))


def lean(get, kept):
    """Reading, counted. The directory opens a few shared lists (the symbol map above all) again for every row: each leaves AWS once a run."""
    def counted(**kw):
        k = (kw.get("Bucket"), kw.get("Key")) if once(kw) else None
        if k in kept:
            o, body = kept[k]
            return {**o, "Body": io.BytesIO(body)}
        o = get(**kw)
        ST.READ[0] += 1
        ST.READ[1] += o.get("ContentLength") or 0
        if k and (o.get("ContentLength") or 0) <= 8e6:
            body = o["Body"].read()
            kept[k] = ({x: y for x, y in o.items() if x != "Body"}, body)
            return {**o, "Body": io.BytesIO(body)}
        return o
    return counted


class Reader:
    """The symbol directory's fetch_series with everything but reading taken away."""

    def __init__(r):
        import boto3
        import botocore.config
        real = boto3.client
        kept = {}

        def off(**_):
            raise RuntimeError("this read starts nothing")

        def client(name, *a, **k):
            k.setdefault("config", botocore.config.Config(max_pool_connections=64, retries={"max_attempts": 4}))
            k.setdefault("region_name", "us-east-1") if not a else None
            c = real(name, *a, **k)
            if name == "s3":
                c.put_object = c.delete_object = c.copy_object = lambda **_: {}
                c.get_object = lean(c.get_object, kept)
            elif name == "lambda":
                c.invoke = off
            elif name == "dynamodb":
                c.put_item = c.update_item = c.delete_item = lambda **_: {}
            elif name in ("sns", "sqs", "events"):
                c.publish = c.send_message = c.put_events = off
            return c
        boto3.client = client
        sys.path[:0] = [str(ROOT / "aws/lambdas/justhodl-symdir/source"), str(ROOT / "aws/shared")]
        import chain_guard

        class Shut:
            def __getattr__(self, _):
                return off
        chain_guard.lambda_client = lambda *a, **k: Shut()      # nothing is started, so nothing is counted against any engine either
        chain_guard.admit = off
        import importlib.util
        spec = importlib.util.spec_from_file_location("symdir_reader", ROOT / "aws/lambdas/justhodl-symdir/source/lambda_function.py")
        r.L = L = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(L)
        import urllib.request
        r.net = urllib.request.urlopen

        def shut(req, *a, **k):
            """Only the statistics offices' own free services answer, and only for the rows no bank holds."""
            u = req if isinstance(req, str) else req.full_url
            if not (r.online and re.match(r"https://[a-z0-9.-]*(worldbank\.org|imf\.org|oecd\.org|europa\.eu|bis\.org)/", u)):
                raise OSError("no outside calls in this read")
            k["timeout"] = min(15, k.get("timeout") or 15)
            return r.net(req, *a, **k)
        r.online = False
        urllib.request.urlopen = shut
        L._put_json = lambda *a, **k: None
        L._cache_put = lambda *a, **k: None
        old = L._cache_get
        L._cache_get = lambda sid, age: old(sid, float("inf"))
        L.closest_ids = lambda *a, **k: []
        L.load_index()
        boto3.client = real

    def close(r):
        import urllib.request
        urllib.request.urlopen = r.net

    def one(r, sid, way, first=False):
        """(days, values, facts) of a row, or None: the id as the chart's directory answers it, then its reviewed route (`first`: before it)."""
        a = [way] if way else []
        for c, mode in a + [(sid, None)] if first else [(sid, None)] + a:
            try:
                d = r.L.fetch_series(c)
            except Exception:  # noqa: BLE001 - a row no bank holds stays blank and is counted
                continue
            o = [(str(a)[:10], v) for a, v in d.get("obs") or [] if v is not None]
            if len(o) < 2 or another_thing(sid, d.get("name")) or stranger(sid, d.get("name"), d.get("provider")):
                continue
            days = [G.dn(a if len(a) == 10 else a + "-01") for a, _ in o]
            w = weekly(days, [float(v) for _, v in o])
            return w[0], w[1], {"name": str(d.get("name") or "")[:90], "unit": (str(d["unit"])[:40] if d.get("unit") else None), "p": d.get("provider"),
                                "via": c, "mode": mode_of(sid, d.get("name"), mode)}
        return None


def refresh(b, ids, today, budget=900, limit=4000):
    """Read again whatever may be newer. A shorter answer than the bank's never replaces it; the two are joined where they agree."""
    t0, W, own = time.time(), ways(ST.get("data/symbol-map.json")), nations()
    own = {a for a, (i, _) in own.items() if W[a][0] == i}
    mark = ST.digest(sorted((a, *W[a]) for a in own))
    if b.state.get("nations") != mark:                                    # a series matched by its name since the last run is read today, in place of a short answer
        for a in own:
            m = b.m.get(a, {})
            m.pop("tried", None)
            if a in b.h and (len(b.h[a][0]) < 24 or str(m.get("via")).startswith("worldbank:")):
                del b.h[a]
        b.state["nations"] = mark
    todo = due(b, ids, today)[:limit]
    r = Reader()
    print("reader ready", round(time.time() - t0), "s; due", len(todo), flush=True)
    new = got = 0

    def job(x):
        if time.time() - t0 > budget:
            return x[0], "late"
        try:
            return x[0], r.one(x[0], W.get(x[0]), x[0] in own)
        except Exception as e:  # noqa: BLE001
            return x[0], None if "read" not in str(e) else None
    with ThreadPoolExecutor(24) as ex:
        for s, a in ex.map(job, todo):
            if a == "late":
                continue
            m = b.m.setdefault(s, {})
            m["tried"] = today
            if not a:
                continue
            got += 1
            new += merge(b, s, *a)
    # rows no bank holds whose reviewed source is a public statistics service: asked there, a few at a time
    r.online = True
    ask2 = [x for x in todo if x[0] not in b.h and (W.get(x[0]) or ("",))[0].split(":")[0] in ("worldbank", "imf", "oecd", "eurostat", "bis")]
    with ThreadPoolExecutor(10) as ex:
        for s, a in ex.map(job, ask2):
            if a and a != "late":
                got += 1
                new += merge(b, s, *a)
    r.close()
    return {"due": len(todo), "answered": got, "newer": new, "asked_outside": len(ask2), "seconds": round(time.time() - t0)}


def merge(b, s, d, v, facts):
    old = b.h.get(s)
    b.m.setdefault(s, {})
    if old is not None and len(old[0]):
        d0, v0 = old
        if d[-1] < d0[-1]:
            return 0
        if d[0] > d0[0]:                                          # older history stays where the two meet within 3 per cent
            j = np.flatnonzero(np.abs(d0 - d[0]) <= 5)
            near = len(j) and (abs(v[0] - v0[j[0]]) <= .03 * abs(v0[j[0]]) + 1e-9)
            if near and b.m[s].get("mode") == facts.get("mode"):
                k = d0 < d[0]
                d, v = np.concatenate([d0[k], d]), np.concatenate([v0[k], v])
            elif len(d) < .8 * len(d0):
                return 0
    b.h[s] = (d.astype(np.int32), v)
    b.m[s].update(facts, sp=G.spacing(d))
    return int(old is None or d[-1] > old[0][-1])


def us(b, ids, today, full=False):
    """US closes from the Sharadar day files: the days since the last one kept, or (monthly) the last file of every week again, so
    splits reach the old prices. Between those, a split in Sharadar's own actions list divides the older closes."""
    want = {}
    for s in ids:
        m = US.match(s)
        if m:
            want.setdefault(m.group(2), []).append(s)
    last = b.state.get("us_day", 0)
    files = {}
    y1 = D.date.fromisoformat(G.iso(today)).year
    y0 = 1997 if full or not last else D.date.fromisoformat(G.iso(last)).year
    for kind in ("sep", "sfp"):
        for y in range(y0, y1 + 1):
            for k in ST.names("sharadar-bank/%s/d/%d/" % (kind, y), ST.BUCKET):
                files[kind, G.dn(k.split("/")[-1][:10])] = k
    if full or not last:
        pick = {}
        for (kind, d), k in files.items():
            w = (kind, (d + 5) // 7)
            pick[w] = max(pick.get(w, (d, k)), (d, k))
        todo = [(kind, d, k) for (kind, _), (d, k) in pick.items()]
    else:
        todo = [(kind, d, k) for (kind, d), k in files.items() if d > last]
    new = {}

    def rd(a):
        j = json.loads(ST.raw(a[2]))
        return a[1], {t: j[t][3] for t in want if t in j and j[t][3]}
    with ThreadPoolExecutor(24) as ex:
        for d, rows in ex.map(rd, todo):
            for t, v in rows.items():
                new.setdefault(t, {})[d] = v
    if not todo:
        return {"files": 0}
    cuts = {}
    if not (full or not last):
        a = ST.get("sharadar-bank/actions.json.gz") or {}
        c = {n: i for i, n in enumerate(a.get("columns") or [])}
        for r in a.get("rows") or []:
            if r[c["action"]] == "split" and r[c["ticker"]] in want and r[c["value"]] and last < G.dn(r[c["date"]][:10]) <= today:
                cuts[r[c["ticker"]]] = cuts.get(r[c["ticker"]], 1) * float(r[c["value"]])
    for t, q in new.items():
        for s in want[t]:
            d, v = weekly(sorted(q), [q[k] for k in sorted(q)])
            old = b.h.get(s)
            m = b.m.setdefault(s, {})
            if old is not None and len(old[0]):
                d0, v0 = old
                if m.get("p") == "sharadar" and t in cuts:
                    v0 = v0 / cuts[t]
                k = (d0 + 5) // 7 < (d[0] + 5) // 7
                near = np.flatnonzero(np.abs(d0 - d[0]) <= 5)
                if m.get("p") == "sharadar" or (len(near) and v0[near[0]] > 0 and abs(v0[near[0]] / v[0] - 1) < .03):
                    d, v = np.concatenate([d0[k], d]), np.concatenate([v0[k], v])
                elif len(d) < 30:
                    continue
            elif len(d) < 2 and not full:
                continue
            b.h[s] = (d.astype(np.int32), v)
            m.update(p="sharadar", sp=7.0, mode=None)
    b.state["us_day"] = max(d for _, d, _ in todo)
    if full or not last:
        b.state["us_full"] = today
    return {"full": bool(full), "files": len(todo), "tickers": len(new), "splits": len(cuts), "to": G.iso(b.state["us_day"])}


CURVES = "data/warm/world-curves/series.json.gz"        # the yield curve engine's joined histories, percentage points
YIELD = {"JP": ("US", -1, "CUSJP10"), "DE": ("US", -1, "CUSDE10"), "GB": ("US", -1, "CUSGB10"), "CH": ("US", -1, "CUSCH10"), "AU": ("US", 1, "CAUUS10"),
         "NZ": ("US", 1, "CNZUS10"), "CA": ("US", 1, "CCAUS10"), "MX": ("US", 1, "CMXUS10"), "BR": ("US", 1, "CBRUS10"), "ZA": ("US", 1, "CZAUS10"), "IN": ("US", 1, "CINUS10"),
         "CN": ("US", 1, "CCNUS10"), "KR": ("US", 1, "CKRUS10"), "MY": ("US", 1, "CMYUS10"), "IT": ("DE", 1, "BTPBUND"), "FR": ("DE", 1, "OATBUND"), "ES": ("DE", 1, "BONOBUND"),
         "PT": ("DE", 1, "PTBUND"), "GR": ("DE", 1, "GRBUND"), "IE": ("DE", 1, "IEBUND"), "BE": ("DE", 1, "BEBUND"), "AT": ("DE", 1, "ATBUND"), "NL": ("DE", 1, "NLBUND"),
         "FI": ("DE", 1, "FIBUND"), "SE": ("DE", 1, "SEBUND"), "NO": ("DE", 1, "NOBUND"), "DK": ("DE", 1, "DKBUND"), "PL": ("DE", 1, "PLBUND"), "CZ": ("DE", 1, "CZBUND"),
         "HU": ("DE", 1, "HUBUND"), "RO": ("DE", 1, "ROBUND")}


def curves(b, today):
    """Foreign government yields from the yield curve engine: its gaps against the US and Germany, added back to the US 10-year.
    A row keeps its own newer days; the longer history goes in front of them where the two agree within 0.35 points."""
    doc = ST.get(CURVES) or {}
    L = {}
    for s in doc.get("series") or []:
        d, v = weekly([G.dn(str(a)[:10] if len(str(a)) >= 10 else str(a) + "-15") for a, x in s["obs"] if x is not None], [float(x) for _, x in s["obs"] if x is not None])
        L[s["id"].split("/")[-1]] = (d, v)
    if "BTPBUND" not in L or "FRED:DGS10" not in b.h:
        return {"curves": 0, "lines": len(L), "first": sorted(L)[:5]}
    Y = {"US": b.h["FRED:DGS10"]}

    def near(a, d, most):
        """a's value on or shortly before each day of d."""
        i = np.searchsorted(a[0], d, side="right") - 1
        ok = (i >= 0) & (d - a[0][np.maximum(i, 0)] <= most)
        return ok, a[1][np.maximum(i, 0)]
    for c, (base, sign, line) in YIELD.items():
        if line in L and base in Y:
            d, v = L[line]
            ok, w = near(Y[base], d, 40)
            Y[c] = (d[ok], w[ok] + sign * v[ok])
    put = {"TVC:%s10Y" % c: y for c, y in Y.items() if c != "US"}
    put["TVC:BTPBUND"] = L["BTPBUND"]
    # the 10-year less the engine's own gap gives the 3-year (euro countries) and the 3-month rate (the others)
    for c, tail, kind in [(x, "3S10S", "03Y") for x in ("FR", "IT", "ES", "PT", "IE", "NL", "BE", "AT", "FI")] + [(x, "3M10Y", "03MY") for x in ("CN", "KR", "NZ", "PL", "CL", "CZ", "HU", "DK", "NO", "IN")]:
        ten = Y.get(c) or b.h.get("TVC:%s10Y" % c)
        if c + tail in L and ten is not None and len(ten[0]):
            d, v = L[c + tail]
            ok, w = near(ten, d, 40)
            put["TVC:%s%s" % (c, kind)] = (d[ok], w[ok] - v[ok])
    n = 0
    for s, (d, v) in put.items():
        old, m = b.h.get(s), b.m.setdefault(s, {})
        if len(d) < 60:
            continue
        if old is not None and len(old[0]) and m.get("p") != "world-curves":
            d0, v0 = old
            if d0[0] <= d[0] and len(d0) > .8 * len(d):
                continue
            ok, w = near((d, v), d0[:60], 45)
            if not ok.any() or np.median(np.abs(w[ok] - v0[:60][ok])) > .35:
                continue
            k = d < d0[0]
            d, v = np.concatenate([d[k], d0]), np.concatenate([v[k], v0])
        else:
            m["p"] = "world-curves"
        b.h[s] = (d.astype(np.int32), v)
        m.update(name=m.get("name") or s, unit="Percent", via=m.get("via") or "worldcurves", mode=None, sp=G.spacing(d))
        n += 1
    return {"curves": n}


CBTA = "https://data.bis.org/static/bulk/WS_CBTA_csv_flat.zip"


def central_banks(b, ids, today):
    """Central banks' own balance sheets (ECONOMICS:xxCBBS) from the BIS's free monthly collection, in each bank's own currency: once a
    month, about 4 MB. A row that already has a longer history keeps it."""
    want = {s for s in ids if re.match(r"^ECONOMICS:[A-Z]{2}CBBS$", s)}
    if not want or today - b.state.get("cbta", -999) < 25:
        return {"skipped": 1}
    import csv
    import io
    import urllib.request
    import zipfile
    try:
        req = urllib.request.Request(CBTA, headers={"User-Agent": "JustHodl-WatchBarometers/1.0"})
        raw = urllib.request.urlopen(req, timeout=120).read()
    except Exception as e:  # noqa: BLE001 - next run asks again; the rows keep what they have
        return {"error": type(e).__name__}
    q = {}
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        with z.open(z.namelist()[0]) as f:
            for r in csv.reader(io.TextIOWrapper(f, "utf-8")):
                if r[0] == "dataflow" and r[3][:1] == "M" and r[5][:1] == "B" and r[6].startswith("XDC") and r[10]:
                    c = "EU" if r[4][:2] == "XM" else r[4][:2]
                    q.setdefault((c, r[4].split(": ")[-1]), {})[r[9][:7]] = float(r[10])
    n = 0
    for (c, name), v in q.items():
        s = "ECONOMICS:%sCBBS" % c
        k = sorted(m for m in v if m >= "1950")
        if s not in want or len(k) < 24:
            continue
        n += merge(b, s, np.array([G.dn(m + "-01") for m in k], np.int32), np.array([v[m] for m in k]),
                   {"name": "Central bank total assets, %s (BIS)" % name, "unit": "billions, own currency", "p": "bis", "via": "bis:WS_CBTA:" + c, "mode": None})
        b.m[s]["tried"] = today
    b.state["cbta"] = today
    return {"countries": len(q), "rows": n}


OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.%s?startPeriod=1955&dimensionAtObservation=AllDimensions&format=csvfile"
KEI, PRI = "STES,DSD_KEI@DF_KEI,4.0/.M.%s", "TPS,DSD_PRICES@DF_PRICES_ALL,1.0/.M.%s.CPI.PA._T+_TXCP01_NRG.N.GY"
# code ending(s) -> what to look for: (measure, activity or basket, transformation), in words, unit
OFFICIAL = [
    ("STES,DSD_STES@DF_CLI,/.M.LI+BCICP+CCICP...AA...H", {("LI", "_Z", "IX"): (("LEI", "CLI"), "leading indicator (OECD)", "Index"),
     ("BCICP", "_Z", "IX"): (("BCOI",), "business confidence (OECD)", "Index"), ("CCICP", "_Z", "IX"): (("CCI",), "consumer confidence (OECD)", "Index")}),
    (PRI % "N", {("CPI", "_T", "GY"): (("IRYY",), "consumer prices, change on a year (OECD)", "Percent"), ("CPI", "_TXCP01_NRG", "GY"): (("CIR",), "core consumer prices, change on a year (OECD)", "Percent")}),
    (PRI % "HICP", {("CPI", "_T", "GY"): (("IRYY",), "consumer prices, EU measure, change on a year (OECD)", "Percent"),
     ("CPI", "_TXCP01_NRG", "GY"): (("CIR",), "core consumer prices, EU measure, change on a year (OECD)", "Percent")}),
    (KEI % "PRVM.GR.BTE+C.Y.GY+G1", {("PRVM", "BTE", "GY"): (("IPYY",), "industrial output, change on a year (OECD)", "Percent"), ("PRVM", "BTE", "G1"): (("IPMM",), "industrial output, change on a month (OECD)", "Percent"),
     ("PRVM", "C", "GY"): (("MPRYY",), "factory output, change on a year (OECD)", "Percent"), ("PRVM", "C", "G1"): (("MPRMM",), "factory output, change on a month (OECD)", "Percent")}),
    (KEI % "TOVM.GR.G47.Y.GY+G1", {("TOVM", "G47", "GY"): (("RSYY",), "retail sales, change on a year (OECD)", "Percent"), ("TOVM", "G47", "G1"): (("RSMM",), "retail sales, change on a month (OECD)", "Percent")}),
    (KEI % "IR3TIB....", {("IR3TIB", "_Z", "_Z"): (("INBR",), "3-month interbank rate (OECD)", "Percent")})]
OFFICIAL_V = 3                                          # one more whenever a table is added: read today, not next week
ISO3 = dict(x.split(":") for x in """ARG:AR AUS:AU AUT:AT BEL:BE BGR:BG BRA:BR CAN:CA CHE:CH CHL:CL CHN:CN COL:CO CRI:CR CZE:CZ DEU:DE DNK:DK EA20:EU EA:EU ESP:ES EST:EE FIN:FI
FRA:FR GBR:GB GRC:GR HRV:HR HUN:HU IDN:ID IND:IN IRL:IE ISL:IS ISR:IL ITA:IT JPN:JP KOR:KR LTU:LT LUX:LU LVA:LV MEX:MX NLD:NL NOR:NO NZL:NZ POL:PL PRT:PT ROU:RO
RUS:RU SAU:SA SVK:SK SVN:SI SWE:SE TUR:TR USA:US ZAF:ZA""".split())
CBPOL = "https://data.bis.org/static/bulk/WS_CBPOL_csv_flat.zip"
EUROZONE = dict(dict.fromkeys("AT BE DE ES FI FR IE IT LU NL PT".split(), "1998-12"), GR="2000-12", SI="2006-12", CY="2007-12", MT="2007-12", SK="2008-12",
                EE="2010-12", LV="2013-12", LT="2014-12", HR="2022-12")                    # last month before the euro
FAILED = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/sts_rb_q?format=SDMX-CSV"


ESTAT = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s?format=SDMX-CSV"
EURO = {"EL": "GR", "UK": "GB", "EA21": "EU"}
EUROSTAT = [("sts_inpi_m/M.PRC_IMP.CPA_B-D.NSA.I21.", "import prices, 2021 = 100", "Index", 1, ("IPRI",)),
            ("ei_bsin_q_r2/Q.BS-ICU-PC.SA.", "factory capacity in use", "Percent", 1, ("CU",)),
            ("ei_bsin_m_r2/M.BS-IOB.SA.BAL.", "factory order books, balance of answers", "Balance", 1, ("NO", "FO")),
            ("une_rt_m/M.SA.TOTAL.PC_ACT.T.", "unemployment rate", "Percent", 1, ("UR",)),
            ("une_rt_m/M.SA.TOTAL.THS_PER.T.", "people out of work", "Persons", 1000, ("UP",)),
            ("ei_bsco_m/M.BS-PT-LY.SA.BAL.EA21", "consumers on past prices, balance of answers", "Balance", 1, ("CCPT",)),
            ("namq_10_gdp/Q.CLV_PCH_PRE.SCA.B1GQ.", "gross domestic product, change on a quarter", "Percent", 1, ("GDPQQ",)),
            ("namq_10_gdp/Q.CP_MEUR.SCA.P52.", "change in stocks of goods", "Euros", 1e6, ("IC",)),
            ("namq_10_gdp/Q.CLV20_MEUR.SCA.P3_S13.", "government spending, 2020 prices", "Euros", 1e6, ("GSP",)),
            ("namq_10_gdp/Q.PD20_EUR.SCA.B1GQ.", "prices of all output (GDP deflator)", "Index", 1, ("GDPD",))]
ECBD = "https://data-api.ecb.europa.eu/service/data/%s?format=csvdata&detail=dataonly"
ECB = [("ECB:EURIBOR3M", "FM/M.U2.EUR.RT.MM.EURIBOR3MD_.HSTA", "3-month Euribor", "Percent", 1), ("ECONOMICS:EUM2", "BSI/M.U2.Y.V.M20.X.1.U2.2300.Z01.E", "Euro area money, M2", "Euros", 1e6),
       ("ECONOMICS:EUM3", "BSI/M.U2.Y.V.M30.X.1.U2.2300.Z01.E", "Euro area money, M3", "Euros", 1e6), ("ECONOMICS:EUBLR", "MIR/M.U2.B.A2A.A.R.A.2240.EUR.N", "Euro area bank loans to companies, rate", "Percent", 1),
       ("ECONOMICS:EULR", "FM/D.U2.EUR.4F.KR.MLFR.LEV", "ECB marginal lending rate", "Percent", 1), ("ECONOMICS:EUHPI", "RPP/Q.I8.N.TD.00.3.00", "Euro area house prices", "Index", 1),
       ("ECONOMICS:EULG", "BSI/M.U2.Y.U.A20T.A.I.U2.2250.Z01.A", "Euro area loans to households, change on a year", "Percent", 1), ("ECONOMICS:EULPS", "BSI/M.U2.Y.U.A20.A.1.U2.2240.Z01.E", "Euro area loans to companies", "Euros", 1e6)]
# one line each, every one read against TradingView's own latest figure (2026-12-26)
EURO_LINE = [("EUBOT", "ext_st_easitc/M.BAL_RT.TRD_VAL.EXT_EA21.TOTAL.EA21", "Euro area trade balance in goods", "Euros", 1e6), ("EUEXP", "ext_st_easitc/M.EXP.TRD_VAL.EXT_EA21.TOTAL.EA21", "Euro area exports of goods", "Euros", 1e6),
             ("EUIMP", "ext_st_easitc/M.IMP.TRD_VAL.EXT_EA21.TOTAL.EA21", "Euro area imports of goods", "Euros", 1e6), ("EUDPI", "nasq_10_nf_tr/Q.CP_MEUR.PAID.S14_S15.B6G.SCA.EA21", "Euro area households' disposable income", "Euros", 1e6),
             ("EUNGIR", "nrg_ti_gasm/M.G3000.RU.TJ_GCV.EA21", "Euro area natural gas imports from Russia", "Joules", 1e12), ("EUNGI", "nrg_ti_gasm/M.G3000.TOTAL.TJ_GCV.EU27_2020", "EU natural gas imports", "Joules", 1e12),
             ("EUEMC", "namq_10_pe/Q.PCH_PRE_PER.SCA.EMP_DC.EA21", "Euro area employment, change on a quarter", "Percent", 1), ("EUPROD", "namq_10_lp_ulc/Q.I15.SCA.RLPR_HW.EA21", "Euro area output per hour worked, 2015 = 100", "Index", 1),
             ("EUHDI", "nasa_10_ki/A.PC.DIR_S14_S15.S14_S15.EA21", "Euro area household debt to income", "Percent", 1), ("EUCAG", "tipsbp20/A.PC_GDP.CA.S1.S1.BAL.EXT_EA21.NSA.EA21", "Euro area current account to GDP", "Percent", 1),
             ("FIEP", "sts_inppnd_m/M.PRC_PRR_NDOM.B-D.NSA.I21.FI", "Finland prices of exported goods, 2021 = 100", "Index", 1)]
JAPAN = "https://www.mof.go.jp/policy/international_policy/reference/itn_transactions_in_securities/week.csv"
JAPAN_ROWS = {"ECONOMICS:JPFBI": (6, "Japanese net purchases of foreign bonds, weekly (Japan's Ministry of Finance)"), "ECONOMICS:JPFSI": (14, "Foreign net purchases of Japanese shares, weekly (Japan's Ministry of Finance)")}
BOE = "https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1997&Dateto=now&SeriesCodes=IUDSOIA&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N"
SHILLER = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
DVOL = "https://www.deribit.com/api/v2/public/get_volatility_index_data?currency=BTC&start_timestamp=1616544000000&end_timestamp=%d&resolution=1D"


def shiller(text):
    """MULTPL's S&P 500 rows from Shiller's monthly table: {row: ({month: value}, name, unit)}."""
    import csv
    import io
    R, out = {}, {}
    for r in csv.DictReader(io.StringIO(text)):
        R[r["Date"][:7]] = {k: float(v) for k, v in r.items() if k != "Date" and v and float(v) > 0}
    last = max(R)

    def back(m, n):
        y, k = int(m[:4]), int(m[5:7]) - n
        return "%04d-%02d" % (y + (k - 1) // 12, (k - 1) % 12 + 1)

    def growth(f, n):
        return {m: 100 * (r[f] / R[back(m, n)][f] - 1) for m, r in R.items() if f in r and f in R.get(back(m, n), {})}
    lines = {"DIV": ({m: r["Real Dividend"] for m, r in R.items() if "Real Dividend" in r}, "S&P 500 dividend, in today's dollars", "US dollars"),
             "DIV_YIELD": ({m: 100 * r["Dividend"] / r["SP500"] for m, r in R.items() if "Dividend" in r and "SP500" in r}, "S&P 500 dividend yield", "Percent"),
             "DIV_GROWTH": (growth("Real Dividend", 12), "S&P 500 dividend growth on a year, after inflation", "Percent"),
             "REAL_PRICE": ({m: r["Real Price"] for m, r in R.items() if "Real Price" in r}, "S&P 500 in today's dollars", "US dollars"),
             "INFLADJ": ({m: r["Real Price"] for m, r in R.items() if "Real Price" in r}, "S&P 500 in today's dollars", "US dollars"),
             "REAL_EARNINGS_GROWTH": (growth("Real Earnings", 12), "S&P 500 earnings growth on a year, after inflation", "Percent")}
    for k, (v, n, u) in lines.items():
        out["MULTPL:SP500_%s_MONTH" % k] = (v, n, u)
        out["MULTPL:SP500_%s_QUARTER" % k] = ({"%s-Q%d" % (m[:4], int(m[5:7]) // 3): x for m, x in v.items() if m[5:7] in ("03", "06", "09", "12")}, n, u)
        out["MULTPL:SP500_%s_YEAR" % k] = ({m: x for m, x in v.items() if m[5:7] == "01" or m == last}, n, u)
    return out


def japan_weeks(text):
    """{row: [(day, yen)]} from the Ministry of Finance's table: one line a week, 100 million yen, dated at the week's last day."""
    import csv
    import io
    import unicodedata
    out = {s: [] for s in JAPAN_ROWS}
    for r in csv.reader(io.StringIO(text)):
        m = re.match(r"^(\d{4})\.(\d+)\.(\d+)\D+?(?:(\d{4})\.)?(\d+)\.(\d+)$", re.sub(r"\s", "", unicodedata.normalize("NFKC", r[0]))) if r else None
        if not m or len(r) < 15:
            continue
        y, mo, _, y2, mo2, d2 = m.groups()
        end = "%04d-%02d-%02d" % (int(y2 or int(y) + (int(mo2) < int(mo))), int(mo2), int(d2))
        for s, (i, _) in JAPAN_ROWS.items():
            v = r[i].replace(",", "").strip()
            if re.match(r"^-?\d+$", v):
                out[s].append((end, float(v) * 1e8))
    return out


def _open(u, timeout=150):
    import urllib.request
    return urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "JustHodl-WatchBarometers/1.0", "Accept-Encoding": "identity"}), timeout=timeout).read()


def official(b, ids, today):
    """Rows whose copy elsewhere stopped (FRED dropped many OECD series in 2024) or never came, straight from the publishers: the OECD's
    monthly tables, the BIS's policy rates, Eurostat's count of bankruptcies. Once a week; a row that is up to date is left alone."""
    want = {s for s in ids if s.startswith("ECONOMICS:")}
    want |= {s for s in ids if s.startswith(("MULTPL:", "ECB:")) or s == "DERIBIT:DVOL"}
    if not want or (today - b.state.get("official", -999) < 7 and b.state.get("official_v") == OFFICIAL_V):
        return {"skipped": 1}
    import csv
    import io
    import zipfile
    n, err = {}, []

    def take(s, q, name, unit, via):
        """q: {'YYYY-MM', 'YYYY-Qn' or 'YYYY': value}"""
        k = sorted(x for x in q if x >= "1955")
        if s not in want or len(k) < 24:
            return
        day = np.array([G.dn("%s-%02d-01" % (x[:4], 3 * int(x[-1]) - 2) if "Q" in x else (x + "-01" if len(x) == 4 else x[:7]) + "-01") for x in k], np.int32)
        v = np.array([q[x] for x in k], float)
        old, m = b.h.get(s), b.m.setdefault(s, {})
        if old is not None and len(old[0]) and m.get("via") != via and old[0][-1] >= day[-1] - 45:
            return                                                       # what the row has is as new as this
        if old is not None and len(old[0]) and m.get("via") != via and old[0][0] < day[0] - 300:
            j = np.searchsorted(old[0], day)
            j = np.minimum(j, len(old[0]) - 1)
            both = np.abs(old[0][j] - day) <= 20
            o = G.changed(*old, None if is_change(m, old[1]) else m.get("mode"))
            if both.sum() >= 24 and len(o[0]) == len(old[0]) and np.median(np.abs(old[1][j][both] - v[both])) <= .1 * np.std(v[both]):
                k0 = old[0] < day[0]
                day, v = np.concatenate([old[0][k0], day]), np.concatenate([old[1][k0], v])
        b.h[s] = (day.astype(np.int32), v)
        m.update(name=name, unit=unit, p=via.split(":")[0], via=via, mode=None, sp=G.spacing(day), tried=today)
        n[s.split(":")[1][2:]] = n.get(s.split(":")[1][2:], 0) + 1

    for path, what in OFFICIAL:
        try:
            R = csv.DictReader(io.StringIO(_open(OECD % path).decode("utf-8-sig")))
            q = {}
            for r in R:
                e = what.get((r["MEASURE"], r.get("EXPENDITURE") or r.get("ACTIVITY"), r["TRANSFORMATION"]))
                c = ISO3.get(r["REF_AREA"])
                if e and c and r["OBS_VALUE"] not in ("", "NaN"):
                    q.setdefault((c, e), {})[r["TIME_PERIOD"]] = float(r["OBS_VALUE"])
            for (c, (codes, words, unit)), v in q.items():
                for k in codes:
                    take("ECONOMICS:" + c + k, v, c + " " + words, unit, "oecd:%s:%s" % (path.split("/")[0].split("@")[-1], c + k))
        except Exception as e:  # noqa: BLE001 - next week asks again; the rows keep what they have
            err.append(path[:24] + " " + type(e).__name__)
    try:
        q = {}
        with zipfile.ZipFile(io.BytesIO(_open(CBPOL))) as z, z.open(z.namelist()[0]) as f:
            for r in csv.reader(io.TextIOWrapper(f, "utf-8")):
                if r[0] == "dataflow" and r[3][:1] == "M" and r[6] not in ("", "NaN"):
                    q.setdefault("EU" if r[4][:2] == "XM" else r[4][:2], {})[r[5][:7]] = float(r[6])
        for c, last in EUROZONE.items():                                 # a euro country's rate is the ECB's from the month it joined
            q[c] = dict({k: v for k, v in q.get(c, {}).items() if k <= last}, **{k: v for k, v in q.get("EU", {}).items() if k > last})
        for c, v in q.items():
            take("ECONOMICS:%sINTR" % c, v, c + " central bank policy rate (BIS)", "Percent", "bis:WS_CBPOL:" + c)
    except Exception as e:  # noqa: BLE001
        err.append("CBPOL " + type(e).__name__)
    try:
        q = {}
        for r in csv.DictReader(io.StringIO(_open(FAILED).decode("utf-8-sig"))):
            if r.get("indic_bt") == "BKRT" and r.get("OBS_VALUE") and str(r.get("unit", "")).startswith("I"):
                q.setdefault((r["geo"], r["nace_r2"], r["s_adj"], r["unit"]), {})[r["TIME_PERIOD"]] = float(r["OBS_VALUE"])
        for c in sorted({k[0] for k in q}):
            best = max((k for k in q if k[0] == c), key=lambda k: (k[1].startswith("B-S"), k[2] == "SCA", len(q[k])))
            take("ECONOMICS:%sBR" % {"EL": "GR", "UK": "GB"}.get(c, c), q[best], c + " bankruptcies, index (Eurostat)", "Index", "eurostat:sts_rb_q:" + c)
    except Exception as e:  # noqa: BLE001
        err.append("bankruptcies " + type(e).__name__)
    # one question per table, only the lines his rows ask for
    for key, words, unit, scale, codes in EUROSTAT:
        try:
            q = {}
            for r in csv.DictReader(io.StringIO(_open(ESTAT % key).decode("utf-8-sig"))):
                if r.get("OBS_VALUE") not in (None, "", ":"):
                    q.setdefault(EURO.get(r["geo"], r["geo"]), {})[r["TIME_PERIOD"]] = float(r["OBS_VALUE"]) * scale
            for c, v in q.items():
                for k in codes:
                    s, via = "ECONOMICS:" + c + k, "eurostat:%s:%s" % (key.split("/")[0], c + k)
                    if s not in b.h or b.m.get(s, {}).get("via") == via:     # only for a row nothing else answers
                        take(s, v, "%s %s (Eurostat)" % (c, words), unit, via)
        except Exception as e:  # noqa: BLE001
            err.append(key[:18] + " " + type(e).__name__)
    for c, key, words, unit, scale in EURO_LINE:
        s, via = "ECONOMICS:" + c, "eurostat:%s:%s" % (key.split("/")[0], c)
        if s in want and (s not in b.h or len(b.h[s][0]) < 24 or b.m.get(s, {}).get("via") == via):
            try:
                v = {r["TIME_PERIOD"]: float(r["OBS_VALUE"]) * scale for r in csv.DictReader(io.StringIO(_open(ESTAT % key).decode("utf-8-sig"))) if r.get("OBS_VALUE") not in (None, "", ":")}
                b.h.pop(s, None)
                take(s, v, words + " (Eurostat)", unit, via)
            except Exception as e:  # noqa: BLE001
                err.append(key[:18] + " " + type(e).__name__)
    if set(JAPAN_ROWS) & want:
        try:
            for s, o in japan_weeks(_open(JAPAN).decode("cp932", "replace")).items():
                if s in want and len(o) > 100:
                    d, x = weekly([G.dn(a) for a, _ in o], [v for _, v in o])
                    b.h[s] = (d.astype(np.int32), x)
                    b.m.setdefault(s, {}).update(name=JAPAN_ROWS[s][1], unit="Yen", p="mof", via="mof:" + s[10:], mode=None, sp=7.0, tried=today)
        except Exception as e:  # noqa: BLE001
            err.append("JAPAN " + type(e).__name__)
    for s, key, words, unit, scale in ECB:
        if s in want:
            try:
                v = {}
                for r in csv.DictReader(io.StringIO(_open(ECBD % key).decode("utf-8-sig"))):
                    if r.get("OBS_VALUE"):
                        v[r["TIME_PERIOD"] if "Q" in r["TIME_PERIOD"] else r["TIME_PERIOD"][:7]] = float(r["OBS_VALUE"]) * scale
                take(s, v, words + " (ECB)", unit, "ecb:" + key)
            except Exception as e:  # noqa: BLE001
                err.append(key[:18] + " " + type(e).__name__)
    if "ECONOMICS:GBOIAR" in want:
        try:
            v = {}
            for r in list(csv.reader(io.StringIO(_open(BOE).decode("utf-8-sig"))))[1:]:
                v[D.datetime.strptime(r[0], "%d %b %Y").strftime("%Y-%m")] = float(r[1])
            take("ECONOMICS:GBOIAR", v, "UK overnight rate, SONIA (Bank of England)", "Percent", "boe:IUDSOIA")
        except Exception as e:  # noqa: BLE001
            err.append("BOE " + type(e).__name__)
    if any(s.startswith("MULTPL:") for s in want):
        try:
            for s, v in shiller(_open(SHILLER).decode("utf-8-sig")).items():
                take(s, v[0], v[1] + " (Robert Shiller, Yale)", v[2], "shiller:" + s[7:])
        except Exception as e:  # noqa: BLE001
            err.append("SHILLER " + type(e).__name__)
    if "DERIBIT:DVOL" in want:
        try:
            v, end = {}, 86400000 * (today + 1)
            for _ in range(6):
                j = json.loads(_open(DVOL % end))["result"]
                v.update({G.iso(x[0] // 86400000): float(x[4]) for x in j["data"]})
                if not j.get("continuation"):
                    break
                end = j["continuation"]
            k = sorted(v)
            if len(k) > 100:
                d, x = weekly([G.dn(a) for a in k], [v[a] for a in k])
                b.h["DERIBIT:DVOL"] = (d.astype(np.int32), x)
                b.m.setdefault("DERIBIT:DVOL", {}).update(name="Bitcoin's expected volatility, from options (Deribit)", unit="Index", p="deribit", via="deribit:DVOL", mode=None, sp=7.0, tried=today)
        except Exception as e:  # noqa: BLE001
            err.append("DERIBIT " + type(e).__name__)
    if len(err) < 4:
        b.state["official"], b.state["official_v"] = today, OFFICIAL_V
    return {"rows": n, "errors": err}


EXTRA_V = 2
IMF = "https://api.imf.org/external/sdmx/2.1/data/%s?detail=dataonly"
IMF_ROWS = [("ECONOMICS:ARFI", "CPI/ARG.CPI.CP01.YOY_PCH_PA_PT.M", "Argentina, food prices, change on a year", "Percent"),
            ("ECONOMICS:ARM3", "MFS_MA/ARG.BM_MAI.XDC.M", "Argentina, broad money", "Peso"), ("ECONOMICS:BDM2", "MFS_MA/BGD.BM_MAI.XDC.M", "Bangladesh, broad money", "Taka"),
            ("ECONOMICS:KEM3", "MFS_MA/KEN.BM_MAI.XDC.M", "Kenya, broad money", "Shilling"), ("ECONOMICS:TRM2", "MFS_MA/TUR.BM_MAI.XDC.M", "Turkey, broad money", "Lira"),
            ("ECONOMICS:TRM3", "MFS_MA/TUR.BM_MAI.XDC.M", "Turkey, broad money", "Lira")]
PERU = "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD31893DD/json/2005-5-1/%s"
ECBGOLD = "https://data-api.ecb.europa.eu/service/data/RAS/M.N.4F.W1.S121.S1.LE.A.FA.R.F11._Z.XGO.XAU._Z.N.ALL?format=csvdata&detail=dataonly"
CBRZ = "https://www.cbr.ru/hd_base/zcyc_params/?UniDbQuery.Posted=True&UniDbQuery.From=01.01.%d&UniDbQuery.To=31.12.%d"
LLAMA = "https://stablecoins.llama.fi/stablecoincharts/all?stablecoin=%d"
SHORT = "https://cdn.finra.org/equity/regsho/daily/CNMSshvol%s.txt"
BITFINEX = "https://api-pub.bitfinex.com/v2/stats1/pos.size:1m:tBTCUSD:%s/hist?limit=1&end=%d"


def extra(b, ids, today, margin=0):
    """The last rows a publisher gives for nothing and no other reader carries: Peru's ten-year yield, the ECB's own gold, the two large
    stablecoins, FINRA's short sales before the year the directory keeps, IMF tables, Bitcoin's own swings. Once a week."""
    want = set(ids)
    if today - b.state.get("extra", -999) < 7 and b.state.get("extra_v") == EXTRA_V and not margin:
        return {"skipped": 1}
    import csv
    n, err = [], []

    def put(s, rows, name, unit, via, least=30):
        rows = sorted((d, float(v)) for d, v in rows if v == v)
        if len(rows) < least:
            return
        d, v = np.array([x for x, _ in rows], np.int32), np.array([x for _, x in rows], float)
        if len(d) > 700 and np.median(np.diff(d)) < 5:
            d, v = weekly(d, v)
        b.h[s] = (d.astype(np.int32), v)
        b.m[s] = dict(b.m.get(s) or {}, name=name, unit=unit, p=via.split(":")[0], via=via, mode=None, sp=G.spacing(d), tried=today)
        n.append(s)

    def attempt(what, f):
        try:
            f()
        except Exception as e:  # noqa: BLE001 - next week asks again; the row keeps what it has
            err.append(what + " " + type(e).__name__)

    def peru():
        o = []
        for x in json.loads(_open(PERU % G.iso(today)))["periods"]:
            if x["values"][0] not in ("n.d.", None, ""):
                a, m, y = x["name"].split(".")
                o.append((G.dn("20%s-%02d-%s" % (y[-2:], "ene feb mar abr may jun jul ago set oct nov dic".split().index(m.lower()[:3].replace("sep", "set")) + 1, a.zfill(2))), x["values"][0]))
        put("TVC:PE10Y", o, "Peru 10-year government bond yield (Central Reserve Bank of Peru)", "Percent", "bcrp:PD31893DD")

    def gold():
        o = [(G.dn(r["TIME_PERIOD"] + "-01"), float(r["OBS_VALUE"]) * 31.1034768) for r in csv.DictReader(io.StringIO(_open(ECBGOLD).decode("utf-8-sig"))) if r.get("OBS_VALUE")]
        put("ECONOMICS:EUGRES", o, "Gold held by the European Central Bank (ECB)", "Tonnes", "ecb:gold")

    def coin(k, i, name):
        o = [(int(x["date"]) // 86400, x["totalCirculatingUSD"]["peggedUSD"]) for x in json.loads(_open(LLAMA % i)) if (x.get("totalCirculatingUSD") or {}).get("peggedUSD", 0) > 1e6]
        put("CRYPTOCAP:" + k, o, name + ", all coins in circulation (DefiLlama)", "US dollars", "defillama:" + k)

    def imf(s, key, name, unit):
        o = {}
        for r in csv.reader(io.StringIO(_imf(IMF % key).decode("utf-8-sig"))):
            if r[0] == "DATAFLOW":
                f = r.index("FREQUENCY")
            elif len(r) > f + 2 and r[f + 2]:
                o[G.dn(r[f + 1].replace("-M", "-") + "-01")] = float(r[f + 2])
        put(s, o.items(), name + " (IMF)", unit, "imf:" + key)

    def russia():
        o = {}
        for y in range(2014, D.date.fromisoformat(G.iso(today)).year + 1):                    # a year at a time; the table's columns run from three months to thirty years
            t = _open(CBRZ % (y, y), 90).decode("utf-8", "replace")
            for r in re.findall(r"<tr[^>]*>(.*?)</tr>", t, re.S):
                c = [re.sub(r"<[^>]+>|\s", "", x).replace(",", ".") for x in re.findall(r"<td[^>]*>(.*?)</td>", r, re.S)]
                if len(c) == 13 and re.match(r"^\d\d\.\d\d\.\d{4}$", c[0]):
                    o[G.dn("-".join(c[0].split(".")[::-1]))] = c[9]
        for s in ("TVC:RU10", "TVC:RU10Y"):
            if s in want:
                put(s, o.items(), "Russia 10-year government bond yield, zero-coupon curve (Bank of Russia)", "Percent", "cbr:zcyc10")

    def shorts():
        rows = {s[6:-13]: s for s in want if s.startswith("FINRA:") and s.endswith("_SHORT_VOLUME")}
        rows = {k: s for k, s in rows.items() if len(b.h.get(s, ((),))[0]) < 200}
        if not rows:
            return
        days = [d for d in range(today - 5 * 365, today - 2) if (d + 3) % 7 == 4]                     # every Friday of five years
        got = {k: [] for k in rows}

        def one(d):
            try:
                t = _open(SHORT % G.iso(d).replace("-", ""), 40).decode("utf-8", "replace")
            except Exception:  # noqa: BLE001 - a holiday has no file
                return
            for ln in t.splitlines():
                x = ln.split("|")
                if len(x) > 4 and x[1] in got:
                    got[x[1]].append((d, float(x[2])))
        with ThreadPoolExecutor(8) as ex:
            list(ex.map(one, days))
        for k, s in rows.items():
            put(s, got[k], k + ", shares sold short off the exchange in a day (FINRA)", "Shares", "finra:" + k, 52)

    def swings():
        h = b.h.get("COINBASE:BTCUSD")
        day = b.h.get("BITSTAMP:BTCUSD") or h
        if day is None or len(day[0]) < 400:
            return
        d, v = day
        r, gap = np.diff(np.log(v)), np.maximum(np.diff(d), 1)
        z = r / np.sqrt(gap)
        w = 30 if np.median(gap) < 3 else 9                                                                      # 30 days, or nine weeks of weekly closes
        q = np.array([np.nan if i < w else np.std(z[i - w:i]) for i in range(1, len(z) + 1)]) * np.sqrt(365) * 100
        for s in ("BITMEX:BVOL", "BITMEX:BVOL24H", "BITMEX:BVOL7D"):
            if s in want:
                put(s, zip(d[1:].tolist(), q), "Bitcoin's own swings, at a yearly rate, counted from its price", "Percent", "calc:btc-vol")

    def longs(side, k):
        s = "BITFINEX:BTCUSD" + k
        h = dict(zip(*(x.tolist() for x in b.h[s]))) if s in b.h else {}
        ask = [d for d in range(today - 1, today - 1 - 7 * 420, -7) if not any(abs(d - x) < 4 for x in h)][:margin or 2]
        for d in ask:
            j = json.loads(_open(BITFINEX % (side, 86400000 * (d + 1)), 30))
            if j:
                h[int(j[0][0] // 86400000)] = float(j[0][1])
            time.sleep(4.2)
        put(s, h.items(), "Bitcoin bought on margin at Bitfinex" if side == "long" else "Bitcoin sold short on margin at Bitfinex", "Bitcoin", "bitfinex:" + side, 8)
    for s, f in (("TVC:PE10Y", peru), ("ECONOMICS:EUGRES", gold), ("FINRA:", shorts), ("BITMEX:BVOL", swings)):
        if any(x.startswith(s) for x in want):
            attempt(s, f)
    if {"TVC:RU10", "TVC:RU10Y"} & want:
        attempt("RU10Y", russia)
    attempt("USDT", lambda: coin("USDT", 1, "Tether"))
    attempt("USDC", lambda: coin("USDC", 2, "USD Coin"))
    for r in IMF_ROWS:
        if r[0] in want:
            attempt(r[0], lambda r=r: imf(*r))
    for side, k in (("long", "LONGS"), ("short", "SHORTS")):
        if "BITFINEX:BTCUSD" + k in want:
            attempt(k, lambda side=side, k=k: longs(side, k))
    if len(err) < 4:
        b.state["extra"], b.state["extra_v"] = today, EXTRA_V
    return {"rows": n, "errors": err}


def _imf(u):
    import urllib.request
    return urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "JustHodl-WatchBarometers/1.0", "Accept": "application/vnd.sdmx.data+csv;version=1.0.0", "Accept-Encoding": "identity"}), timeout=120).read()


WC, OY = "world-curves-bank/v1/%s.json.gz", "data/warm/official-yields/%s.json"
LAND = {"DE": "Germany", "GB": "UK", "JP": "Japan", "CH": "Switzerland", "EU": "Euro area (AAA)", "HK": "Hong Kong", "SG": "Singapore", "SE": "Sweden", "AU": "Australia", "CA": "Canada", "FR": "France",
        "IT": "Italy", "ES": "Spain", "PT": "Portugal", "IE": "Ireland", "NL": "Netherlands", "BE": "Belgium", "AT": "Austria", "FI": "Finland", "TW": "Taiwan", "IS": "Iceland"}
SPAIN3 = {"FR": "D_1NBBP303", "IT": "D_1NBBP309", "PT": "D_1NBBP316", "IE": "D_1NBBP305", "NL": "D_1NBBP310", "BE": "D_1NBBP307", "AT": "D_1NBBP315", "FI": "D_1NBBP314", "ES": "D_G2B1F0ZN"}
MOF = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv"
ECBYC = "https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_%s?format=csvdata&detail=dataonly"


def standing(obs, most=190):
    """A yield set at an auction stands until the next one, half a year at most: one point a week in between, and nothing before its own day."""
    q = sorted((G.dn(str(d)[:10]), float(x)) for d, x in obs or [] if x is not None)
    return [(G.iso(d + k), x) for (d, x), end in zip(q, [r[0] for r in q[1:]] + [0]) for k in range(0, max(1, min(end - d, most)), 7)]


def yields(b, ids, today):
    """Government yields at every maturity his lists use, from the publishers' own curves: what the yield curve engine and the bond war
    room already keep (Bundesbank, Bank of England, Bank of Spain, Hong Kong, Switzerland ...), and once a week the maturities they do
    not keep (Japan's Ministry of Finance, ECB). The newest days come from the war room's daily closes."""
    want = {s for s in ids if re.match(r"^TVC:[A-Z]{2}\d\d(Y|MY)$", s)}
    if not want:
        return {"skipped": 1}
    import csv
    import io
    Q, err = {}, []                                                      # row -> {day: yield}

    def add(s, rows, src):
        if s in want:
            q = Q.setdefault(s, ({}, []))
            q[1].append(src)
            for r in rows or []:
                if r[1] is not None and str(r[0])[:4] > "1900":
                    q[0].setdefault(G.dn(str(r[0])[:10]), float(r[1]))

    def kept(name):
        v = (ST.get(WC % name) or {}).get("v")
        if not v:
            err.append(name)
        return v or {}

    def file(slug):
        return [(o["date"], o["value"]) for o in (ST.get(OY % slug) or {}).get("observations") or [] if o.get("value") is not None]
    v = kept("bundesbank")
    for m in ("01", "02", "05", "10", "30"):
        D_, M_ = v.get("D" + m) or [], v.get("M" + m) or []
        add("TVC:DE%sY" % m, D_ + [r for r in M_ if not D_ or r[0] < D_[0][0]], "Bundesbank")
    for m in ("7", "15", "20"):
        add("TVC:DE%02dY" % int(m), file("de-%sy-bbk" % m), "Bundesbank")
    v = kept("gilts")
    for m in (1, 2, 3, 5, 7, 10, 15, 20, 25, 30):
        add("TVC:GB%02dY" % m, [(d, q.get(str(m))) for d, q in v.items()], "Bank of England")
    v = kept("snb")
    add("TVC:CH02Y", v.get("2"), "Swiss National Bank")
    v = kept("hkma")
    add("TVC:HK02Y", v.get("2y"), "Hong Kong Monetary Authority")
    add("TVC:HK03MY", v.get("91d"), "Hong Kong Monetary Authority")
    v = kept("ecb")
    add("TVC:EU02Y", v.get("YC.AAA.2"), "European Central Bank")
    add("TVC:EU10Y", v.get("YC.AAA.10"), "European Central Bank")
    v = kept("rba_before_2013")
    for m in ("2", "3", "5"):
        add("TVC:AU0%sY" % m, file("au-%sy-rba" % m) + (v.get("FCMYGBAG%sD" % m) or []), "Reserve Bank of Australia")
    v = kept("banco_de_espana")
    for c, k in SPAIN3.items():
        add("TVC:%s03Y" % c, v.get(k), "Banco de Espana, monthly")
    for slug, c, pick in (("ns-riksbank", "SE", {"SEGVB2YC": "02", "SEGVB5YC": "05"}), ("ns-singapore", "SG", {"M700071.13": "02", "M700071.14": "05", "M700071.15": "10"})):
        for x in (ST.get("data/warm/natstats/%s/series.json.gz" % slug) or {}).get("series") or []:
            if x.get("id") in pick:
                add("TVC:%s%sY" % (c, pick[x["id"]]), x["obs"], {"SE": "Sveriges Riksbank", "SG": "Singapore statistics"}[c])
    for x in (ST.get("data/warm/world-curves/series.json.gz") or {}).get("series") or []:      # Taiwan's auctions and Iceland's curve, daily closes on the end
        if re.match(r"^(TW|IS)\d\dY$", str(x.get("id"))):
            add("TVC:" + x["id"], standing(x.get("obs")), {"TW": "central bank of Taiwan, Treasury auctions", "IS": "Central Bank of Iceland"}[x["id"][:2]])
    if today - b.state.get("yields", -999) >= 7:
        bad = len(err)
        try:
            R = [r for u in (MOF, MOF.replace("historical/jgbcme_all", "jgbcme")) for r in csv.reader(io.StringIO(_open(u).decode("utf-8-sig", "replace")))]
            h = next(i for i, r in enumerate(R) if r and r[0].strip() == "Date")
            for j, t in enumerate(R[h]):
                if re.match(r"^\d+Y$", t.strip()):
                    add("TVC:JP%02dY" % int(t.strip()[:-1]), [("%04d-%02d-%02d" % tuple(map(int, r[0].split("/"))), float(r[j])) for r in R[h + 1:]
                                                             if len(r) > j and re.match(r"^\d+(/\d+){2}$", r[0]) and re.match(r"^-?[\d.]+$", r[j].strip())], "Japan's Ministry of Finance")
        except Exception as e:  # noqa: BLE001 - next run asks again; the rows keep what they have
            err.append("MOF " + type(e).__name__)
        for t in ("3M", "6M", "1Y", "3Y", "4Y", "5Y", "15Y", "20Y", "25Y", "30Y"):
            s = "TVC:EU%02d%s" % (int(t[:-1]), "MY" if t[-1] == "M" else "Y")
            if s in want:
                try:
                    add(s, [(r["TIME_PERIOD"], float(r["OBS_VALUE"])) for r in csv.DictReader(io.StringIO(_open(ECBYC % t).decode("utf-8-sig"))) if r.get("OBS_VALUE")], "European Central Bank")
                except Exception as e:  # noqa: BLE001
                    err.append("ECB %s %s" % (t, type(e).__name__))
        if len(err) == bad:
            b.state["yields"] = today
    n = 0
    for s in sorted(want):
        got, m = Q.get(s), b.m.setdefault(s, {})
        own = m.get("p") == "curves"
        if not (got and got[0]) and not own:
            if s not in b.h and not m.get("closes") and len(file("%s-%d%s-tv" % (s[4:6].lower(), int(s[6:8]), "m" if s.endswith("MY") else "y"))) >= 8:
                m["closes"] = 1                                          # its daily closes are enough to answer from now on: the next run asks it again
                m.pop("tried", None)
            continue
        q = dict(got[0]) if got else {}
        if own and s in b.h:                                             # weekly rows: what was read before stays under what came now
            q = {**dict(zip(b.h[s][0].tolist(), b.h[s][1].tolist())), **q}
        cc, mat = s[4:6], s[6:]
        new = {G.dn(d): float(x) for d, x in file("%s-%d%s-tv" % (cc.lower(), int(mat[:2]), "m" if mat.endswith("MY") else "y"))}
        last = max(q)
        near = [x for d, x in new.items() if d <= last + 40]
        if near and abs(near[0] - q[last]) <= .4:                        # same bond, a few basis points apart: its closes carry the line on
            q.update({d: x for d, x in new.items() if d > last})
        d, x = weekly(sorted(q), [q[k] for k in sorted(q)])
        if len(d) < 60 or (not own and s in b.h and len(b.h[s][0]) > .8 * len(d) and b.h[s][0][-1] >= d[-1] - 10):
            continue                                                     # what the row has is as long and as new
        if not own and s in b.h and len(b.h[s][0]) > 24 and b.h[s][0][0] < d[0] - 300:
            d0, v0 = b.h[s]                                              # an older history stays in front where the two meet
            i = int(np.searchsorted(d0, d[0], side="right")) - 1
            if d[0] - d0[i] <= 45 and abs(v0[i] - x[0]) <= .5:
                d, x = np.concatenate([d0[:i + 1][d0[:i + 1] < d[0]], d]), np.concatenate([v0[:i + 1][d0[:i + 1] < d[0]], x])
        b.h[s] = (d.astype(np.int32), x)
        src = got[1][0] if got else m.get("src", "")
        m.update(name="%s %d-%s government bond yield (%s)" % (LAND.get(cc, cc), int(mat[:2]), "month" if mat.endswith("MY") else "year", src), src=src, unit="Percent", p="curves",
                 via="curves:" + s[4:], mode=None, sp=G.spacing(d), tried=today)
        n += 1
    return {"rows": n, "errors": err}


# what the World Bank counts once a year, as the closest free relative of a row nobody gives for nothing: code -> (its series, words, unit)
WB_NEAR = {
    "IPYY": ("NV.IND.TOTL.KD.ZG", "growth of industry's output", "Percent"), "MPRYY": ("NV.IND.MANF.KD.ZG", "growth of factories' output", "Percent"),
    "IPRI": ("TM.UVI.MRCH.XD.WD", "prices of imported goods", "Index, 2015 = 100"), "EP": ("TX.UVI.MRCH.XD.WD", "prices of exported goods", "Index, 2015 = 100"),
    "UP": ("SL.UEM.TOTL.ZS*SL.TLF.TOTL.IN", "people without work", "Persons"), "RSYY": ("NE.CON.PRVT.KD.ZG", "growth of what households spend", "Percent"),
    "BOT": ("TX.VAL.MRCH.CD.WT-TM.VAL.MRCH.CD.WT", "goods sold abroad less goods bought", "US dollars"), "DIR": ("FR.INR.DPST", "interest banks pay on deposits", "Percent"),
    "INTR": ("FR.INR.LEND", "interest banks charge on loans", "Percent"), "IRYY": ("FP.CPI.TOTL.ZG", "inflation", "Percent"), "FI": ("FP.CPI.TOTL.ZG", "inflation, all goods", "Percent"),
    "CIR": ("FP.CPI.TOTL.ZG", "inflation, all goods", "Percent"), "GDG": ("GC.DOD.TOTL.GD.ZS", "government debt to output", "Percent"), "CA": ("BN.CAB.XOKA.CD", "current account", "US dollars"),
    "GDPYY": ("NY.GDP.MKTP.KD.ZG", "growth of the economy", "Percent"), "IC": ("NE.GDI.STKB.CD", "change in stocks of goods", "US dollars"), "LG": ("FS.AST.PRVT.GD.ZS", "loans to companies and people, to output", "Percent"),
    "M0": ("FM.LBL.BMNY.CN", "all money", "Local currency"), "M1": ("FM.LBL.BMNY.CN", "all money", "Local currency"), "M2": ("FM.LBL.BMNY.CN", "all money", "Local currency"), "M3": ("FM.LBL.BMNY.CN", "all money", "Local currency"),
    "GSG": ("GC.XPN.TOTL.GD.ZS", "government spending to output", "Percent"), "TR": ("ST.INT.RCPT.CD", "money spent by visitors", "US dollars"), "EDTGDP": ("DT.DOD.DECT.GN.ZS", "debt abroad to national income", "Percent")}


def yearly(b, ids, today):
    """The World Bank's yearly relatives under names of their own, WB:<country><code>, once a month. stands.py reads them for the rows that have
    no history, and says on the row what it is."""
    want = {s[10:] for s in ids if re.match(r"^ECONOMICS:[A-Z]{2}(%s)$" % "|".join(WB_NEAR), s) and (len(b.h.get(s, ((),))[0]) < 24)}
    if (today - b.state.get("yearly", -999) < 30 and b.state.get("yearly_n") == len(want)) or not want:
        return {"skipped": 1}
    codes, err, n = sorted({k[2:] for k in want}), [], 0
    parts = sorted({p for c in codes for p in re.split(r"[*-]", WB_NEAR[c][0])})

    def one(p):
        try:
            return p, {(r["country"]["id"], int(r["date"])): (float(r["value"]), r["country"]["value"]) for r in json.loads(_open(WBANK % p, 90))[1] if r["value"] is not None}
        except Exception as e:  # noqa: BLE001
            err.append(p + " " + type(e).__name__)
            return p, {}
    with ThreadPoolExecutor(4) as ex:
        Q = dict(ex.map(one, parts))
    for k in sorted(want):
        ind, words, unit = WB_NEAR[k[2:]]
        p = re.split(r"[*-]", ind)
        o, land = {}, k[:2]
        for (c, y), (v, name) in Q[p[0]].items():
            if c == k[:2]:
                land = name
                if len(p) == 1:
                    o[y] = v
                elif (c, y) in Q[p[1]]:
                    w = Q[p[1]][c, y][0]
                    o[y] = v * w / 100 if "*" in ind else v - w
        y = sorted(o)
        if len(y) >= 10 and y[-1] >= 2020:
            d = np.array([G.dn("%d-01-01" % x) for x in y], np.int32)
            b.h["WB:" + k] = (d, np.array([o[x] for x in y]))
            b.m["WB:" + k] = {"name": "%s, %s, yearly (World Bank)" % (land, words), "unit": unit, "p": "worldbank", "via": "worldbank:%s:%s" % (ind, k[:2]), "mode": None, "sp": G.spacing(d), "tried": today}
            n += 1
    if not err:
        b.state["yearly"], b.state["yearly_n"] = today, len(want)
    return {"wanted": len(want), "rows": n, "errors": err}


WBANK = "https://api.worldbank.org/v2/country/all/indicator/%s?format=json&per_page=20000"


def world_bank(b, ids, today):
    """Blank rows the World Bank answers for free, once a month: external debt (xxED) and gross domestic product (xxGDP), in dollars."""
    if today - b.state.get("wbank", -999) < 30:
        return {"skipped": 1}
    n, err = 0, []
    for code, ind, words in (("ED", "DT.DOD.DECT.CD", "external debt"), ("GDP", "NY.GDP.MKTP.CD", "gross domestic product")):
        want = {s for s in ids if re.match(r"^ECONOMICS:[A-Z]{2}%s$" % code, s) and (s not in b.h or b.m.get(s, {}).get("via") == "worldbank:%s:%s" % (ind, s[10:12]))}
        if not want:
            continue
        try:
            q = {}
            for r in json.loads(_open(WBANK % ind))[1]:
                c = {"XC": "EU"}.get(r["country"]["id"], r["country"]["id"])
                if r["value"] is not None and "ECONOMICS:%s%s" % (c, code) in want:
                    q.setdefault((c, r["country"]["value"]), {})[int(r["date"])] = float(r["value"])
        except Exception as e:  # noqa: BLE001
            err.append(code + " " + type(e).__name__)
            continue
        for (c, land), v in q.items():
            y, s = sorted(v), "ECONOMICS:%s%s" % (c, code)
            if len(y) >= 8:
                d = np.array([G.dn("%d-01-01" % k) for k in y], np.int32)
                b.h[s] = (d, np.array([v[k] for k in y]))
                b.m.setdefault(s, {}).update(name="%s, %s, current US$ (World Bank)" % (land, words), unit="US dollars", p="worldbank", via="worldbank:%s:%s" % (ind, c), mode=None, sp=G.spacing(d), tried=today)
                n += 1
    if not err:
        b.state["wbank"] = today
    return {"rows": n, "errors": err}


def ask(b, ids, today):
    """Hand the stalest daily rows to the symbol directory's own top-up (one start a day, ASK rows at most)."""
    old = []
    for s in ids:
        m = b.m.get(s, {})
        if s in b.h and m.get("p") not in ("sharadar", "fred", "cftc", "curves") and (m.get("sp") or 99) <= 8 and not s.startswith(("ECONOMICS:", "FRED:")):
            a = today - int(b.h[s][0][-1])
            if 4 <= a <= 120 and today - m.get("asked", -999) >= 6:
                old.append((a, s))
    pick = [s for _, s in sorted(old, reverse=True)[:ASK]]
    if not pick:
        return {"asked": 0, "waiting": 0}
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
    try:
        r = json.loads(lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps({"mode": "fmp-warm", "ids": pick, "budget_s": 240}).encode())["Payload"].read())
    except Exception as e:  # noqa: BLE001 - a directory that is resting is left alone; the rows wait for tomorrow
        return {"asked": len(pick), "error": type(e).__name__, "waiting": len(old)}
    if not isinstance(r, dict) or "results" not in r:
        return {"asked": len(pick), "error": str(r)[:80], "waiting": len(old)}
    for s in pick:
        b.m[s]["asked"] = today
        b.m[s].pop("tried", None)
    return {"asked": len(pick), "filled": r.get("filled"), "waiting": len(old)}
