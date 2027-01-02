"""run - every ticker of his risk on, risk off lists, tested against 1998, 2008 and the Covid crash.

Khalid, Jan 1 2027: "I have a trading view list that might help you with that but you need to test them against history: and when i see
history always they must have sustained 1998 crisis, 2008, 2019 crisis".

Once a week, on GitHub's own machine: takes the lists whose full name says risk on and risk off (and those about risk appetite), reads the
longest history each row has (his banks, Yahoo, FRED, the BIS, each under what the ticker really is), gives each row the vote its kind calls
for, and judges it with the risk switch's own arithmetic. Writes data/risk-on-off/lists.json (votes and records, never a
close) and the peso's official rates into the switch's private bank. It only reads everything else, starts no engine and asks nothing of a paid plan. With words: run.py gather FILE, run.py judge FILE OUT."""
import gzip
import json
import pickle
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for _p in ("scripts/risk_lists", "scripts/watch_barometers", "aws/lambdas/justhodl-risk-on-off/source", "aws/shared"):
    sys.path.insert(0, str(ROOT / _p))
import numpy as np  # noqa: E402

import feeds  # noqa: E402
import grid as G  # noqa: E402
import judge as J  # noqa: E402
import rules  # noqa: E402
import stands  # noqa: E402

VERSION, OUT, LISTS = "1.0.0", "data/risk-on-off/lists.json", "data/tv-watchlists.json"
PESO = "risk-on-off-bank/v1/before-CLP.json.gz"
# the same thing under another name, with a longer history
SAME = {"NASDAQ:VWEAX": ("yahoo:VWEHX", "the same fund's older shares"), "AMEX:VPL": ("yahoo:VPACX", "the same fund's older shares"), "LSE:0LMQ": ("yahoo:VPACX", "the same fund's older shares"),
        "AMEX:VWO": ("yahoo:VEIEX", "the same fund's older shares"), "LSE:0LMP": ("yahoo:VEIEX", "the same fund's older shares"), "BMV:VWO": ("yahoo:VEIEX", "the same fund's older shares"),
        "NASDAQ:VXUS": ("yahoo:VGTSX", "the same fund's older shares"), "CAPITALCOM:COPPER": ("bank:HGUSD", "copper futures in New York"), "TVC:GOLD": ("bank:GCUSD", "gold futures in New York"),
        "TVC:VIX": ("bank:^VIX", "Cboe"), "TVC:DXY": ("bank:DX-Y.NYB", "ICE"), "PEPPERSTONE:USDX": ("bank:DX-Y.NYB", "ICE"), "SP:SPX": ("bank:^GSPC", "S&P"), "AMEX:DHY": ("yahoo:DHY", "Yahoo"),
        "TVC:HSI": ("yahoo:^HSI", "Hang Seng, Yahoo"), "OANDA:HK33HKD": ("yahoo:^HSI", "Hang Seng, Yahoo"), "PEPPERSTONE:HK50": ("yahoo:^HSI", "Hang Seng, Yahoo"), "CAPITALCOM:HK50": ("yahoo:^HSI", "Hang Seng, Yahoo"),
        "INDEX:NKY": ("yahoo:^N225", "Nikkei, Yahoo"), "XETR:DAX": ("yahoo:^GDAXI", "DAX, Yahoo"), "CBOE:SKEW": ("yahoo:^SKEW", "Cboe, Yahoo"), "TVC:US01Y": ("fred:DGS1", "Treasury, FRED"),
        "TVC:US02Y": ("fred:DGS2", "Treasury, FRED"), "TVC:US03Y": ("fred:DGS3", "Treasury, FRED"), "TVC:US05Y": ("fred:DGS5", "Treasury, FRED"), "TVC:US10Y": ("fred:DGS10", "Treasury, FRED")}
# the Fed's daily currency rates: how many of it buy a dollar (-1) or how many dollars buy it (1)
H10 = {"JPY": ("DEXJPUS", -1), "CHF": ("DEXSZUS", -1), "KRW": ("DEXKOUS", -1), "SGD": ("DEXSIUS", -1), "TWD": ("DEXTAUS", -1), "INR": ("DEXINUS", -1), "SEK": ("DEXSDUS", -1), "NOK": ("DEXNOUS", -1), "DKK": ("DEXDNUS", -1),
       "HKD": ("DEXHKUS", -1), "AUD": ("DEXUSAL", 1), "NZD": ("DEXUSNZ", 1), "GBP": ("DEXUSUK", 1), "EUR": ("DEXUSEU", 1), "CAD": ("DEXCAUS", -1), "MXN": ("DEXMXUS", -1), "THB": ("DEXTHUS", -1), "MYR": ("DEXMAUS", -1)}
BIS = "CLP PKR ISK IDR PHP MAD HUF ILS RON PEN KRW TWD SGD INR SEK NOK DKK HKD THB MYR BRL MXN ZAR".split()
PAIR = re.compile(r"^(?:FX|FX_IDC|OANDA|SAXO|CAPITALCOM):([A-Z]{3})([A-Z]{3})$")
PUBLISHER = {"fred": "FRED", "tv": "his TradingView bank", "cftc": "CFTC", "bis": "BIS", "ecb": "ECB", "worldbank": "World Bank", "oecd": "OECD", "imf": "IMF", "eurostat": "Eurostat"}
LATE = ("FRED",)                                                   # a FRED number of a day is out the day after


def chosen(tv):
    """his lists that are about risk on and risk off, the two kinds apart; the longest first"""
    out = []
    for x in tv.get("lists") or []:
        k = rules.about(x.get("name"))
        if k:
            out.append({"id": str(x["id"]), "name": re.sub(r"\s+", " ", x["name"]).strip(), "onoff": k == 2, "rows": list(dict.fromkeys(s for s in x.get("symbols") or [] if not s.startswith("###")))})
    return sorted(out, key=lambda x: (not x["onoff"], -len(x["rows"])))


def other(s, name):
    """a 3-month or a 10-year rate handed out for a bond of another length"""
    m = re.match(r"^TVC:[A-Z]{2}(\d+)(M?)Y$", s)
    n = name or ""
    return bool(m and (("3-Month or 90-Day" in n and m[1] + m[2] != "03M") or ("Long-Term Government Bond Yields: 10-Year" in n and m[1] + m[2] != "10")))


def parts(rows):
    return sorted(set(rows) | {k for s in rows if G.is_expr(s) for k in G.legs(G.parse(s))})


# ---------- reading ----------
def gather():
    import lambda_function as E                                      # the risk switch's own readers
    import store as ST
    t0, got, notes = time.time(), {"rows": {}, "yahoo": {}, "fred": {}, "bank": {}, "bis": {}}, {}
    E.put_json = lambda *a, **k: 0                                 # this job keeps no copies
    s3 = E.client()
    src = E.Sources(s3, datetime.now(timezone.utc))
    tv = ST.get(LISTS)
    lists = chosen(tv or {})
    if not lists:
        raise RuntimeError("no list about risk on, risk off; the last document stays")
    ids = parts([s for x in lists for s in x["rows"]])
    hist = ST.get("data/risk-on-off/history.json")
    src.key()

    def many(kind, xs, f, n):
        def one(x):
            for k in range(2):
                try:
                    return x, [(G.dn(a), float(v)) for a, v in f(x)]
                except Exception as ex:  # noqa: BLE001 - one source that is missing costs its row
                    err = type(ex).__name__
                    time.sleep(1)
            notes.setdefault(kind, []).append("%s (%s)" % (x, err))
            return x, None
        with ThreadPoolExecutor(n) as pool:
            got[kind].update({x: r for x, r in pool.map(one, xs) if r})
    want = {k: sorted({v.split(":", 1)[1] for v, _ in SAME.values() if v.startswith(k + ":")}) for k in ("yahoo", "fred", "bank")}
    many("fred", sorted(set(want["fred"]) | {v for v, _ in H10.values()}), src.fred, 6)
    many("bank", want["bank"], src.bank, 6)
    us = {s: feeds.US.match(s).group(2).replace(".", "-") for s in ids if feeds.US.match(s)}
    many("yahoo", sorted(set(want["yahoo"]) | set(us.values())), src.yahoo, 6)
    print("yahoo, fred", len(got["yahoo"]), len(got["fred"]), round(time.time() - t0), flush=True)
    way, r = feeds.ways(ST.get("data/symbol-map.json")), feeds.Reader()

    def one(s):
        best = None
        for c in ([way[s][0]] if s in way else []) + [s]:
            try:
                d = r.L.fetch_series(c)
            except Exception:  # noqa: BLE001 - a row no bank holds is counted below
                continue
            o = [(str(a)[:10], float(v)) for a, v in d.get("obs") or [] if v is not None]
            if len(o) < 21 or other(s, d.get("name")) or feeds.another_thing(s, d.get("name")) or feeds.stranger(s, d.get("name"), d.get("provider")) or feeds.mode_of(s, d.get("name"), way[s][1] if s in way and c == way[s][0] else None):
                continue
            if all(len(a) == 10 for a, _ in o) and (best is None or o[0][0] < best[0][0][0] and o[-1][0] >= best[0][-1][0][:7]):
                best = (o, str(d.get("name") or "")[:90], str(d.get("provider") or ""))
        return s, best
    with ThreadPoolExecutor(16) as pool:
        for s, b in pool.map(one, [s for s in ids if s not in SAME and not PAIR.match(s)]):
            if b:
                got["rows"][s] = ([(G.dn(a), v) for a, v in b[0]], b[1], b[2])
    r.online = True

    def rate(c):
        return [(str(a)[:10], v) for a, v in r.L.fetch_series("bisfx:%s:USD:D" % c)["obs"] if v is not None]
    many("bis", BIS, rate, 6)
    r.close()
    bank = feeds.Bank.load()
    print("directory, bis", len(got["rows"]), len(got["bis"]), round(time.time() - t0), flush=True)
    return {"tv": tv.get("generated_at"), "lists": lists, "hist": hist, "us": us, "notes": notes, "series": bank.series(), "facts": bank.m, **got}


# ---------- judging ----------
PLAIN = {"SP:SPX": "S&P 500", "CAPITALCOM:COPPER": "Copper", "TVC:GOLD": "Gold", "TVC:VIX": "VIX", "TVC:MOVE": "MOVE, fear in bonds", "AMEX:CPER": "Copper fund", "FRED:FEDFUNDS": "Fed funds rate", "TVC:DXY": "Dollar index"}
LAND = {"AU": "Australia", "CA": "Canada", "CH": "Switzerland", "CL": "Chile", "CN": "China", "DE": "Germany", "EU": "Euro area", "FR": "France", "GB": "United Kingdom", "HK": "Hong Kong", "ID": "Indonesia", "IN": "India", "IS": "Iceland", "IT": "Italy", "JP": "Japan",
        "KR": "South Korea", "NO": "Norway", "NZ": "New Zealand", "PE": "Peru", "PH": "Philippines", "RO": "Romania", "SE": "Sweden", "SG": "Singapore", "TW": "Taiwan", "US": "United States", "ZA": "South Africa"}
SIGN = {"-": " less ", "/": " against ", "+": " plus ", "*": " times "}


def label(s, d, more):
    """what a ticker is, in words: his own name file first, then the name its history came with"""
    def one(k):
        x = more.get(k)
        n = PLAIN.get(k) or (x[0] if isinstance(x, list) else x) or (d["rows"].get(k) or ("", ""))[1] or str((d["facts"].get(k) or {}).get("name") or "") or k.split(":")[-1]
        m = re.match(r"TVC:([A-Z]{2})(\d+)(M?)Y$", k)
        if m:
            n = "%s %d %s Government Bonds Yield" % (LAND.get(m[1], m[1]), int(m[2]), "Month" if m[3] else "Year")
        if n.isupper() and len(n) > 12:
            n = n.title().replace("U.S. ", "US ").replace("U.s. ", "US ")
        return re.sub(r"\s+", " ", re.sub(r" LSEG|\bTVC:", "", n)).replace("Government Bonds Yield", "government bond yield").strip()
    if not G.is_expr(s):
        return one(s)
    legs = G.legs(G.parse(s))
    if len(legs) == 2 and not s.startswith("1") and s.startswith(legs[0]) and s.endswith(legs[1]):
        return one(legs[0]) + SIGN.get(s[len(legs[0]):-len(legs[1])].strip(), " and ") + one(legs[1])
    if len(legs) == 1 and s.startswith("1"):
        return ("One divided by " if s[1] == "/" else "One less ") + one(legs[0])
    return re.sub(r"[A-Z0-9_]+:[A-Z0-9_.!]+", lambda m: one(m[0]), s)


def score(d, more):
    hist = d["hist"]
    t = J.Table(hist["d"], hist["spx"])
    g = G.Grid(today=hist["d"][-1])
    allrows = list(dict.fromkeys(s for x in d["lists"] for s in x["rows"]))
    S = {k: v for k, v in d["series"].items() if not other(k, v[3])}
    like, how = stands.fill(S, parts(allrows), g, G)
    S.update(like)
    usd = {}
    for c in set(H10) | set(d["bis"]):
        r = []
        if c in H10 and H10[c][0] in d["fred"]:
            r = [(a, v ** H10[c][1]) for a, v in d["fred"][H10[c][0]]]
        if c in d["bis"]:
            r = [x for x in d["bis"][c] if not r or x[0] < r[0][0]] + r
        if c == "EUR" and r and "FX:EURUSD" in S:                  # before 1999 the mark's line
            r = [(int(a), float(v)) for a, v in zip(*S["FX:EURUSD"][:2]) if a < r[0][0]] + r
        if r:
            usd[c] = r
    memo, came, cur = {}, {}, {}

    def money(c):
        if c not in cur:
            cur[c] = np.ones(t.n) if c == "USD" else t.on(usd[c]) if c in usd else None
        return cur[c]

    def atom(s):
        if s in memo:
            return memo[s]
        memo[s] = out = None
        m = PAIR.match(s)
        if s in SAME:
            q, w = SAME[s]
            k, i = q.split(":", 1)
            r = d[k].get(i)
            out, came[s] = (t.on(r, 1 if k == "fred" else 0) if r else None), w
        elif m and money(m[1]) is not None and money(m[2]) is not None:
            out, came[s] = money(m[1]) / money(m[2]), "daily rates of the Fed and the BIS"
            w = t.on(list(zip(*S[s][:2]))) if s in S else None
            if w is not None:
                out = np.where(np.isfinite(out), out, w)
        if out is None:
            r = d["yahoo"].get(d["us"].get(s, "")) if not s.startswith("CBOE:GAA") else None
            if r:
                came[s] = "Yahoo"
            x = d["rows"].get(s)
            if x and not other(s, x[1]) and x[0][-1][0] > t.num[-1] - 200 and (r is None or x[0][0][0] < r[0][0]):
                r, came[s] = x[0], PUBLISHER.get(x[2].lower(), x[2]) or "our own bank"
            if s in S:
                a, v = G.changed(*S[s][:3])
                w = [(int(p), float(q)) for p, q in zip(a, v)]
                if r is None:
                    r = w
                else:                                              # the weekly bank goes in front where it is longer and agrees
                    e = [p for p in w if p[0] < r[0][0] - 3]
                    near = next((q for p, q in w if abs(p - r[0][0]) <= 6), None)
                    if len(e) > 20 and near is not None:
                        if abs(r[0][1] - near) <= .03 * abs(near) + 1e-9:
                            r = e + r
                        elif len(w) > 1.3 * len({(p + 5) // 7 for p, _ in r}):
                            r = w
            out = t.on(r, 1 if s.split(":")[0] in LATE else 0) if r and len(r) > 30 else None
        memo[s] = out
        return out
    rows = []
    at = {x["id"]: i for i, x in enumerate(d["lists"])}
    for s in allrows:
        w = how.get(s)
        near = w[0] == "near" if w else any(how.get(k, ("",))[0] == "near" for k in (G.legs(G.parse(s)) if G.is_expr(s) else ()))
        z = {"s": s, "n": label(s, d, more)[:140], "l": [at[x["id"]] for x in d["lists"] if s in x["rows"]]}
        k = rules.kind(s)
        if k is None:
            rows.append({**z, "no": "way"})
            continue
        x = J.read(s, t, atom)
        o = J.result(J.vote(x, k), t) if x is not None and np.isfinite(x).sum() > 300 else None
        if o is None:
            rows.append({**z, "no": "history"})
            continue
        z.update({"way": [k[1], rules.LINE[k[0]]], "src": came.get(s) or (stands.words(*w) if w else "each part on its own" if G.is_expr(s) else "our own bank"), **o})
        if near:                                                   # another fund or series in its place is named and is never a pass
            z.update({"near": stands.words(*w) if w else "a part of it is read from something like it", "top": False})
        rows.append(z)
    return document(d, rows, t)


def document(d, rows, t):
    L, parts_ = d["lists"], []
    for i, x in enumerate(L):
        parts_.append({"id": x["id"], "n": x["name"], "onoff": x["onoff"], **count([r for r in rows if i in r["l"]])})
    first = {i for i, x in enumerate(L) if x["onoff"]}
    a, b = [r for r in rows if set(r["l"]) & first], [r for r in rows if not set(r["l"]) & first]
    order = {"y": 0, "l": 1, "n": 2}
    rows.sort(key=lambda r: ("no" in r, "near" in r, not r.get("top"), sum(order[c] for c in r.get("c", "nnn")), r["luck"] if r.get("luck") is not None else 101, -gap(r)))
    return {"engine": "risk-lists", "version": VERSION, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "as_of": t.days[-1], "captured": d["tv"], "good": J.GOOD,
            "crises": [{k: f[k] for k in ("id", "name", "what", "from", "half", "to", "fall")} for f in t.frames], "onoff": count(a), "about": count(b), "lists": parts_, "rows": rows}


def gap(r):
    return r["late"][1] - r["late"][0] if r.get("late") else -99


def count(R):
    own = [r for r in R if "c" in r and "near" not in r]
    full = [r for r in own if "l" not in r["c"]]
    return {"of": len(R), "read": sum("c" in r for r in R), "near": sum("near" in r for r in R), "late98": sum(r["c"][0] == "l" for r in own), "held2": sum(r["c"] == "lyy" for r in own), "full": len(full),
            "held": sum(r["c"] == "yyy" for r in full), "lucky": round(sum((r["luck"] or 0) for r in full) / 100, 1), "top": sum(bool(r.get("top")) for r in own), "none": sum("no" in r for r in R),
            "on": sum(r.get("now") == 1 for r in R if r.get("top")), "off": sum(r.get("now") == -1 for r in R if r.get("top"))}


def shipped():
    """the names the site shows for his tickers, which were looked up one by one (jh-watchlist-names.js)"""
    try:
        x = (ROOT / "jh-watchlist-names.js").read_text(encoding="utf-8")
        return json.JSONDecoder().raw_decode(x[x.index("window.JH_WL_NAMES=") + 19:])[0]
    except (OSError, ValueError):
        return {}


def main(args):
    if args[:1] == ["judge"]:
        d = pickle.load(open(args[1], "rb"))
    else:
        d = gather()
        if args[:1] == ["gather"]:
            pickle.dump(d, open(args[1], "wb"))
            return
    t0 = time.time()
    doc = score(d, shipped())
    doc["notes"] = {k: len(v) for k, v in d["notes"].items()}
    print(json.dumps({k: doc[k] for k in ("as_of", "captured", "onoff", "about", "notes")}), round(time.time() - t0), flush=True)
    if doc["onoff"]["read"] < .75 * doc["onoff"]["of"]:
        raise RuntimeError("too many rows without a history today; the last document stays")
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
    if args[:1] == ["judge"]:
        Path(args[2]).write_bytes(body)
        return
    import store as ST
    ST.s3().put_object(Bucket=ST.BUCKET, Key=OUT, Body=gzip.compress(body, 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=600")
    print("written", OUT, len(body), flush=True)
    peso = d["bis"].get("CLP") or []
    if len(peso) > 5000:                                           # the switch's Chilean peso before the market's own closes: the BIS's daily rate, pesos for a dollar, kept in its private bank
        rows = [[G.iso(a), round(1 / v, 4)] for a, v in peso if v]
        ST.s3().put_object(Bucket=ST.BUCKET, Key=PESO, Body=gzip.compress(json.dumps({"on": doc["as_of"], "rows": rows}).encode(), 6), ContentType="application/gzip")
        print("written", PESO, len(rows), rows[-1][0], flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
