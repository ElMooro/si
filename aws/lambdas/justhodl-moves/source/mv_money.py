"""The Money screen of the phone app: Treasury auctions, repo and the Fed, small enough for a phone (data/moves/money.json). Pure."""
from bisect import bisect_right

from mv_yields import quarters

TERMS = ["4-Week", "6-Week", "8-Week", "13-Week", "17-Week", "26-Week", "52-Week", "2-Year", "3-Year", "5-Year", "7-Year", "10-Year", "20-Year", "30-Year"]


def median(v):
    s, n = sorted(v), len(v)
    return (s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2) if n else None


def share(v, x):
    """Where x stands among v: 100 = the highest of them."""
    s = sorted(v)
    return round(100 * bisect_right(s, x) / len(s)) if s else None


def auctions(by, upcoming, most=36):
    """by: {term: {date: {btc, pd, ind, size, y}}}. Each sale against the twelve before it, and its rank among the last five years' worth."""
    rec, terms = [], {}
    for t, days in by.items():
        l = sorted(days.items())
        for i in range(max(12, len(l) - 20), len(l)):
            d, a = l[i]
            was = [x for _, x in l[i - 12:i]]
            five = [x["btc"] for q, x in l[:i + 1] if q >= f"{int(d[:4]) - 5}{d[4:]}" and x["btc"]]
            b, p = [x["btc"] for x in was if x["btc"]], [x["pd"] for x in was if x["pd"] is not None]
            rec.append({"d": d, "t": t, "size": round(a["size"] / 1e9, 1) if a["size"] else None, "btc": a["btc"], "btc0": round(median(b), 2) if b else None, "rank": share(five, a["btc"]) if a["btc"] and len(five) >= 12 else None, "pd": _r(a["pd"]), "pd0": _r(median(p)) if p else None, "ind": _r(a["ind"]), "y": a["y"]})
        if t in TERMS:
            k = l[-60:]
            terms[t] = {"d": [d for d, _ in k], "btc": [a["btc"] for _, a in k], "y": [a["y"] for _, a in k], "q": quarters(days)}
    rec.sort(key=lambda r: (r["d"], TERMS.index(r["t"]) if r["t"] in TERMS else 99), reverse=True)
    return {"recent": rec[:most], "terms": terms, "next": upcoming}


def _r(x):
    return None if x is None else round(x, 1)


def tail(rows, n, step=1, k=1.0, digits=2):
    l = rows[-n:]
    l = [x for i, x in enumerate(l) if (len(l) - 1 - i) % step == 0]
    return [[d, round(v * k, digits)] for d, v in l]


def build(src):
    f, tb = src["fred"], src.get("buyers") or {}
    get = lambda s: f.get(s) or []                          # noqa: E731
    fed = tb.get("fed") or {}
    return {
        "auctions": auctions(src["sales"], src.get("upcoming") or []),
        "repo": {"sofr": tail(get("SOFR"), 260), "low": tail(get("DFEDTARL"), 380), "high": tail(get("DFEDTARU"), 380), "vol": tail(get("SOFRVOL"), 260, 1, 1, 0), "rrp": tail(get("RRPONTSYD"), 1300, 5, 1, 1), "fails": tail(src.get("fails") or [], 520, 1, 1e-9, 1), "gcf": {k: (tb.get("repo") or {}).get(k) for k in ("date", "tsy_rate", "mbs_rate", "tsy_volume_bn")}},
        "fed": {"assets": tail(get("WALCL"), 1300, 2, 1e-6, 3), "tsy": tail(get("TREAST"), 1300, 2, 1e-6, 3), "reserves": tail([r for r in get("WRESBAL") if r[0] >= "2003"], 1300, 2, 1e-6, 3), "cash": tail(get("WTREGEN"), 260, 1, 1e-3, 0),
                "weeks": [[w["week"], w.get("bought_in_operations_bn"), w.get("change_bn")] for w in reversed(tb.get("fed_weekly") or [])], "said": fed.get("headline"), "bought_4w": fed.get("bought_4w_bn"), "bought_52w": fed.get("bought_52w_bn"), "as_of": fed.get("as_of")},
        "buybacks": src.get("buybacks") or [],
    }
