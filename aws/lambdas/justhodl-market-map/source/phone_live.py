"""The phone app's figures of the running session, one small file (Khalid, 2027-01-01: "Keep working on improving ... my mobile app").

His phone drew its heat maps from a file made once a day after the close, so at midday they still showed yesterday. This writes, with
every run of the five-minute lane, the day's change of every S&P 500 member and of every large fund, how many US stocks rise and fall,
how many stand at a high or a low of the year, and the stocks that move most and trade most. Nothing is asked for again: the closes come
from the upside desk's rings, today's prices from the forming bar, metals, energy, food and coins from the maps drawn a moment before.
Before the open and on a day off it holds the last finished session. compute() is pure; build() reads and writes.

Writes data/moves/live.json: {session, live, at, stocks {symbol: % on the day}, funds {symbol: %}, wide {up, down, flat, n, high, low},
up / down / most / odd = [[symbol, name, % on the day, $ million traded, times its usual day, price], ...]}.
"""
from __future__ import annotations

import gzip
import json
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

BUCKET = "justhodl-dashboard-live"
TODAY_KEY = "data/warm/polygon-full/today.json.gz"
ETFS_KEY = "data/smart-money-footprints/etfs.json"
OUT_KEY = "data/moves/live.json"
NY = ZoneInfo("America/New_York")
USUAL = 20e6          # a stock that trades less than this on a usual day is left off the lists: one order moves it
MIN_PX = 5
MOST = 25
SPARE = 120           # more than shown, so that a fund nobody lists can fall out once its name is asked for
WORTH = 1e9
WHO = {}              # {ticker: (name, market value)}, kept while the machine stays warm
LISTS = ("up", "down", "most", "odd")
RATIOS = (2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50)


def _num(v):
    return v if isinstance(v, (int, float)) and v == v and v not in (float("inf"), float("-inf")) else None


def prices(today):
    """{symbol: (close, $ traded)} of names that traded after the open of the file's own session."""
    f = (today or {}).get("fields") or ["o", "h", "l", "c", "v", "vw", "updated_ms"]
    ic, iv, iw, iu = (f.index(k) if k in f else None for k in ("c", "v", "vw", "updated_ms"))
    session, out = (today or {}).get("session"), {}
    for t, r in ((today or {}).get("rows") or {}).items():
        g = lambda i: _num(r[i]) if i is not None and i < len(r) else None          # noqa: E731
        c, v, w, u = g(ic), g(iv), g(iw), g(iu)
        if not c or c <= 0:
            continue
        if u:
            st = datetime.fromtimestamp(u / 1000.0, tz=NY)
            if st.date().isoformat() != session or (st.hour, st.minute) < (9, 30):
                continue
        out[t] = (c, v * (w or c) if v else None)
    return out


def split_like(prev, c, known):
    """A share count that changed this morning, not a move: a recorded split of today, or a jump that is a split ratio to within 3%."""
    r = c / prev
    if known and abs(r / known - 1) < 0.25:
        return True
    return (r < 0.56 or r > 1.8) and any(abs(r * k - 1) < 0.03 or abs(r / k - 1) < 0.03 for k in RATIOS)


def compute(rings, usual, as_of, today, members, funds, recorded=None, now=None, other=()):
    """The document without names, or None when there is nothing to say. rings = closes up to as_of, newest last.
    other = what is not a common stock (funds of every kind, but foreign companies' US shares too): left out of the counts, and of the
    lists unless it turns out to have a company's name."""
    now = now or datetime.now(timezone.utc)
    session, px = (today or {}).get("session"), prices(today)
    fresh = bool(session and (not as_of or session > as_of) and len(px) > 1000)
    if not fresh and session != as_of:
        px = {}
    day, by = (session if fresh else as_of), ((recorded or {}).get("by") or {})
    if not day:
        return None
    t_ny = now.astimezone(NY)
    live = fresh and t_ny.date().isoformat() == session and (9, 30) <= (t_ny.hour, t_ny.minute) < (16, 15)
    chg, rows, wide = {}, [], dict.fromkeys(("up", "down", "flat", "n", "high", "low"), 0)
    for t, r in rings.items():
        if len(r) < (2 if fresh else 3):
            continue
        prev, c = (r[-1], (px.get(t) or (None,))[0]) if fresh else (r[-2], r[-1])
        if not c or not prev or prev <= 0 or (px and t not in px):          # a name that no longer trades keeps its old closes
            continue
        if split_like(prev, c, next((f for d, f in by.get(t, ()) if d == day), None)):
            continue
        ch = round((c / prev - 1) * 100, 2)
        chg[t] = ch
        if t in funds:
            continue
        if t not in other:
            wide["n"] += 1
            wide["up" if ch > 0 else "down" if ch < 0 else "flat"] += 1
            year = (r if fresh else r[:-1])[-251:]
            if len(year) >= 250:
                wide["high"] += c > max(year)
                wide["low"] += c < min(year)
        u, got = _num((usual or {}).get(t)), (px.get(t) or (None, None))[1]
        if u and u >= USUAL and c >= MIN_PX:
            rows.append([t, "", ch, round(got / 1e6) if got else None, round(got / u, 1) if got else None, round(c, 2)])
    if wide["n"] < 1000:
        return None
    up, down = sorted((x for x in rows if x[2] > 0), key=lambda x: -x[2]), sorted((x for x in rows if x[2] < 0), key=lambda x: x[2])
    sold = [x for x in rows if x[3]]
    return {"engine": "market-map", "session": day, "before": as_of if fresh else None, "live": live, "at": (today or {}).get("as_of") if fresh else None,
            "made": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "stocks": {t: chg[t] for t in members if t in chg},
            "funds": {t: chg[t] for t in sorted(funds) if t in chg}, "wide": wide, "up": up[:SPARE], "down": down[:SPARE],
            "most": sorted(sold, key=lambda x: -x[3])[:SPARE], "odd": sorted((x for x in sold if x[4] and x[4] >= 1.5), key=lambda x: -x[4])[:SPARE],
            "rule": "US stocks worth $1 billion and more that trade at least $20 million on a usual day"}


def extra(goods, coins):
    """The day's change of metals, energy, food and coins, under the symbols of the maps drawn just before."""
    out = {x["t"]: round(x["c"], 2) for x in (goods or {}).get("tiles") or [] if _num(x.get("c")) is not None and x.get("lv")}
    out.update({x["t"] + "-USD": round(x["c"], 2) for x in (coins or {}).get("tiles") or [] if _num(x.get("c")) is not None})
    return out


def _get(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def _try(s3, key, quiet=False):
    try:
        return _get(s3, key)
    except Exception as e:                                        # noqa: BLE001 - one missing document never stops the rest
        if not quiet:
            print(f"[phone-live] {key}: {str(e)[:80]}")
        return None


def plain(n):
    """"Apple Inc. Common Stock" is Apple."""
    n = re.sub(r"\s*(-\s*)?(Class [A-C]\b.*|Common (Stock|Shares).*|Ordinary Shares.*|American Depositary.*|\(The\))$", "", str(n or "")).strip(" ,-")
    n = re.sub(r"(,? (Inc|Corp|Corporation|Incorporated|Company|Co|Ltd|Limited|plc|PLC|N\.V|NV|S\.A|PBC|Holdings?))\.?$", "", n)
    return n.strip(" ,&")[:40]


def name_all(s3, doc):
    """Every list down to what is shown, each with its company's name. What has no company file is a fund or a dead ticker, and a company
    worth less than a billion dollars is moved by a handful of orders: both fall out."""
    want = {x[0] for l in LISTS for x in doc[l]} - set(WHO)
    if want:
        with ThreadPoolExecutor(12) as ex:
            for t, d in zip(sorted(want), ex.map(lambda t: _try(s3, f"data/smart-money-footprints/t/{t}.json", quiet=True) or {}, sorted(want))):
                WHO[t] = (plain(d.get("n")), _num(d.get("mcap")) or 0)
    for l in LISTS:
        doc[l] = [[x[0], WHO[x[0]][0], *x[2:]] for x in doc[l] if WHO[x[0]][0] and WHO[x[0]][1] >= WORTH][:MOST]


def build(s3, rings, usual, as_of, members, recorded, other=()):
    e = _try(s3, ETFS_KEY) or {}
    cols = e.get("columns") or []
    funds = {r[cols.index("t")] for r in e.get("rows") or []} if "t" in cols else set()
    if len(funds) < 1000:                                         # without the list of funds a leveraged fund would lead every list
        return "no list of funds"
    doc = compute(rings, usual, as_of, _try(s3, TODAY_KEY), members, funds, recorded, other=set(other or ()))
    if not doc:
        return "nothing to say"
    name_all(s3, doc)
    doc["more"] = extra(_try(s3, "data/commodity-map.json"), _try(s3, "data/crypto-map.json"))
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(doc, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="max-age=120")
    return f"{doc['session']} live={doc['live']} stocks={len(doc['stocks'])} funds={len(doc['funds'])} wide={doc['wide']}"
