"""justhodl-index-movers -- which members moved an index, in index points (the job of Bloomberg MOV / IMAP).

For the S&P 500, the Dow and the Russell 2000, over 1 day, 1 week, 1 month, 3 and 6 months: each member's points of
the index's move, the biggest lifts and drags, the sum per sector, how many members rose and fell, and how much of the
index's own move the members explain.

Sources: the site's own stores, read from S3 -- the issuer's published holdings for IVV (S&P 500) and IWM (Russell 2000)
from the ETF bank, and the strength desk's last session (data/strength-wide.json: each stock's close and its returns
against SPY over 1/5/21/63/126 sessions, with SPY's own); Financial Modeling Prep for the three index levels and the
Dow's members. Writes data/index-movers.json and data/index-movers/history.json (one line per session, kept from the
first run on, since the weights of the past are not published for free). No signal is logged.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import im_core as M
import fmp_bankfirst; fmp_bankfirst.install()           # index levels and the Dow's members come from the stored histories; FMP is asked only for what they lack (aws/shared/fmp_bankfirst.py)

ENGINE = "justhodl-index-movers"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/index-movers.json"
HIST = "data/index-movers/history.json"
STATE = "data/index-movers/_state.json"
WIDE = "data/strength-wide.json"
HOLD = "data/warm/etf-bank/holdings/%s.json.gz"
UA = "JustHodl-IndexMovers/1.0"
TOP = 25
KEEP = 1500
INDEXES = [
    {"id": "spx", "name": "S&P 500", "level": "^GSPC", "kind": "cap", "fund": "IVV"},
    {"id": "dji", "name": "Dow Jones Industrial Average", "level": "^DJI", "kind": "price", "fund": None},
    {"id": "rut", "name": "Russell 2000", "level": "^RUT", "kind": "cap", "fund": "IWM"},
]
SOURCES = [
    {"name": "iShares fund holdings (IVV, IWM)", "url": "https://www.ishares.com/", "note": "weights as the issuer published them"},
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/", "note": "index levels and the Dow's members"},
    {"name": "JustHodl strength desk", "url": "/strong.html", "note": "each member's close and returns (Polygon daily bars)"},
]


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=45, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl="max-age=%d" % max_age)


def levels(key, sym):
    url = "https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&apikey=%s" % (urllib.parse.quote(sym), urllib.parse.quote(key))
    data = http_json(url)
    rows = sorted({str(x["date"])[:10]: float(x.get("price", x.get("close"))) for x in data if isinstance(x, dict) and x.get("date")}.items())
    return rows[-300:]


def dow_members(key, client):
    try:
        data = http_json("https://financialmodelingprep.com/stable/dowjones-constituent?apikey=%s" % urllib.parse.quote(key))
        syms = [x["symbol"] for x in data if isinstance(x, dict) and x.get("symbol")]
        if len(syms) >= 25:
            return syms, "fmp"
    except Exception:  # noqa: BLE001
        pass
    held = get_json(client, STATE) or {}
    return held.get("dow_members") or [], "kept from the last run"


def wide_rows(doc):
    cols = doc["cols"]
    return {r[0]: dict(zip(cols, r)) for r in doc["rows"]}


def lookup(rows, t):
    if not t:
        return None
    if t in rows:
        return rows[t]
    for alt in (t[:-1] + "." + t[-1], t.replace("/", "."), t.replace(".", "")):
        if alt in rows:
            return rows[alt]
    return None


def r2(x):
    return None if x is None else round(x, 2)


def build_index(ix, rows, spy, lvl, as_of, prior, hold=None, dow=None):
    dates = [d for d, _ in lvl]
    if as_of not in dates:
        return {"id": ix["id"], "name": ix["name"], "error": "the index level for %s is not served yet" % as_of}
    pos = dates.index(as_of)
    level_now = lvl[pos][1]
    members, notes = {}, []
    if ix["kind"] == "cap":
        eq = [h for h in hold.get("rows", []) if h.get("cls") == "Equity" and h.get("w") and h.get("t") and h.get("t") != "-"]
        w_h, meta = {}, {}
        for h in eq:
            row = lookup(rows, h["t"])
            key = row["t"] if row else h["t"]
            w_h[key] = w_h.get(key, 0.0) + float(h["w"])
            meta[key] = {"name": (row or {}).get("name") or h.get("n"), "sector": h.get("sector"), "found": bool(row)}
        covered = sum(w for t, w in w_h.items() if meta[t]["found"]) / (sum(w_h.values()) or 1) * 100
        notes.append("Weights from %s's holdings published for %s; members found in the price desk carry %.1f%% of the weight." % (ix["fund"], hold.get("as_of"), covered))
        r1 = {t: M.member_return("1d", rows[t], spy) for t in w_h if t in rows}
        if hold.get("as_of") == prior:
            w_now = M.roll_weights(w_h, r1)
        else:
            w_now = w_h
            if hold.get("as_of") != as_of:
                notes.append("The holdings are older than the last session, so weights are a little off.")
    else:
        w_now, meta, covered = {}, {}, 0.0
        for t in dow:
            row = lookup(rows, t)
            if row:
                meta[row["t"]] = {"name": row.get("name"), "sector": row.get("sector"), "found": True}
        covered = len(meta) / (len(dow) or 1) * 100
        notes.append("%d of the Dow's %d members found in the price desk." % (len(meta), len(dow)))
    out = {"id": ix["id"], "name": ix["name"], "kind": ix["kind"], "level": round(level_now, 2), "date": as_of, "coverage": round(covered, 1),
           "notes": notes, "periods": {}}
    divisor = None
    for pid, label, n, _, _ in M.PERIODS:
        if pos - n < 0:
            continue
        level_start = lvl[pos - n][1]
        tick = list(w_now) if ix["kind"] == "cap" else list(meta)
        rets = {t: M.member_return(pid, rows[t], spy) for t in tick if t in rows}
        rets = {t: v for t, v in rets.items() if v is not None}
        if ix["kind"] == "cap":
            pts, w0 = M.cap_points(level_start, w_now, rets)
        else:
            prices = {t: rows[t]["c"] for t in meta if rows[t].get("c")}
            pts, divisor = M.price_points(prices, rets, level_now)
            tot = sum(prices.values()) or 1
            w0 = {t: p / tot for t, p in prices.items()}
        change = level_now - level_start
        lifted = sorted(pts.items(), key=lambda kv: -kv[1])
        def item(t):
            return {"t": t, "name": meta.get(t, {}).get("name"), "sector": meta.get(t, {}).get("sector"), "pts": r2(pts[t]),
                    "ret": r2(rets.get(t)), "w": round((w0.get(t) or 0) * 100, 3)}
        out["periods"][pid] = {
            "label": label, "sessions": n, "start": lvl[pos - n][0], "level_start": round(level_start, 2),
            "change_pts": r2(change), "change_pct": r2((level_now / level_start - 1) * 100),
            "members_pts": r2(sum(pts.values())), "explained": r2(sum(pts.values()) / change * 100) if abs(change) > 1e-9 else None,
            "up": sum(1 for v in rets.values() if v > 0), "down": sum(1 for v in rets.values() if v < 0), "n": len(rets),
            "top": [item(t) for t, v in lifted[:TOP] if v > 0], "bottom": [item(t) for t, v in lifted[::-1][:TOP] if v < 0],
            "sectors": M.rollup(pts, rets, w0, {t: meta.get(t, {}).get("sector") for t in pts}),
            "all": [[t, r2(pts[t]), r2(rets.get(t))] for t, _ in lifted],
            "top10_share": r2(sum(v for _, v in sorted(pts.items(), key=lambda kv: -abs(kv[1]))[:10]) / change * 100) if abs(change) > 1e-9 else None}
    if divisor:
        out["divisor"] = round(divisor, 6)
    out["members"] = {t: [m.get("name"), m.get("sector")] for t, m in meta.items()}
    return out


def lambda_handler(event=None, context=None):
    t0 = time.time()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    client = s3()
    key = fmp_key()
    wide = get_json(client, WIDE)
    rows = wide_rows(wide)
    spy = (wide.get("benchmark") or {}).get("h_ret") or {}
    as_of, prior = wide.get("as_of"), wide.get("prior_session")
    dow, dow_src = dow_members(key, client)
    out, errors = [], {}
    for ix in INDEXES:
        try:
            lvl = levels(key, ix["level"])
            hold = get_json(client, HOLD % ix["fund"]) if ix["fund"] else None
            out.append(build_index(ix, rows, spy, lvl, as_of, prior, hold=hold, dow=dow))
        except Exception as e:  # noqa: BLE001
            errors[ix["id"]] = "%s: %s" % (type(e).__name__, str(e)[:200])
            out.append({"id": ix["id"], "name": ix["name"], "error": "could not be built this run"})
    doc = {"engine": ENGINE, "version": VERSION, "generated": today, "as_of": as_of, "sources": SOURCES,
           "periods": [{"id": p[0], "label": p[1], "sessions": p[2]} for p in M.PERIODS], "indexes": out,
           "notes": ["Points are each member's share of the index's move: the index level at the start times the member's weight at the start times its return.",
                     "Dow points are price changes divided by the Dow divisor, worked out from the members' closes and the index level.",
                     "Explained is how much of the index's own move the members add up to; weights and prices a day apart keep it near, not at, 100%."],
           "errors": errors}
    put_json(client, DOC, doc)
    hist = get_json(client, HIST) or {"engine": ENGINE, "days": []}
    days = [d for d in hist.get("days", []) if d.get("date") != as_of]
    line = {"date": as_of}
    for ix in out:
        p = (ix.get("periods") or {}).get("1d")
        if p:
            line[ix["id"]] = {"pts": p["change_pts"], "pct": p["change_pct"], "up": p["up"], "down": p["down"],
                              "top": [[x["t"], x["pts"]] for x in p["top"][:5]], "bottom": [[x["t"], x["pts"]] for x in p["bottom"][:5]],
                              "sectors": [[s["group"], s["pts"]] for s in p["sectors"]]}
    days.append(line)
    days.sort(key=lambda d: d["date"])
    hist = {"engine": ENGINE, "generated": today, "since": days[0]["date"], "days": days[-KEEP:]}
    put_json(client, HIST, hist, max_age=3600)
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": today, "as_of": as_of, "seconds": round(time.time() - t0, 1),
                             "dow_members": dow, "dow_source": dow_src, "errors": errors})
    return {"ok": not errors, "as_of": as_of, "errors": errors,
            "explained": {ix["id"]: (ix.get("periods") or {}).get("1d", {}).get("explained") for ix in out}}
