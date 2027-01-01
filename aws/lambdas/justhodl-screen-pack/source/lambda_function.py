"""justhodl-screen-pack 1.0.0: the tables behind the fund screener and the indicator screener, once after every session.

Khalid, 2027-01-01, photos of TradingView's ETF screener and Pine screener.

Reads   data/warm/polygon-full/eod/<T>.json.gz  daily bars of every US listing since August 2021 (the closes bank)
        data/etf-universe/funds.json            every US fund: kind, size, fee, flows, net asset value
        data/strength-wide.json                 names, sectors, sizes and S&P 500 membership of stocks (its returns are not used)
        sharadar-bank/actions.json.gz           payouts (private; only each fund's own yield and returns with dividends come out)
Writes  data/screen/funds.json                  one row per fund
        data/screen/names.json                  company names by ticker, largest first, for News flow (which company a headline is about)
        data/screen/bars/{sp,us,etf}-{d,w}.json packed bars: the S&P 500, the next 1,000 stocks, the 500 largest funds
No provider is called and nothing is started."""
import gzip
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import sk_core as C

VERSION = "1.0.3"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
EOD = "data/warm/polygon-full/eod/"
DAYS, WEEKS = 520, 280
NEXT_STOCKS, TOP_FUNDS, NEWS_NAMES = 1000, 500, 2000
ET = ZoneInfo("America/New_York")


def raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def day_of(ms):
    return datetime.fromtimestamp(ms / 1000, ET).date().isoformat()          # the session's New York date


def eod_key(t):
    return EOD + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in t)[:80] + ".json.gz"


def table(doc):
    cols = doc.get("columns") or doc.get("cols")
    return [dict(zip(cols, r)) if isinstance(r, list) else r for r in doc["rows"]]


def firm(r):
    """one key for all listings of a company: SO, SOMN and SOJE "Southern Company (The) Series 2" are one"""
    n = re.sub(r"\(the\)|\bseries \w+|\bthe\b|[^a-z0-9 ]", " ", (r.get("name") or "").lower())
    return " ".join(n.split()) or re.sub(r"[.\-][A-Z]$", "", r["t"])


def stock_list(wide, n=NEXT_STOCKS):
    """(S&P 500 members, the next largest stocks), largest first; one class of each company"""
    rows, main, out = sorted((r for r in table(wide) if r.get("kind") != "etf" and r.get("mcap")), key=lambda r: -r["mcap"]), {}, []
    for r in rows:                                                                # a member first, else the listing that trades most: notes and preferred shares carry the company's name and size
        k, v = firm(r), (1 if r.get("sp") else 0, r.get("adv") or 0, r["mcap"])
        if k not in main or v > main[k][0]:
            main[k] = (v, r["t"])
    for r in rows:
        if r.get("sp") or main[firm(r)][1] == r["t"]:
            out.append(r)
    return [r for r in out if r.get("sp")], [r for r in out if not r.get("sp")][:n]


def inverse(name):
    return bool(re.search(r"\b(inverse|short|bear|-[123](\.\d+)?x)\b", name or "", re.I)) and not re.search(r"short[- ](term|duration|maturity|treasury|dated)|ultra[- ]?short (bond|income|term|duration|treasury|municipal|muni|corporate)", name or "", re.I)


def run(s3, now=None):
    t0, stamp = time.time(), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now or time.time()))
    with ThreadPoolExecutor(5) as ex:
        funds, wide, acts, marks, spy = (ex.submit(raw, s3, k) for k in ("data/etf-universe/funds.json", "data/strength-wide.json", "sharadar-bank/actions.json.gz", "sharadar-bank/_state.json", eod_key("SPY")))
        funds, wide, acts, marks, spy = (json.loads(x.result()) for x in (funds, wide, acts, marks, spy))
    table_ = [f for f in table(funds) if f.get("t")]
    members, others = stock_list(wide)
    named = [[r["t"], r.get("name") or ""] for r in members + stock_list(wide, NEWS_NAMES)[1] if r.get("name")]
    loaded = str((((marks.get("history") or {}).get("actions")) or {}).get("at") or "")[:10] or stamp[:10]
    want, pay, cut = {f["t"] for f in table_}, {}, {}
    for x in acts["rows"]:
        if x[2] in want and isinstance(x[4], (int, float)) and x[4] > 0:
            if x[1] in ("dividend", "spinoffdividend"):
                pay.setdefault(x[2], []).append((x[0], x[4]))
            elif x[1] == "split":
                cut.setdefault(x[2], []).append((x[0], x[4]))
    del acts
    spy_rows = C.bars(spy, day_of)
    day, market = spy_rows[-1][0], C.weekly([r[0] for r in spy_rows], [r[4] for r in spy_rows])
    days, wks = [r[0] for r in spy_rows[-DAYS:]], [r[0] for r in C.weeks(spy_rows)[-WEEKS:]]
    big = {f["t"] for f in sorted((f for f in table_ if f.get("aum")), key=lambda f: -f["aum"])[:TOP_FUNDS]} | {"SPY"}
    by_fund, sets, lost = {f["t"]: f for f in table_}, {}, []
    for r in members:
        sets[r["t"]] = "sp"
    for r in others:
        sets[r["t"]] = "us"
    for t in big:
        sets[t] = "etf"
    got, packs = {}, {(s, p): {} for s in ("sp", "us", "etf") for p in "dw"}

    def one(t):
        try:
            return t, raw(s3, eod_key(t))
        except Exception:  # noqa: BLE001 a name the bank doesn't hold
            return t, None
    names = sorted(set(by_fund) | set(sets))
    with ThreadPoolExecutor(24) as ex:
        for a in range(0, len(names), 400):                                  # a few hundred at a time, so the bodies never pile up
            for t, body in ex.map(one, names[a:a + 400]):
                if body is None:
                    lost.append(t)
                    continue
                rows = C.bars(json.loads(body), day_of)
                f = by_fund.get(t)
                if f and re.match(r"\d{4}-\d\d-\d\d", str(f.get("inception") or "")):
                    rows = [r for r in rows if r[0] >= f["inception"][:10]]   # a ticker used again: the bars before the fund's first day are another company's
                if f:
                    got[t] = C.measure(rows, day, market, C.payouts(pay.get(t, []), cut.get(t, []), loaded), f.get("nav"), str(f.get("as_of") or "")[:10], bool(f.get("lev")))
                if t in sets and len(rows) >= 60:
                    w = C.weeks(rows)
                    wk = {C.date.fromisoformat(d).toordinal() // 7: d for d in wks}
                    w = [(wk.get(C.date.fromisoformat(r[0]).toordinal() // 7, r[0]),) + r[1:] for r in w]
                    for p, r, d in (("d", rows, days), ("w", w, wks)):
                        x = C.folded([y for y in r if y[0] >= d[0]], d)
                        if x:
                            packs[sets[t], p][t] = x
    live = sum(1 for m in got.values() if m and "d1" in m)
    if live < 4000 or len(packs["sp", "d"]) < 450:
        raise RuntimeError("only %s funds and %s members of the S&P 500 read: the pages keep the last table" % (live, len(packs["sp", "d"])))
    fcols = ["t", "name", "issuer", "cls", "cat", "focus", "region", "lev", "inv", "active", "aum", "fee", "inception", "n_hold", "w1f", "m1f", "m3f", "m6f", "y1f"]
    rows = []
    for f in sorted(table_, key=lambda f: (f["t"] != "SPY", -(f.get("aum") or 0))):
        m = got.get(f["t"])
        if not m:
            continue
        rows.append([f["t"], f.get("name"), f.get("issuer"), f.get("cls"), f.get("cat"), f.get("focus"), f.get("region"), 1 if f.get("lev") else 0, 1 if f.get("lev") and inverse(f.get("name")) else 0,
                     None if f.get("active") is None else int(bool(f["active"])), f.get("aum"), f.get("fee"), f.get("inception"), f.get("n_hold")] + [f.get(k) for k in ("w5", "w20", "w60", "w126", "w252")] + C.line(m))
    label = {r["t"]: [r.get("name"), r.get("sector"), r.get("mcap")] for r in members + others}
    label.update({t: [by_fund[t].get("name"), by_fund[t].get("cls"), by_fund[t].get("aum")] for t in big if t in by_fund})

    def put(key, body):
        b = json.dumps(body, separators=(",", ":"), allow_nan=False).encode()
        s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(b, 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="public, max-age=300")
        return len(b)
    size = {"funds": put("data/screen/funds.json", {"engine": "justhodl-screen-pack", "version": VERSION, "generated_at": stamp, "as_of": day, "columns": fcols + list(C.COLS), "rows": rows, "quiet": len(got) - live,
                                                   "sources": [{"name": "Massive (Polygon)", "note": "daily prices and volume of every US listing since August 2021"}, {"name": "Fund issuers and ETF Global", "note": "kind, size, fee, net asset value, shares created and redeemed"},
                                                               {"name": "Sharadar", "note": "payouts, for the yield and the returns with dividends"}]})}
    size["names"] = put("data/screen/names.json", {"engine": "justhodl-screen-pack", "generated_at": stamp, "names": named})
    for (s, p), x in packs.items():
        order = sorted(x, key=lambda t: (t != "SPY", -((label.get(t) or [0, 0, 0])[2] or 0)))
        size[s + "-" + p] = put("data/screen/bars/%s-%s.json" % (s, p), {"engine": "justhodl-screen-pack", "generated_at": stamp, "as_of": day, "set": s, "bar": p, "days": days if p == "d" else wks,
                                                                        "names": {t: label.get(t) or [t, None, None] for t in order}, "bars": {t: x[t] for t in order}})
    return {"ok": True, "version": VERSION, "as_of": day, "funds": len(rows), "funds_live": live, "packs": {s + "-" + p: len(x) for (s, p), x in packs.items()}, "not_in_bank": len(lost), "bytes": size, "seconds": round(time.time() - t0, 1)}


def lambda_handler(event=None, context=None):
    import boto3
    from botocore.config import Config
    out = run(boto3.client("s3", config=Config(max_pool_connections=32, retries={"max_attempts": 4, "mode": "standard"})))
    print(json.dumps(out))
    return out
