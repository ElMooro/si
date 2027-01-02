"""justhodl-copp-gate: the one switch every engine asks before it suggests buying a stock or a fund (aws/shared/copp_gate.py has the rule).

Khalid, 2027-01-02: no stock buys while the S&P 500, the stock's sector fund or the stock itself is falling in Copp, and no stock or fund buys
while the dollar index is rising in Copp.

Reads   the S&P 500, the dollar index and the eleven sector funds as his chart reads them (data proxy /yf-ohlc, Yahoo), held against our own bank
        (asset-returns-bank/); sharadar-bank/{sep,sfp}/d/ the day files since the last run, sharadar-bank/actions.json.gz, tickers.json.gz (private)
        data/screen/funds.json what each fund holds; copp-gate-bank/v1/weekly.json.gz five years of weekly closes (private)
Writes  data/copp-gate.json, data/copp-gate/names.json, data/copp-gate/n/<letter>.json, the private bank; then holds every live list that suggests buying (copp_gate_docs.DOCS)
        against the new reading, so a list written before the switch turned is put right the same morning: data/copp-gate/audit.json
Once a day, 12:05 UTC, after the closes bank; a reading only changes once a week is over, so on Saturdays. Starts nothing."""
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import cg_build as B
import copp_gate as G
import copp_gate_docs as D
import jh_pass  # noqa: F401  (the site's sign-in door)

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK = "copp-gate-bank/v1/weekly.json.gz"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?range=max&interval=1d&nowarehouse=1&symbol="
MARKET = [("^GSPC", "S&P 500"), ("DX-Y.NYB", "Dollar index (DXY)")]
SOURCES = [{"name": "Yahoo Finance", "url": "https://finance.yahoo.com/", "note": "The S&P 500, the dollar index and the sector funds, the same bars as on the chart"},
           {"name": "Sharadar", "url": "https://sharadar.com/", "note": "Weekly closes of every US stock and fund"}]


def raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def yahoo(sym):
    q = urllib.request.Request(PROXY + urllib.parse.quote(sym, safe=""), headers={"User-Agent": "justhodl-copp-gate", "Accept-Encoding": "gzip"})
    b = urllib.request.urlopen(q, timeout=45).read()
    bars = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b).get("bars") or []
    return [(int(x["time"] // 86400), x["close"]) for x in bars if x.get("close")]


def own(s3, sym):
    d = json.loads(raw(s3, "asset-returns-bank/%s.json.gz" % urllib.parse.quote(sym, safe="")))
    return d.get("px") or d["rows"]


def market_line(s3, sym, name, today):
    """the chart's own bars; our bank when Yahoo doesn't answer or is behind it. Says so when the two disagree on the direction."""
    got = {}
    for who, f in (("yahoo", lambda: yahoo(sym)), ("bank", lambda: own(s3, sym))):
        try:
            got[who] = f()
        except Exception as exc:  # noqa: BLE001 - the other source answers
            print("[copp-gate] %s from %s: %s" % (sym, who, type(exc).__name__))
    read = {w: G.reading(r, today) for w, r in got.items() if r}
    best = max(read, key=lambda w: (read[w].get("w") or "", w == "yahoo"), default=None)
    if best is None:
        return {"t": sym, "name": name, "s": None, "n": 0, "turns": []}
    out = B.line(sym, name, got[best], today, full=True)
    out["src"] = best
    other = next((read[w] for w in read if w != best), None)
    if other and other.get("w") == out.get("w") and other.get("s") != out.get("s"):
        out["second_source"] = other["s"]
    return out


def newer(s3, kind, day):
    out = []
    for y in range(int(day[:4]), int(day[:4]) + 2):
        pre = "sharadar-bank/%s/d/%d/" % (kind, y)
        r = s3.list_objects_v2(Bucket=BUCKET, Prefix=pre, StartAfter=pre + day + ".json.gz")
        out += [o["Key"][-18:-8] for o in r.get("Contents") or []]
    return sorted(d for d in out if d > day)


def since(rows, day, last):
    splits, new = {}, {}
    for d, a, t, _, v, contra, *_ in rows:
        if day < d <= last:
            if a in ("split", "adrratiosplit") and v:
                splits.setdefault(t, []).append((d, float(v)))
            elif a == "tickerchangefrom" and contra and contra != t:
                new[t] = contra
    return splits, new


def run(s3, now=None, write=True):
    t0 = time.time()
    now = now or t0
    today, made = time.strftime("%Y-%m-%d", time.gmtime(now)), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
    with ThreadPoolExecutor(8) as ex:
        want = MARKET + [(t, G.SECTOR_NAME[t]) for t in G.SECTOR_FUND.values()]
        lines = [ex.submit(market_line, s3, s, n, today) for s, n in want]
        bank = json.loads(raw(s3, BANK))
        tickers, funds, actions = (ex.submit(lambda k=k: json.loads(raw(s3, k))) for k in ("sharadar-bank/tickers.json.gz", "data/screen/funds.json", "sharadar-bank/actions.json.gz"))
        days = sorted(set(newer(s3, "sep", bank["day"])) & set(newer(s3, "sfp", bank["day"])))
        files = {(k, d): ex.submit(raw, s3, "sharadar-bank/%s/d/%s/%s.json.gz" % (k, d[:4], d)) for k in ("sep", "sfp") for d in days}
        tail = {d: {**json.loads(files["sep", d].result()), **json.loads(files["sfp", d].result())} for d in days}
        before = bank["day"]
        if days:
            B.extend(bank, days, tail, *since(actions.result()["rows"], before, days[-1]))
        kind = B.kinds(tickers.result(), funds.result())
        lines = [x.result() for x in lines]
    names = B.names_doc(bank, kind, today, made)
    for x in lines[2:]:
        x.pop("hist", None)
    doc = B.document({"spx": lines[0], "dxy": lines[1], "sectors": lines[2:]}, names, today, made, SOURCES)
    doc["closes_to"] = bank["day"]
    if doc["counts"]["stocks"]["names"] < 4000 or not doc["week"]:
        raise RuntimeError("too little to go by (%s stocks, week %s): the last reading stays until it is stale" % (doc["counts"]["stocks"]["names"], doc["week"]))
    doc["seconds"] = round(time.time() - t0, 1)
    if write:
        def put(key, body, public=True):
            b = gzip.compress(json.dumps(body, separators=(",", ":"), allow_nan=False).encode(), 6)
            s3.put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/json", ContentEncoding="gzip", CacheControl="public, max-age=300" if public else "no-store")
        if days:
            put(BANK, {**bank, "names": {t: [i, [B.sig(v) for v in c]] for t, (i, c) in bank["names"].items()}}, public=False)
        put(G.NAMES, names)
        for a in "ABCDEFGHIJKLMNOPQRSTUVWXYZ_":                      # the same by first letter, for the phone: one name's rows in 20 KB
            put("data/copp-gate/n/%s.json" % a, {"week": names["week"], "rows": {t: r for t, r in names["rows"].items() if (t[0] if "A" <= t[0] <= "Z" else "_") == a}})
        put(G.KEY, doc)
    return doc, names


def audit(s3, doc, names, write=True):
    t0 = time.time()
    did = D.refresh(s3, G.Gate(doc, names), BUCKET, write)
    left = {k: [list(x) for x in v[:20]] for k, _, v in did if v}
    out = {"engine": "justhodl-copp-gate", "made": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "documents": len(did), "put_right": [k for k, w, _ in did if w == "put right"],
           "not_read": {k: w for k, w, _ in did if w not in ("put right", "as it was")}, "still_say_buy": left, "ok": not left, "seconds": round(time.time() - t0, 1)}
    if write:
        s3.put_object(Bucket=BUCKET, Key="data/copp-gate/audit.json", Body=json.dumps(out).encode(), ContentType="application/json", CacheControl="public, max-age=300")
    return out


def lambda_handler(event=None, context=None):
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, names = run(s3)
    held = audit(s3, doc, names)
    print("[copp-gate] lists: " + json.dumps(held))
    out = {"week": doc["week"], "spx": doc["market"]["spx"]["s"], "dxy": doc["market"]["dxy"]["s"], "sectors_rising": [x["t"] for x in doc["sectors"] if x["s"] == "r"],
           "open": doc["counts"]["stocks"]["open"], "counts": doc["counts"], "seconds": doc["seconds"], "lists": {"held": held["documents"], "put_right": len(held["put_right"]), "ok": held["ok"]}}
    print(json.dumps(out))
    return out
