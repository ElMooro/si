"""justhodl-liquidity-history: US net liquidity and its drivers, week by week since the Fed's weekly balance sheet
starts (December 2002), the monetary base from 1996, the three big central banks in dollars, the dollar, repo pressure,
dealers' Treasury fails since 1990, and the S&P 500 and Bitcoin beside it, with plain counts of what stocks did after
weeks like this one. Feeds the visuals at the top of liquidity.html.

Reads only what the system already keeps: FRED series through the site's resolver (the warehouse), daily closes of the
S&P 500 and Bitcoin through the resolver's /yf-ohlc, and the fails desk's dealers document from the bucket. Writes
data/liquidity-history.json once a day. The document is not written when a required input (Fed balance sheet, Treasury
account, reverse repo, S&P 500) cannot be read. {"dry_run": true} builds and writes nothing.

The same run then writes data/liquidity-turn.json (liquidity_turn.py): Khalid's own line for turns in US liquidity, the 10-year
top-quality corporate bond yield turned upside down, monthly, in Coppock, with its tested record. If that one can't be made, the
first document still stands and yesterday's liquidity-turn.json stays.
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import liquidity_history as H
import liquidity_turn as T

ENGINE = "justhodl-liquidity-history"
VERSION = H.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/liquidity-history.json"
DEALERS = "data/fails-to-deliver/dealers.json"
RESOLVER = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
CLIENT = "JustHodl-LiquidityHistory/1.0"
# series id -> fewest observations a sound answer has (monthly series have fewer)
FRED = {"WALCL": 1000, "WTREGEN": 1000, "RRPONTSYD": 3000, "WRESBAL": 1000, "WLCFLL": 1000, "WCURCIR": 1000,
        "WSHOSHO": 1000, "ECBASSETSW": 1000, "JPNASSETS": 300, "DEXUSEU": 3000, "DEXJPUS": 3000, "DTWEXBGS": 3000,
        "SOFR": 1000, "IORB": 500, "IOER": 1000, "M2SL": 600, "BOGMBASE": 600, "TOTRESNS": 600}
REQUIRED = ("WALCL", "WTREGEN", "RRPONTSYD", "^GSPC")
MARKETS = ("^GSPC", "BTC-USD")
TURN_OUT = "data/liquidity-turn.json"
TURN_FRED = {T.SID: 500, "NFCI": 2000, "GS10": 600, T.HELP[0]: 3000, T.HELP[1]: 3000}
TURN_NEEDS = (T.SID, "NFCI", "BOGMBASE", "M2SL", "WALCL", "WTREGEN", "RRPONTSYD")


def _get(url, timeout):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": CLIENT}), timeout=timeout) as resp:
        return json.loads(resp.read())


def series(sid, timeout=60):
    """[[date, value], ...] of a FRED series as the site's resolver serves it from the warehouse."""
    url = RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid)
    last = None
    for attempt in range(3):
        try:
            doc = _get(url, timeout)
            rows = H.clean(doc.get("obs") or [])
            if len(rows) < FRED.get(sid, TURN_FRED.get(sid, 100)):
                raise ValueError("%s: only %d observations served" % (sid, len(rows)))
            return [list(r) for r in rows]
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise last


def closes(symbol, timeout=90):
    """[[unix, close], ...] daily closes from the resolver's /yf-ohlc (whole record)."""
    q = "&nowarehouse=1" if symbol.startswith("^") else ""
    url = RESOLVER + "/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (urllib.parse.quote(symbol), q)
    last = None
    for attempt in range(3):
        try:
            doc = _get(url, timeout)
            bars = [[b["time"], b["close"]] for b in doc.get("bars") or [] if isinstance(b, dict) and b.get("close") is not None]
            if len(bars) < 1000:
                raise ValueError("%s: only %d bars served" % (symbol, len(bars)))
            gaps = sorted(b2[0] - b1[0] for b1, b2 in zip(bars[-300:], bars[-299:]))
            if gaps and gaps[len(gaps) // 2] > 5 * 86400:
                raise ValueError("%s: served bars are not daily" % symbol)
            return bars
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2.0 * (attempt + 1))
    raise last


def read_bucket(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def gather(s3, serve=series, market=closes, pause=0.25):
    inputs, missing = {"fred": {}, "yf": {}, "dealers": None}, []
    for sid in FRED:
        try:
            inputs["fred"][sid] = serve(sid)
        except Exception as e:  # noqa: BLE001
            missing.append("%s (%s)" % (sid, type(e).__name__))
        time.sleep(pause)
    for sym in MARKETS:
        try:
            inputs["yf"][sym] = market(sym)
        except Exception as e:  # noqa: BLE001
            missing.append("%s (%s)" % (sym, type(e).__name__))
        time.sleep(pause)
    try:
        inputs["dealers"] = read_bucket(s3, DEALERS)
    except Exception as e:  # noqa: BLE001
        missing.append("%s (%s)" % (DEALERS, type(e).__name__))
    return inputs, missing


def turn(s3, inputs, serve, dry, pause, now):
    """Khalid's liquidity turn line -> data/liquidity-turn.json; {ok: False, reason} and nothing written when it can't be made"""
    try:
        fred = {k: inputs["fred"].get(k) for k in TURN_NEEDS if inputs["fred"].get(k)}
        gone = []
        for sid in TURN_FRED:
            try:
                fred[sid] = serve(sid)
            except Exception as e:  # noqa: BLE001
                gone.append("%s (%s)" % (sid, type(e).__name__))
            time.sleep(pause)
        lacking = [k for k in TURN_NEEDS if not fred.get(k)]
        if lacking:
            return {"ok": False, "reason": "not read: " + ", ".join(lacking)}
        try:
            old = read_bucket(s3, TURN_OUT)
        except Exception:  # noqa: BLE001 - the first run, or a file that can't be read: the test is simply made again
            old = None
        doc = T.build(fred, H.from_unix(inputs["yf"]["^GSPC"]), now.date().isoformat(), now.strftime("%Y-%m-%dT%H:%M:%SZ"), old)
        doc["inputs_missing"] = gone
        body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
        if not dry:
            s3.put_object(Bucket=BUCKET, Key=TURN_OUT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
        return {"ok": True, "as_of": doc["as_of"], "state": doc["state"], "since": doc["since"], "copp": doc["copp"], "bytes": len(body), "inputs_missing": gone}
    except Exception as e:  # noqa: BLE001 - it never takes the first document down with it
        return {"ok": False, "reason": "%s: %s" % (type(e).__name__, str(e)[:160])}


def summary(doc):
    n = doc.get("now") or {}
    return {"as_of": doc.get("as_of"), "net_bn": n.get("net_bn"), "word": n.get("word"), "weeks": len((doc.get("weekly") or {}).get("weeks") or []),
            "heat_rows": len(doc.get("heat") or [])}


def run(s3, serve=series, market=closes, dry=False, log=print, pause=0.25, now=None):
    inputs, missing = gather(s3, serve=serve, market=market, pause=pause)
    lacking = [k for k in REQUIRED if not (inputs["fred"].get(k) or inputs["yf"].get(k))]
    if lacking:
        out = {"ok": False, "engine": ENGINE, "version": VERSION, "dry_run": bool(dry), "written": False,
               "reason": "required inputs missing: " + ", ".join(lacking), "inputs_missing": missing}
        log("[liquidity-history] " + json.dumps(out, separators=(",", ":")))
        return out, None
    doc = H.build(inputs, now or datetime.now(timezone.utc))
    doc["inputs_missing"] = missing
    doc["kept_by"] = {"FRED series (H.4.1, H.10, H.6, ECB, BoJ, SOFR, IORB)": "the warehouse, through the site's resolver",
                      "S&P 500 and Bitcoin daily closes": "the resolver's /yf-ohlc", "dealers' Treasury fails": "justhodl-fails-to-deliver"}
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    if not dry:
        s3.put_object(Bucket=BUCKET, Key=OUT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    out = dict(summary(doc), ok=True, engine=ENGINE, version=VERSION, dry_run=bool(dry), written=not dry, bytes=len(body), inputs_missing=missing)
    out["turn"] = turn(s3, inputs, serve, dry, pause, now or datetime.now(timezone.utc))
    log("[liquidity-history] " + json.dumps(out, separators=(",", ":")))
    return out, doc


def lambda_handler(event, context):
    import boto3
    event = event if isinstance(event, dict) else {}
    out, _ = run(boto3.client("s3"), dry=bool(event.get("dry_run")))
    return out
