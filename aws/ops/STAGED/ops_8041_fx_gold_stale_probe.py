"""ops 8041 - read-only probe: why EURUSD and gold futures stopped updating on both charts.

ops 8040 found EURUSD=X ends 2026-10-02 and GC=F ends 2026-12-11 through the data proxy /yf-ohlc (the route the main chart's
jhKlines and chart-pro use). The proxy asks the symdir warehouse first (warehouse_routing._banked_ohlc), which returns the FIRST
existing bank key, however old. For each FX pair and futures symbol this lists:
  1. every candidate bank key that exists, with first/last bar day and bar count;
  2. what /yf-ohlc returns now, and with nowarehouse=1 (Yahoo through the Worker);
  3. Yahoo read straight from this runner;
  4. free fallbacks: ECB reference rates (EXR D.USD.EUR.SP00.A) and FRED DEX* through fredgraph.csv.
Then a sweep of tv-bars universe keys for FX and futures prefixes: how many are stale (> 5 days). Read-only.
"""
import csv
import gzip
import hashlib
import io
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8041_fx_gold_stale_probe"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
SYMS = ["EURUSD=X", "GBPUSD=X", "USDJPY=X", "AUDUSD=X", "USDCAD=X", "USDCHF=X", "NZDUSD=X", "USDCNY=X", "EURJPY=X",
        "GC=F", "SI=F", "CL=F", "HG=F", "NG=F", "PL=F", "ZN=F", "ES=F", "DX-Y.NYB", "^VIX"]
UA = {"User-Agent": "Mozilla/5.0 (justhodl ops probe)"}
s3 = boto3.client("s3", region_name="us-east-1")


def day(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).date().isoformat() if ts else None


def get(url, timeout=30):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


def banks_for(symbol):
    aliases = {"^VIX": ["I:VIX", "TVC:VIX"], "^GSPC": ["I:SPX"], "DX-Y.NYB": ["TVC:DXY"], "GC=F": ["TVC:GOLD"], "CL=F": ["TVC:USOIL"]}
    if symbol in aliases:
        return aliases[symbol]
    if symbol.endswith("=X"):
        return [ex + ":" + symbol[:-2] for ex in ("C", "FX", "OANDA")]
    return []


def candidate_keys(symbol):
    import re
    banks = banks_for(symbol)
    keys = []
    if re.fullmatch(r"[A-Z0-9.\-]+", symbol):
        keys += ["data/warm/us-equities-daily/" + symbol + ext for ext in (".json.gz", ".json")]
    keys += ["data/warm/tv-bars/universe/" + re.sub(r"[^A-Za-z0-9_.\-!]", "__", s) + ".json.gz" for s in banks]
    for sid in dict.fromkeys([symbol] + banks + ["tv:" + s for s in banks]):
        h = hashlib.sha1(sid.encode()).hexdigest()
        keys.append("data/series-cache/" + h[:2] + "/" + h + ".json")
    return keys


def read_bank(key):
    try:
        obj = s3.get_object(Bucket=BUCKET, Key=key)
    except Exception as exc:  # noqa: BLE001
        code = getattr(exc, "response", {}).get("Error", {}).get("Code")
        return None if code in ("404", "NoSuchKey") else {"error": str(code or exc)[:80]}
    raw = obj["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    rows = doc.get("bars") or doc.get("ohlc") or doc.get("rows") or [] if isinstance(doc, dict) else []
    ts = []
    for row in rows:
        try:
            a = row if isinstance(row, list) else [row.get("time", row.get("date", row.get("t")))]
            t = a[0]
            if isinstance(t, (int, float)):
                ts.append(t / 1000 if t > 1e12 else t)
            else:
                ts.append(datetime.fromisoformat(str(t).replace("Z", "+00:00")).replace(tzinfo=timezone.utc).timestamp())
        except Exception:  # noqa: BLE001
            continue
    meta = {k: doc.get(k) for k in ("source", "span", "freq", "updated_at", "fetched_at", "symbol", "tv_symbol") if isinstance(doc, dict) and doc.get(k)}
    return {"n": len(ts), "first": day(min(ts)) if ts else None, "last": day(max(ts)) if ts else None,
            "modified": obj["LastModified"].isoformat()[:16], "meta": meta}


def proxy_last(symbol, extra=""):
    try:
        st, body = get(PROXY + "/yf-ohlc?symbol=" + urllib.request.quote(symbol) + "&range=1y&interval=1d" + extra)
        d = json.loads(body)
        bars = d.get("bars") or []
        return {"status": st, "n": len(bars), "last": day(bars[-1].get("time") if isinstance(bars[-1], dict) else bars[-1][0]) if bars else None,
                "source": d.get("source"), "key": d.get("warehouse_key"), "last_close": (bars[-1].get("close") if bars and isinstance(bars[-1], dict) else None)}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)[:100]}


def yahoo_last(symbol):
    try:
        st, body = get("https://query1.finance.yahoo.com/v8/finance/chart/" + urllib.request.quote(symbol) + "?interval=1d&range=1mo")
        r = json.loads(body)["chart"]["result"][0]
        t = r["timestamp"]
        c = r["indicators"]["quote"][0]["close"]
        pairs = [(day(a), b) for a, b in zip(t, c) if b is not None]
        return {"status": st, "last": pairs[-1] if pairs else None, "n": len(pairs)}
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)[:100]}


with report(NAME) as r:
    r.section("1-3. banks, proxy, Yahoo per symbol")
    for sym in SYMS:
        found = []
        for key in candidate_keys(sym):
            info = read_bank(key)
            if info:
                found.append((key.split("/")[-1] if "tv-bars" in key else key, info))
        r.log("%-10s banks %s" % (sym, json.dumps(found)))
        r.log("%-10s proxy      %s" % (sym, json.dumps(proxy_last(sym))))
        r.log("%-10s proxy yahoo %s" % (sym, json.dumps(proxy_last(sym, "&nowarehouse=1"))))
        r.log("%-10s yahoo here %s" % (sym, json.dumps(yahoo_last(sym))))
        time.sleep(0.5)

    r.section("4. free fallbacks")
    try:
        st, body = get("https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A?lastNObservations=5&format=csvdata")
        rows = list(csv.DictReader(io.StringIO(body.decode())))
        r.log("ECB EXR USD per EUR: %s" % json.dumps([(x.get("TIME_PERIOD"), x.get("OBS_VALUE")) for x in rows]))
    except Exception as exc:  # noqa: BLE001
        r.log("ECB error %s" % str(exc)[:120])
    for sid in ("DEXUSEU", "DEXJPUS", "DEXUSUK"):
        try:
            st, body = get("https://fred.stlouisfed.org/graph/fredgraph.csv?id=" + sid)
            lines = body.decode().strip().splitlines()
            r.log("FRED %s last %s" % (sid, lines[-3:]))
        except Exception as exc:  # noqa: BLE001
            r.log("FRED %s error %s" % (sid, str(exc)[:120]))

    r.section("5. tv-bars universe sweep, FX and futures prefixes")
    prefixes = ["C__", "FX__", "OANDA__", "FX_IDC__", "TVC__", "COMEX__", "NYMEX__", "CBOT__", "CME__", "CME_MINI__", "ICEUS__", "ICEEUR__", "I__"]
    for pre in prefixes:
        keys = []
        token = None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "data/warm/tv-bars/universe/" + pre}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            keys += page.get("Contents", [])
            if not page.get("IsTruncated"):
                break
            token = page["NextContinuationToken"]
        if not keys:
            r.log("%-10s none" % pre)
            continue
        mods = sorted(k["LastModified"] for k in keys)
        sample = keys[:: max(1, len(keys) // 12)][:12]
        lasts = []
        for k in sample:
            info = read_bank(k["Key"])
            if info and info.get("last"):
                lasts.append((k["Key"].split("/")[-1].replace(".json.gz", ""), info["last"], info["modified"]))
        r.log("%-10s keys %d, modified %s .. %s; sample last bars %s" % (pre, len(keys), mods[0].isoformat()[:10], mods[-1].isoformat()[:10], json.dumps(lasts)))
    r.kv(done=True)
