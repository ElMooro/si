"""ops 19700 - read-only: what the Where to hide engine can stand on (Khalid, 2026-12-30 17:17 UTC: "another engine and page called where to hide for
stocks and etfs and asset classes that are the least volatile and they dump the least during any crisis"). First days, counts and sizes only."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import os
import sys
import time
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402,F401
from managed_secret import managed_secret  # noqa: E402

B = "justhodl-dashboard-live"
s3 = boto3.client("s3", config=Config(max_pool_connections=40))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def get(key):
    try:
        raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def http(url, t=60):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl/1.0"}), timeout=t) as x:
        return json.loads(x.read())


def fred(sid):
    try:
        o = [x for x in http(PROXY + "/series?id=" + urllib.parse.quote("FRED:" + sid), 90).get("obs") or [] if x[1] is not None]
        return sid, len(o), o[0][0], o[-1][0]
    except Exception as e:  # noqa: BLE001
        return sid, 0, type(e).__name__, getattr(e, "code", None)


def fmp(sym):
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    out = []
    for path in ("dividend-adjusted", "light"):
        try:
            d = http("https://financialmodelingprep.com/stable/historical-price-eod/%s?symbol=%s&from=1980-01-01&to=1999-12-31&apikey=%s" % (path, urllib.parse.quote(sym), key))
            out.append((path[:3], len(d), min(x["date"] for x in d) if d else None))
        except Exception as e:  # noqa: BLE001
            out.append((path[:3], type(e).__name__))
    return sym, out


with report("ops_19700_hide_sources_probe") as r:
    ti = get("sharadar-bank/tickers.json.gz")
    c = {n: i for i, n in enumerate(ti["columns"])}
    R = ti["rows"]
    r.log("tables %s" % dict(Counter(x[c["table"]] for x in R)))
    r.log("fund categories %s" % Counter((x[c["category"]], x[c["isdelisted"]]) for x in R if x[c["table"]] == "SFP").most_common(20))
    r.log("stock categories %s" % Counter(x[c["category"]] for x in R if x[c["table"]] == "SEP").most_common(30))
    f = [x for x in R if x[c["table"]] == "SFP"]
    r.log("funds by first year %s" % sorted(Counter((x[c["firstpricedate"]] or "")[:4] for x in f).items()))
    for k in ("SPY", "TLT", "XLP", "GLD", "VUSTX", "VFITX", "PRPFX"):
        r.log("fund row %s %s" % (k, [dict(zip(ti["columns"], x)) for x in f if x[c["ticker"]] == k][:1]))
    for kind in ("sep", "sfp", "daily"):
        n, by, first, last = 0, 0, None, None
        for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="sharadar-bank/%s/d/" % kind):
            for o in pg.get("Contents") or []:
                n += 1
                by += o["Size"]
                first, last = first or o["Key"][-18:-8], o["Key"][-18:-8]
        r.log("%s: %d day files, %.0f MB packed, %s to %s" % (kind, n, by / 1e6, first, last))
        d = get("sharadar-bank/%s/d/%s/%s.json.gz" % (kind, last[:4], last))
        r.log("  names on the last day %d; row width %s" % (len(d), Counter(len(v) for v in d.values()).most_common(3)))
    st = get("sharadar-bank/_state.json") or {}
    r.log("state keys %s" % list(st)[:40])
    ac = get("sharadar-bank/actions.json.gz") or {}
    r.log("actions keys %s, sample kinds %s" % (list(ac), Counter(x[1] for x in (ac.get("rows") or [])).most_common(30)))
    ar = []
    for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="asset-returns-bank/"):
        ar += [o["Key"] for o in pg.get("Contents") or []]
    with ThreadPoolExecutor(16) as ex:
        for k, d in zip(ar, ex.map(get, ar)):
            r.log("asset bank %s %s %s %s" % (k[19:-8], d.get("basis"), d["rows"][0][0], d["rows"][-1][0]))
    ids = "DTB3 DGS1 DGS2 DGS3 DGS5 DGS7 DGS10 DGS20 DGS30 BAMLCC0A0CMTRIV BAMLHYH0A0HYM2TRIV BAMLCC0A1AAATRIV BAMLCC0A4BBBTRIV BAMLCC1A013YTRIV BAMLHYH0A3CMTRIV BAMLEMCBPITRIV DEXJPUS DEXSZUS GOLDAMGBD228NLBM GOLDPMGBD228NLBM WILL5000IND NFCI".split()
    with ThreadPoolExecutor(4) as ex:
        for x in ex.map(fred, ids):
            r.log("fred %s" % (x,))
    with ThreadPoolExecutor(6) as ex:
        for x in ex.map(fmp, "^GSPC ^NDX ^RUT GCUSD SIUSD CLUSD DX-Y.NYB VUSTX VFITX VFISX VWESX VWEHX VWITX VBMFX FNMIX VGSIX VEIEX VGTSX PRPFX VIPSX VFSTX VMFXX VFIIX FXY FXF ^BCOM ^SP500TR SPLV USMV TAIL DBMF".split()):
            r.log("fmp %s" % (x,))
    ev = get("data/market-events.json")
    r.log("events as_of %s: %s" % (ev["as_of"], [(e["d"], e["kind"], e.get("low"), e.get("fall"), e.get("back"), e["name"]) for e in ev["events"]]))
    fu = get("data/etf-universe/funds.json")
    F = [dict(zip(fu["columns"], x)) for x in fu["rows"]]
    r.log("etf universe %d cols %s; cls %s" % (len(F), fu["columns"], Counter(x.get("cls") for x in F).most_common(20)))
    r.log("cats %s" % Counter((x.get("cls"), x.get("cat")) for x in F).most_common(80))
    r.log("lev %s" % Counter(str(x.get("lev"))[:12] for x in F).most_common(12))
    sv = get("data/stock-volatility.json")
    r.log("stock vol keys %s; windows %s" % (list(sv), json.dumps(sv.get("windows"))[:400]))
    sw = get("data/strength-wide.json")
    r.log("strength wide keys %s cols %s" % (list(sw), sw.get("columns") or sw.get("cols")))
    r.log("market map: %s" % str(get("data/market-map.json"))[:700])
    r.ok("read")
