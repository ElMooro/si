"""ops 19700 - read-only look before the Market cycle engine is built (Khalid, 2026-12-30 17:17 UTC: "Another one called market cycle that
tracks the length of asset classes bull and bear markets and how many days or month they still have in that cycle also it tracks their
turning points").

Which daily closes the system already holds for each asset class, how far back they go, and whether two sources agree. The public report
holds first day, last day and counts; the closes themselves (licensed in part) leave sealed on the short-lived branch market-cycle-lab,
which is taken down after the tests. Writes nothing to the bucket and starts nothing."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import os
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEJTCCAo2gAwIBAgIUOkAu59K/wRKNXgSKN6T2NLyjKjMwDQYJKoZIhvcNAQEL
BQAwIjEgMB4GA1UEAwwXb3BzLXNlYWxlZC1tYXJrZXQtY3ljbGUwHhcNMjYxMjMw
MTcyMjU0WhcNMjcwMTI5MTcyMjU0WjAiMSAwHgYDVQQDDBdvcHMtc2VhbGVkLW1h
cmtldC1jeWNsZTCCAaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBAKbv1hk8
tQ98zTx9qPeaCN+JWv9g3QA69s0xPvoc6qsIeQNxV1FgyMqJo123DoIpKDL0pbT3
lLS39YnM220/fZ8f0ZfLMDWLtgtPPIapN+vth4hWTqIH+1VwssgqRlbuUT5EMMG6
ipZwhSE2wvq8ZgJ8g5ON66DXZBZieALhtnZiyXBdaa4woJR5ds2bYJsUHeJ17IHc
pOdlY3NuLNsuSHNDdleMaDwIcLQ2jTM+82deLIU4LYmYTVzcGfMWU6P4P6oC2Ci7
nBvZVt5iKEAdwVGkVYH4mIldQDvWDNo6KhXGTIoBwln/FKzudwRkTmEGSlsQsWLB
Xq1c8m9MxtOZMCUnQwfWwk39S4Np2btEFkeebGBgA0Mf+PUvau5omLFZTLIPqX6b
0eNstVF/mkDNvNINp/us1hmj3F7520rS1Ek4FJceAaBX9qUQd0km7REUn3rFgUfG
w1X5X9zNEnWC/rckO6oXxDpp2FYMrQ+6BLWBRBiszxTlYAN9Vygm7I1/+wIDAQAB
o1MwUTAdBgNVHQ4EFgQUlbHxSJ61L0UDm1sdtQQpEbDfprowHwYDVR0jBBgwFoAU
lbHxSJ61L0UDm1sdtQQpEbDfprowDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0B
AQsFAAOCAYEAbgfoNYMT9RYDc/Vu/Gfxy/Fobk/Js4DHJ3qtnIlHDUUGUJSy1is8
0SX+QAAnExqUjt4TCRjOwfqv9Af2LbgryBibSoxbUUzbCABLdORmh94XSZYjAX69
j7LoVsOAutYWO32+ytKjpJeaKQuVSNHKjse3PQ4DlY3wt4Kp/Upinbp2QNW4F+uW
MAOoXMZrL/Esp/6aDMXe2jOu+WYtcu9ukFrUrhuhFCn2UD6WQKikk+ECbEJwsovy
EBMUoB+oj397ejrRH7JMeGVaa8+zQjqEuYYNrChZjyLmVlNhF6h4LnmdMumtgOdq
vW32uoihMnsPAzNDhz4+lZMT8BTl5ItNfvc8JF0jC/c6WwAOxZiLd9eGHlpsfIG7
k5gNvJ7CP4VM4UmUcPhejA87mJHy0Bch2cdHZBuLMhVeb29RtUoJdPZA0raUldZ+
hLwLefQiSQllIB37XIUM9IaxwbfPtlhSAVMBVTys35KvJ6HMjCzS/uYyyK+4M/Zu
WjxXvpdWkHll
-----END CERTIFICATE-----
"""
B, PROXY = "justhodl-dashboard-live", "https://justhodl-data-proxy.raafouis.workers.dev"
s3 = boto3.client("s3", region_name="us-east-1")
YAHOO = """^GSPC ^DJI ^IXIC ^NDX ^RUT ^NYA ^N225 ^GDAXI ^FTSE ^FCHI ^HSI 000001.SS ^KS11 ^BSESN ^GSPTSE ^AXJO ^STOXX50E ^BVSP ^TWII ^SSMI ^990100-USD-STRD
VEIEX VTMGX VUSTX VFITX VFISX VBMFX VWESX VWEHX PREMX FNMIX VIPSX VWLTX GC=F SI=F HG=F CL=F NG=F PL=F ZC=F ZW=F ZS=F ^SPGSCI ^BCOM FRESX VGSIX DX-Y.NYB BTC-USD ETH-USD""".split()
WARE = ["^GSPC", "^DJI", "^N225", "GC=F", "SI=F", "DX-Y.NYB", "BTC-USD", "^SPGSCI", "^IXIC", "HG=F", "CL=F"]
SERIES = ["TVC:GOLD", "TVC:SILVER", "TVC:USOIL", "TVC:DXY", "OANDA:XAUUSD", "BITSTAMP:BTCUSD", "INDEX:BTCUSD", "COMEX:HG1!", "NYMEX:CL1!", "TVC:US10Y"]
FRED = ["DGS10", "DGS20", "DGS30", "DCOILWTICO", "DHHNGSP", "DEXJPUS", "DEXUSUK", "DEXUSEU", "DTWEXBGS", "DTWEXM", "DTWEXAFEGS", "WTISPLC", "GS10", "BAMLHYH0A0HYM2TRIV", "BAMLCC0A0CMTRIV"]


def get(path):
    u = PROXY + path
    q = urllib.request.Request(u, headers=dict({"User-Agent": "justhodl-ops"}, **jh_pass.headers(u)))
    with urllib.request.urlopen(q, timeout=90) as x:
        return json.loads(x.read())


def rows_of(o):
    out = {}
    for b in o.get("bars") or o.get("obs") or []:
        if isinstance(b, (list, tuple)):
            t, v = b[0], b[-1]
        else:
            t, v = b.get("time", b.get("t", b.get("date"))), b.get("close", b.get("c", b.get("value", b.get("v"))))
        if v is None:
            continue
        d = t[:10] if isinstance(t, str) else datetime.fromtimestamp(t / 1000 if t > 4e10 else t, timezone.utc).date().isoformat()
        out[d] = float("%.6g" % float(v))
    return sorted(out.items())


def s3json(key):
    b = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def keys(prefix):
    return [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=prefix) for o in p.get("Contents") or []]


def main():
    with report("ops_19700_market_cycle_sources") as r:
        data = {}

        def one(job):
            name, fn = job
            try:
                return name, fn(), None
            except Exception as ex:  # noqa: BLE001
                return name, [], "%s %s" % (type(ex).__name__, getattr(ex, "code", ""))
        jobs = [("yahoo:" + s, lambda s=s: rows_of(get("/yf-ohlc?symbol=%s&range=max&interval=1d&nowarehouse=1" % urllib.parse.quote(s)))) for s in YAHOO]
        jobs += [("ware:" + s, lambda s=s: rows_of(get("/yf-ohlc?symbol=%s&range=max&interval=1d" % urllib.parse.quote(s)))) for s in WARE]
        jobs += [("series:" + s, lambda s=s: rows_of(get("/series?id=%s" % urllib.parse.quote(s)))) for s in SERIES + ["FRED:" + x for x in FRED]]
        for pre in ("asset-returns-bank/", "world-indices-bank/", "regime-board-bank/v1/", "flow-dates-bank/v1/"):
            ks = keys(pre)
            r.log("%s: %d files: %s" % (pre, len(ks), " ".join(k[len(pre):].replace(".json.gz", "") for k in ks)[:3000]))
            if pre in ("asset-returns-bank/", "world-indices-bank/"):
                jobs += [("%s:%s" % (pre[:5], urllib.parse.unquote(k[len(pre):].replace(".json.gz", ""))), lambda k=k: [(a, float("%.6g" % b)) for a, b in s3json(k).get("rows") or []]) for k in ks]
        with ThreadPoolExecutor(4) as ex:
            for name, rows, err in ex.map(one, jobs):
                data[name] = rows
                r.log("%-34s %s" % (name, "%s .. %s  %d" % (rows[0][0], rows[-1][0], len(rows)) if rows else "nothing (%s)" % err))
        for k in ("data/coinmetrics/index.json", "data/warm/coinmetrics/index.json"):
            try:
                r.log("%s %s" % (k, str(s3json(k))[:300]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s %s" % (k, type(ex).__name__))
        r.log("coin metrics bank: %s" % " ".join(keys("data/warm/coinmetrics/")[:12]))
        with tempfile.TemporaryDirectory() as t:
            t = Path(t)
            (t / "c.pem").write_text(CERT)
            (t / "d.gz").write_bytes(gzip.compress(json.dumps(data, separators=(",", ":")).encode(), 9))
            (t / "r").mkdir()
            subprocess.run(["openssl", "cms", "-encrypt", "-aes256", "-binary", "-outform", "DER", "-in", str(t / "d.gz"), "-out", str(t / "r" / "closes.cms"), str(t / "c.pem")], check=True)
            r.log("sealed file %d KB" % ((t / "r" / "closes.cms").stat().st_size // 1024))
            g = ["git", "-C", str(ROOT)]
            env = dict(os.environ, GIT_INDEX_FILE=str(t / "idx"), GIT_AUTHOR_NAME="github-actions[bot]", GIT_AUTHOR_EMAIL="github-actions[bot]@users.noreply.github.com",
                       GIT_COMMITTER_NAME="github-actions[bot]", GIT_COMMITTER_EMAIL="github-actions[bot]@users.noreply.github.com")
            blob = subprocess.run(g + ["hash-object", "-w", str(t / "r" / "closes.cms")], check=True, capture_output=True, text=True).stdout.strip()
            subprocess.run(g + ["update-index", "--add", "--cacheinfo", "100644,%s,closes.cms" % blob], check=True, env=env)
            tree = subprocess.run(g + ["write-tree"], check=True, capture_output=True, text=True, env=env).stdout.strip()
            c = subprocess.run(g + ["commit-tree", tree, "-m", "sealed closes for the market cycle tests [skip-deploy] [skip-ops]"], check=True, capture_output=True, text=True, env=env).stdout.strip()
            p = subprocess.run(g + ["push", "-f", "origin", "%s:refs/heads/market-cycle-lab" % c], capture_output=True, text=True)
            r.log("branch market-cycle-lab: %s" % ("pushed" if p.returncode == 0 else p.stderr[-300:]))
            if p.returncode:
                sys.exit(1)


main()
