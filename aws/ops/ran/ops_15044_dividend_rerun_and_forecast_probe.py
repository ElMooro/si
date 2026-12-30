"""Dividend book 1.0.1 rerun with the past-year fix, read back the yields that were too high (PFE, VZ, FIS, KHC, VICI), and a
read-only look at NOAA CPC's 7-day degree-day forecast files for the weather desk. Writes only the dividend book's own documents."""
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FC = "https://ftp.cpc.ncep.noaa.gov/htdocs/degree_days/weighted/daily_forecasts_7day/"

with report("ops_15044_dividend_rerun_and_forecast_probe") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=700, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    out = lam.invoke(FunctionName="justhodl-dividend-book", InvocationType="RequestResponse", Payload=b"{}")
    body = json.loads(out["Payload"].read() or b"{}")
    r.log("run: %s" % json.dumps(body)[:300])
    if out.get("FunctionError"):
        r.fail(str(body)[:300])
        sys.exit(1)
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/dividend-book.json")["Body"].read()
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    by = {x["t"]: x for x in doc.get("rows") or []}
    for t in ("SPY", "PFE", "VZ", "FIS", "KHC", "VICI", "KO", "JNJ"):
        x = by.get(t) or {}
        r.log("%s ttm %s fwd %s yield %s fwd_yield %s last %s" % (t, x.get("ttm"), x.get("fwd"), x.get("yield"), x.get("fwd_yield"), (x.get("next") or {}).get("ex")))
    r.log("top 8 by forward yield: %s" % [(x["t"], x.get("fwd_yield")) for x in doc["rows"][1:9]])
    ok = doc.get("version") == "1.0.1" and (by.get("PFE") or {}).get("yield", 99) < 7.5
    (r.ok if ok else r.fail)("dividend book 1.0.1 read back")
    try:
        with urllib.request.urlopen(urllib.request.Request(FC, headers={"User-Agent": "JustHodl-WeatherBook/1.0"}), timeout=60) as h:
            t = h.read().decode("utf-8", "replace")
        links = re.findall(r'href="([^"?]+)"', t)
        r.log("forecast dir: %s" % links[:40])
        for f in [l for l in links if l.endswith(".txt")][:3] + [l for l in links if "UtilityGas" in l][:1]:
            with urllib.request.urlopen(urllib.request.Request(FC + f, headers={"User-Agent": "JustHodl-WeatherBook/1.0"}), timeout=60) as h:
                lines = h.read().decode("utf-8", "replace").splitlines()
            r.log("%s lines %d" % (f, len(lines)))
            for l in lines[:6] + lines[-2:]:
                r.log("   | " + l[:240])
    except Exception as e:  # noqa: BLE001
        r.log("forecast dir not read: %s" % repr(e)[:200])
    if not ok:
        sys.exit(1)
