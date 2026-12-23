"""Read-only probe for the futures-curve round (Khalid, 2026-12-23 16:53 UTC: "keep adding features and tools and data from
bloomberg that my system don't have"). Lists what the EIA bank holds for futures contracts 1-4 (crude, gasoline, heating oil,
natural gas), how far back each goes, and which dated contracts Yahoo answers for metals, grains, softs and meats.
Writes nothing."""
from pathlib import Path
import gzip
import json
import sys
import urllib.request
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_15016_futures_curve_probe"
BUCKET = "justhodl-dashboard-live"
MON = "FGHJKMNQUVXZ"

import signal
import socket
socket.setdefaulttimeout(8)


def _stop(*a):
    raise TimeoutError("probe hard stop")


signal.signal(signal.SIGALRM, _stop)
signal.alarm(420)

with report(NAME) as r:
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(connect_timeout=5, read_timeout=20, retries={"max_attempts": 1}))
    keys = []
    for pre in ("data/warm/eia-bank/petroleum/pri/fut/", "data/warm/eia-bank/natural-gas/pri/fut/"):
        tok = None
        while True:
            kw = dict(Bucket=BUCKET, Prefix=pre, MaxKeys=300)
            if tok:
                kw["ContinuationToken"] = tok
            p = s3.list_objects_v2(**kw)
            keys += [(o["Key"], o["Size"], str(o["LastModified"])[:16]) for o in p.get("Contents", [])]
            r.log("listed %s %d" % (pre, len(keys)))
            if not p.get("IsTruncated") or len(keys) > 900:
                break
            tok = p["NextContinuationToken"]
    r.kv(n_keys=len(keys), keys=json.dumps(keys[:60]))
    for k, sz, _ in [x for x in keys if "/latest/" in x[0]][-2:]:
        if sz > 3000000:
            continue
        raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
        d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        rows = d.get("rows") or d.get("data") or (d.get("response") or {}).get("data") or d
        if isinstance(rows, dict):
            r.log("%s dict keys %s" % (k, list(rows)[:20]))
            continue
        series = {}
        for x in rows:
            sid = x.get("series") or x.get("seriesId")
            a = series.setdefault(sid, [x.get("period"), x.get("period"), 0, x.get("series-description") or x.get("seriesDescription")])
            a[0] = min(a[0], x.get("period"))
            a[1] = max(a[1], x.get("period"))
            a[2] += 1
        r.log("%s rows %d sample %s" % (k, len(rows), json.dumps(rows[:1])[:600]))
        r.log("series %s" % json.dumps(series)[:3000])
    roots = {"CL": "NYM", "NG": "NYM", "GC": "CMX", "SI": "CMX", "HG": "CMX", "PL": "NYM", "PA": "NYM",
             "ZC": "CBT", "ZW": "CBT", "ZS": "CBT", "ZM": "CBT", "ZL": "CBT", "KE": "CBT", "KC": "NYB", "SB": "NYB", "CC": "NYB", "CT": "NYB",
             "OJ": "NYB", "LE": "CME", "HE": "CME", "GF": "CME"}
    out = {}
    t0 = time.time()
    for root, ex in roots.items():
        if time.time() - t0 > 200:
            break
        got = []
        fails = 0
        for yy in (27,):
            for m in MON:
                if fails >= 4:
                    break
                t = "%s%s%02d.%s" % (root, m, yy, ex)
                try:
                    req = urllib.request.Request("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=5d&interval=1d" % t, headers={"User-Agent": "Mozilla/5.0"})
                    d = json.loads(urllib.request.urlopen(req, timeout=6).read())
                    res = (d.get("chart") or {}).get("result") or []
                    if res:
                        q = res[0]["indicators"]["quote"][0]
                        c = [v for v in (q.get("close") or []) if v is not None]
                        vol = [v for v in (q.get("volume") or []) if v is not None]
                        if c:
                            got.append([t, round(c[-1], 4), (vol or [0])[-1]])
                except Exception as e:  # noqa: BLE001
                    fails += 1
                    got.append([t, str(e)[:40]])
        out[root] = got
        r.log("%s %d contracts %s" % (root, len(got), json.dumps(got)[:700]))
    r.kv(yahoo=json.dumps({k: len(v) for k, v in out.items()}))
    r.ok("probe done")
