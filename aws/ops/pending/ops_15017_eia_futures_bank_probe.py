"""Read-only: what the EIA bank holds for futures contracts 1-4 (route petroleum/pri/fut and natural-gas/pri/fut), so the futures
curve round can test backwardation on energy since the 1980s (Khalid, 2026-12-23 16:53 UTC Bloomberg ask). Writes nothing."""
from pathlib import Path
import gzip
import json
import signal
import sys

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_15017_eia_futures_bank_probe"
BUCKET = "justhodl-dashboard-live"


def _stop(*a):
    raise TimeoutError("hard stop")


signal.signal(signal.SIGALRM, _stop)
signal.alarm(400)


def jl(s3, k):
    raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
    try:
        raw = gzip.decompress(raw)
    except OSError:
        pass
    return json.loads(raw)


with report(NAME) as r:
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(connect_timeout=5, read_timeout=30, retries={"max_attempts": 2}))
    for route in ("petroleum_pri_fut", "natural-gas_pri_fut", "petroleum_pri_spt", "natural-gas_pri_sum"):
        p = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/eia-bank/" + route + "/", MaxKeys=200)
        keys = [(o["Key"], o["Size"]) for o in p.get("Contents", [])]
        r.log("%s: %d keys %s" % (route, len(keys), json.dumps(keys[:30])))
        pages = sorted(k for k, _ in keys if "/pages/" in k)
        series = {}
        for k in pages:
            d = jl(s3, k)
            for x in d.get("data") or []:
                sid = x.get("series")
                a = series.setdefault(sid, {"from": x.get("period"), "to": x.get("period"), "n": 0, "desc": x.get("series-description"), "units": x.get("units")})
                a["from"] = min(a["from"], x.get("period"))
                a["to"] = max(a["to"], x.get("period"))
                a["n"] += 1
            if pages and k == pages[0]:
                r.log("sample %s" % json.dumps((d.get("data") or [])[:2])[:700])
        r.log("%s series %s" % (route, json.dumps(series)[:4000]))
    try:
        lst = jl(s3, "data/library/eia/list/petroleum_pri_fut.json.gz")
        r.log("library list %s" % json.dumps(lst)[:1500])
    except Exception as e:  # noqa: BLE001
        r.log("library list: %s" % e)
    r.ok("probe done")
