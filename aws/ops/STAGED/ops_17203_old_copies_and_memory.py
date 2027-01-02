"""ops 17203 - READ-ONLY: what the bucket's 1.5 TB is made of (current files and old copies by folder, age and size class, from S3's own
inventory of the live bucket), and how much of its paid memory each of the dearest engines really uses (its own REPORT lines).
Raw figures sealed; nothing is written but the report."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import multiprocessing as mp
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
PRIVATE = "justhodl-ops-private-857687956942"
ENGINES = ["justhodl-" + x for x in ("symdir polygon-bank finra-full eia-bank search-library national-stats fmp-walker buy-check asset-picker ecb-deep provider-series tradingview bank-histories katlin flow-lookthrough thesis-engine "
           "signal-genealogy fmp-bank wl-engines bank-factors institutions exchange-breadth etf-holdings stock-compare theme-heat options-analytics etf-assets risk-reward etf-global-desk etf-universe etf-bank bottom fortress share-flows-desk "
           "sdmx-walker market-map bcb-sgs fifx-vol-migration portfolio port-cargo etf-true-flows regime-board outcome-checker feed-catalog research-backtest").split()]


def client(name):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "standard"}, read_timeout=120))


def fam(p):
    if len(p) == 1:
        return "(root)"
    if len(p) == 2:
        return p[0] + "/(files)"
    return "/".join(p[:min(4 if p[1] in ("warm", "providers") or p[0] == "audit-private" else 3, len(p) - 1)]) + "/"


def read_part(job):
    from urllib.parse import unquote
    key, ik, il, im, iz, idt, isc = job
    out, cache = defaultdict(lambda: [0, 0]), {}
    raw = gzip.decompress(client("s3").get_object(Bucket=PRIVATE, Key=key)["Body"].read()).decode("utf-8")
    today = datetime.now(timezone.utc).date()
    ages = {}
    for line in raw.splitlines():
        c = line[1:-1].split('","')
        k = c[ik]
        d = k.rpartition("/")[0] or k.rpartition("%2F")[0] or k
        f = cache.get(d)
        if f is None:
            f = cache[d] = fam(unquote(k).split("/"))
        st = "m" if c[im] == "true" else "c" if c[il] == "true" else "o"
        day = c[idt][:10]
        a = ages.get(day)
        if a is None:
            n = (today - datetime.strptime(day, "%Y-%m-%d").date()).days
            a = ages[day] = 7 if n <= 7 else 30 if n <= 30 else 60 if n <= 60 else 999
        z = int(c[iz] or 0)
        s = 0 if z < 131072 else 1 if z < 1048576 else 2 if z < 10485760 else 3
        x = out[(f, st, a, s, c[isc][:4] if isc is not None else "")]
        x[0] += 1
        x[1] += z
    return dict(out)


def inventory():
    s3 = client("s3")
    mans = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=PRIVATE, Prefix="inventory/justhodl-dashboard-live/versions-daily/") for o in p.get("Contents", []) if o["Key"].endswith("/manifest.json")]
    m = sorted(mans)[-1]
    man = json.loads(s3.get_object(Bucket=PRIVATE, Key=m)["Body"].read())
    sch = [x.strip() for x in man["fileSchema"].split(",")]
    i = [sch.index(x) for x in ("Key", "IsLatest", "IsDeleteMarker", "Size", "LastModifiedDate")] + [sch.index("StorageClass") if "StorageClass" in sch else None]
    tot = defaultdict(lambda: [0, 0])
    with mp.get_context("spawn").Pool(4) as pool:
        for a in pool.imap_unordered(read_part, [(f["key"], *i) for f in man["files"]]):
            for k, v in a.items():
                tot[k][0] += v[0]
                tot[k][1] += v[1]
    return {"stamp": m.split("/")[-2], "schema": sch, "rows": [[*k, *v] for k, v in tot.items()]}


def memory():
    lg, out = client("logs"), {}
    end = int(time.time())

    def ask(groups, q, days):
        qid = lg.start_query(logGroupNames=groups, startTime=end - days * 86400, endTime=end, queryString=q, limit=1000)["queryId"]
        for _ in range(60):
            a = lg.get_query_results(queryId=qid)
            if a["status"] in ("Complete", "Failed", "Cancelled"):
                return [[f["value"] for f in r if f["field"] != "@ptr"] for r in a["results"]]
            time.sleep(1.5)
        return []
    have = {g["logGroupName"] for p in lg.get_paginator("describe_log_groups").paginate(logGroupNamePrefix="/aws/lambda/justhodl-") for g in p["logGroups"]}
    names = ["/aws/lambda/" + n for n in ENGINES if "/aws/lambda/" + n in have]
    out["report"] = ask(names[:50], 'filter @type="REPORT" | stats count() as n, max(@maxMemoryUsed)/1000/1000 as used, pct(@maxMemoryUsed,50)/1000/1000 as p50, max(@memorySize)/1000/1000 as mem, avg(@duration) as ms, pct(@duration,50) as p50ms, sum(@duration) as total by @log', 7)
    sym = ["/aws/lambda/justhodl-symdir"]
    out["sym_hours"] = ask(sym, 'filter @type="REPORT" | stats count() as n, sum(@duration)/1000 as s, max(@maxMemoryUsed)/1000000 as used, count(@initDuration) as cold by bin(1h)', 7)
    out["sym_len"] = ask(sym, 'filter @type="REPORT" | stats count() as n, sum(@duration)/1000 as s by floor(log(@duration)/log(10)*2)/2 as mag', 7)
    out["sym_mem"] = ask(sym, 'filter @type="REPORT" | stats count() as n, sum(@duration)/1000 as s by floor(@maxMemoryUsed/250000000)*250 as mb', 7)
    out["sym_lines"] = ask(sym, 'filter @type!="REPORT" and @type!="START" and @type!="END" | fields substr(@message,0,48) as h | stats count() as n by h | sort n desc | limit 60', 2)
    return out


def main():
    from ops_report import report
    import sealed_report
    with report("ops_17203_old_copies_and_memory") as r:
        r.heading("ops 17203 - what the bucket holds and what the dearest engines use (read-only)")
        doc = {}
        for k, f in (("inventory", inventory), ("memory", memory)):
            try:
                doc[k] = f()
                r.log("%s read" % k)
            except Exception as ex:  # noqa: BLE001
                doc[k] = {"error": "%s: %s" % (type(ex).__name__, str(ex)[:300])}
                r.warn("%s: %s" % (k, doc[k]["error"]))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(doc, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read-only; nothing changed")


if __name__ == "__main__":
    main()
