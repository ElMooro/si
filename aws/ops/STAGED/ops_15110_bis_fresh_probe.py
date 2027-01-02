"""Read only: can the BIS credit gap, debt service, house price and total credit flows be read fresh from BIS today, and what does the
sdmx walker's state say about its BIS lane. Nothing is written."""
from pathlib import Path
import csv
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (research)"}
with report("ops_15110_bis_fresh_probe") as r:
    for f in ("WS_CREDIT_GAP", "WS_DSR"):
        for url in ("https://stats.bis.org/api/v1/data/%s/all/all?format=csv" % f,
                    "https://stats.bis.org/api/v2/data/dataflow/BIS/%s/1.0/all?format=csv" % f,
                    "https://data.bis.org/static/bulk/%s_csv_flat.zip" % f):
            t0 = time.time()
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=90) as resp:
                    b = resp.read()
                    ct = resp.headers.get("Content-Type")
                if b[:2] == b"PK":
                    z = zipfile.ZipFile(io.BytesIO(b))
                    nm = z.namelist()
                    b2 = z.read(nm[0])
                    r.log("  zip %s -> %s %d bytes" % (nm, nm[0], len(b2)))
                    b = b2
                text = b.decode("utf-8", "replace").lstrip("\ufeff")
                rd = csv.reader(io.StringIO(text))
                hdr = next(rd)
                per = [row[hdr.index("TIME_PERIOD")] for row in rd if "TIME_PERIOD" in hdr and len(row) > hdr.index("TIME_PERIOD")]
                r.log("%s %s: %d bytes %.0fs %s, cols %s, periods %s .. %s, %d rows" % (f, url.split("/")[2] + url[url.index("/", 8):][:40], len(b), time.time() - t0, ct, hdr[:8], min(per) if per else None, max(per) if per else None, len(per)))
            except Exception as e:  # noqa: BLE001
                r.log("%s %s: %s %s" % (f, url[:70], type(e).__name__, str(e)[:150]))
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    for key in ("data/warm/bis/_state.json", "data/warm/bis/state.json", "data/sdmx-walker.json", "data/warm/_sdmx_walker_state.json"):
        try:
            raw = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read()
            raw = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
            d = json.loads(raw)
            r.log("%s: %s" % (key, json.dumps(d.get("bis", d) if isinstance(d, dict) else d)[:900]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (key, type(e).__name__))
    pg = s3.get_paginator("list_objects_v2")
    n = 0
    for page in pg.paginate(Bucket="justhodl-dashboard-live", Prefix="data/warm/bis/", Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            r.log("prefix %s" % cp["Prefix"])
        for o in page.get("Contents", []):
            n += 1
            if n < 15:
                r.log("obj %s %s %d" % (o["Key"], o["LastModified"].isoformat()[:16], o["Size"]))
    r.ok("probe done")
