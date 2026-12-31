"""Read only: OECD quarterly real GDP growth (every OECD country and the G20) and how far back the site's banks hold each country's stock index
and US-listed country fund. Prints counts and first dates only; nothing is written."""
from pathlib import Path
import csv
import gzip
import io
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-global-markets" / "source"))
from ops_report import report  # noqa: E402
import gm_universe as U  # noqa: E402

FLOWS = {"oecd": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.NAD,DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_OECD,/Q.Y..S1.S1.B1GQ._Z._Z._Z.PC.L..?format=csvfile&startPeriod=1990-Q1",
         "g20": "https://sdmx.oecd.org/public/rest/data/OECD.SDD.NAD,DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_G20,/Q.Y..S1.S1.B1GQ._Z._Z._Z.PC.L..?format=csvfile&startPeriod=1990-Q1"}


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl probe)"}), timeout=240) as r:
        return r.read()


with report("ops_15133_world_growth_probe") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    for k, url in FLOWS.items():
        t0 = time.time()
        try:
            body = get(url).decode("utf-8-sig", "replace")
        except Exception as e:  # noqa: BLE001
            r.log("%s failed: %s" % (k, str(e)[:200]))
            continue
        rows = list(csv.DictReader(io.StringIO(body)))
        r.log("%s %d KB %d rows in %.0fs; header %s" % (k, len(body) // 1024, len(rows), time.time() - t0, list(rows[0].keys()) if rows else None))
        tr = {}
        for x in rows:
            tr.setdefault(x.get("TRANSFORMATION"), set()).add(x.get("REF_AREA"))
        r.log("%s transformations %s" % (k, {t: len(a) for t, a in tr.items()}))
        span = {}
        for x in rows:
            if x.get("TRANSFORMATION") == "G1" or x.get("TRANSFORMATION") == "GY":
                a = (x["REF_AREA"], x["TRANSFORMATION"])
                p = x.get("TIME_PERIOD")
                lo, hi = span.get(a, (p, p))
                span[a] = (min(lo, p), max(hi, p))
        r.log("%s spans %s" % (k, sorted(("%s/%s" % a, s) for a, s in span.items())))
        r.log("%s sample %s" % (k, [dict((kk, x[kk]) for kk in ("REF_AREA", "TIME_PERIOD", "TRANSFORMATION", "OBS_VALUE") if kk in x) for x in rows[-3:]]))
    for c in U.COUNTRIES:
        out = [c["iso2"] if isinstance(c, dict) else str(c)[:20]]
        idx = c.get("index") if isinstance(c, dict) else None
        fund = c.get("fund") if isinstance(c, dict) else None
        for key in ([("idx", "data/warm/fmp/historical-price-eod-full/%s.json.gz" % idx["sym"])] if idx else []) + ([("fund", "data/warm/polygon-full/eod/%s.json.gz" % fund)] if fund else []):
            try:
                b = s3.get_object(Bucket="justhodl-dashboard-live", Key=key[1])["Body"].read()
                d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
                rowsd = d if isinstance(d, list) else (d.get("rows") or d.get("historical") or d.get("bars") or d.get("data") or [])
                first = rowsd[0] if rowsd else None
                last = rowsd[-1] if rowsd else None
                out.append("%s n=%d first=%s last=%s keys=%s" % (key[0], len(rowsd), str(first)[:70], str(last)[:50], list(d.keys())[:6] if isinstance(d, dict) else "list"))
            except Exception as e:  # noqa: BLE001
                out.append("%s missing (%s)" % (key[0], type(e).__name__))
        r.log("bank " + " | ".join(out))
    r.ok("probe done")
