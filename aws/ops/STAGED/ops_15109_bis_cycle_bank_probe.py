"""Read only: what the BIS files already banked at data/warm/bis/data/ hold (credit gap, debt service, house prices, total credit),
plus the BIS terms page wording on reuse. Nothing is written."""
from pathlib import Path
import csv
import gzip
import io
import re
import sys
import urllib.request
from collections import Counter, defaultdict

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15109_bis_cycle_bank_probe") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    for fid in ("WS_CREDIT_GAP", "WS_DSR", "WS_SPP", "WS_TC", "WS_DPP", "WS_CPP", "WS_LBS_D_PUB", "WS_GLI", "WS_CBPOL"):
        key = "data/warm/bis/data/%s.dat.gz" % fid
        try:
            o = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)
        except Exception as e:  # noqa: BLE001
            r.log("%s: none (%s)" % (fid, type(e).__name__))
            continue
        raw = o["Body"].read()
        body = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
        text = body.decode("utf-8", "replace").lstrip("\ufeff")
        rd = csv.reader(io.StringIO(text))
        hdr = next(rd)
        rows = list(rd)
        r.log("%s: %d KB gz, modified %s, %d rows, cols %s" % (fid, len(raw) // 1024, o["LastModified"].isoformat()[:16], len(rows), hdr[:40]))
        idx = {h.strip(): i for i, h in enumerate(hdr)}
        for col in hdr:
            c = col.strip()
            if c in ("OBS_VALUE", "TIME_PERIOD", "OBS_STATUS", "OBS_CONF", "OBS_PRE_BREAK", "COMMENT_OBS", "TITLE", "TITLE_TS"):
                continue
            vals = Counter(row[idx[c]] for row in rows if len(row) > idx[c])
            if 1 < len(vals) <= 60:
                r.log("   %s: %s" % (c, dict(vals.most_common(12)) if len(vals) > 12 else dict(vals)))
            elif len(vals) > 60:
                r.log("   %s: %d values" % (c, len(vals)))
        if "TIME_PERIOD" in idx:
            per = [row[idx["TIME_PERIOD"]] for row in rows if len(row) > idx["TIME_PERIOD"]]
            r.log("   periods %s .. %s" % (min(per), max(per)))
            r.log("   sample %s" % rows[0][:30])
            r.log("   sample %s" % rows[-1][:30])
    for url in ("https://www.bis.org/terms_conditions.htm", "https://www.bis.org/statistics/about_statistics.htm"):
        try:
            h = urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=30).read().decode("utf-8", "replace")
            t = re.sub(r"<[^>]+>", " ", h)
            t = re.sub(r"\s+", " ", t)
            for w in ("reproduc", "commercial", "statistic", "permission", "copyright", "cite", "source"):
                for m in list(re.finditer(w, t, re.I))[:3]:
                    r.log("   [%s] %s" % (w, t[max(0, m.start() - 220): m.start() + 260]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (url, e))
    r.ok("read")
