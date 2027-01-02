"""Read only: first rows and newest periods of the BIS bulk flat files for credit gap, debt service, house prices, total credit."""
from pathlib import Path
import csv
import io
import sys
import time
import urllib.request
import zipfile
from collections import Counter

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15111_bis_bulk_rows") as r:
    for f in ("WS_CREDIT_GAP", "WS_DSR", "WS_SPP", "WS_TC"):
        t0 = time.time()
        b = urllib.request.urlopen(urllib.request.Request("https://data.bis.org/static/bulk/%s_csv_flat.zip" % f, headers={"User-Agent": "Mozilla/5.0"}), timeout=120).read()
        z = zipfile.ZipFile(io.BytesIO(b))
        raw = z.read(z.namelist()[0])
        rd = csv.reader(io.StringIO(raw.decode("utf-8", "replace").lstrip("\ufeff")))
        hdr = next(rd)
        rows = list(rd)
        r.log("%s: zip %d KB, csv %d KB, %d rows, %.0fs" % (f, len(b) // 1024, len(raw) // 1024, len(rows), time.time() - t0))
        r.log("  hdr %s" % hdr)
        r.log("  row %s" % rows[0])
        r.log("  row %s" % rows[len(rows) // 2])
        ti = [i for i, h in enumerate(hdr) if h.startswith("TIME_PERIOD")][0]
        per = Counter(row[ti] for row in rows)
        r.log("  newest periods %s" % sorted(per.items())[-4:])
        ci = [i for i, h in enumerate(hdr) if h.startswith(("BORROWERS_CTY", "REF_AREA"))][0]
        last = {}
        for row in rows:
            last[row[ci]] = max(last.get(row[ci], ""), row[ti])
        r.log("  areas %d; sample %s" % (len(last), sorted(last.items())[:70]))
    r.ok("rows read")
