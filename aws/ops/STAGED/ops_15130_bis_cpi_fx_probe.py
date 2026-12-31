"""Read only: BIS bulk consumer prices (WS_LONG_CPI) and exchange rates (WS_XRU): headers, the codes each column carries, how many areas,
first and last periods. Prints counts and codes only."""
from pathlib import Path
import collections
import csv
import io
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15130_bis_cpi_fx_probe") as r:
    for flow in ("WS_LONG_CPI", "WS_XRU"):
        u = "https://data.bis.org/static/bulk/%s_csv_flat.zip" % flow
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (research)"}), timeout=180) as f:
            b = f.read()
        z = zipfile.ZipFile(io.BytesIO(b))
        r.log("%s: %d KB, files %s" % (flow, len(b) // 1024, z.namelist()))
        text = z.read(z.namelist()[0]).decode("utf-8", "replace").lstrip("\ufeff")
        rd = csv.reader(io.StringIO(text))
        hdr = next(rd)
        r.log("header %s" % hdr)
        vals = collections.defaultdict(collections.Counter)
        per = {}
        n = 0
        for row in rd:
            n += 1
            d = dict(zip(hdr, row))
            for h in hdr:
                if h.split(":")[0] in ("FREQ", "UNIT_MEASURE", "COLLECTION", "CURRENCY", "REF_AREA"):
                    vals[h][d.get(h, "")[:40]] += 1
            k = (d.get(hdr[1], ""), d.get("UNIT_MEASURE:Unit of measure", d.get("COLLECTION:Collection", "")))
            t = [v for h, v in d.items() if h.startswith("TIME_PERIOD")]
            if t:
                lo, hi = per.get(k, (t[0], t[0]))
                per[k] = (min(lo, t[0]), max(hi, t[0]))
        r.log("rows %d" % n)
        for h, c in vals.items():
            r.log("%s: %d values; top %s" % (h, len(c), c.most_common(8)))
        for k in sorted(per)[:6] + sorted(per)[-4:]:
            r.log("span %s %s" % (k, per[k]))
        us = [(k, v) for k, v in per.items() if k[0].startswith("US") or k[0].startswith("M") or k[0].startswith("JP")][:8]
        r.log("samples %s" % us)
    r.ok("probe done")
