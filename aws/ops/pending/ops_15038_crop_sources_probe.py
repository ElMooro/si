"""Read-only probe for build 4 (crop supply and demand): USDA FAS PSD bulk files (world balance sheets since 1960) and USDA OCE
WASDE monthly report data (since April 2010). Prints sizes, columns and a few rows. Changes nothing."""
from pathlib import Path
import csv
import io
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "JustHodl-CropBook/1.0"}
PSD = ["https://apps.fas.usda.gov/psdonline/downloads/psd_alldata_csv.zip",
       "https://apps.fas.usda.gov/psdonline/downloads/psd_grains_pulses_csv.zip",
       "https://apps.fas.usda.gov/psdonline/downloads/psd_oilseeds_csv.zip"]
WASDE = ["https://www.usda.gov/sites/default/files/documents/oce-wasde-report-data-2026-12.csv",
         "https://www.usda.gov/sites/default/files/documents/oce-wasde-report-data-2016-01-to-2020-12.zip"]


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
        return r.status, r.read()


with report("ops_15038_crop_sources_probe") as r:
    bad = 0
    for u in PSD:
        try:
            st, b = get(u)
            z = zipfile.ZipFile(io.BytesIO(b))
            names = z.namelist()
            r.log("OK %s %d bytes files %s" % (u.rsplit('/', 1)[-1], len(b), names[:4]))
            raw = z.read(names[0]).decode("utf-8", "replace")
            rows = list(csv.reader(io.StringIO(raw)))
            r.log("  header %s rows %d" % (rows[0], len(rows)))
            for x in rows[1:3]:
                r.log("  row %s" % x)
            hdr = rows[0]
            if "Commodity_Description" in hdr:
                ci, ai = hdr.index("Commodity_Description"), hdr.index("Attribute_Description")
                yi = hdr.index("Market_Year") if "Market_Year" in hdr else None
                comm = sorted({x[ci] for x in rows[1:] if len(x) > ci})
                attrs = sorted({x[ai] for x in rows[1:] if len(x) > ai})
                yrs = sorted({x[yi] for x in rows[1:] if yi is not None and len(x) > yi})
                r.log("  commodities %d: %s" % (len(comm), comm[:80]))
                r.log("  attributes %d: %s" % (len(attrs), attrs))
                r.log("  years %s .. %s" % (yrs[:2], yrs[-3:]))
        except Exception as e:  # noqa: BLE001
            bad += 1
            r.log("NO %s %s" % (u, repr(e)[:200]))
    for u in WASDE:
        try:
            st, b = get(u)
            if u.endswith(".zip"):
                z = zipfile.ZipFile(io.BytesIO(b))
                r.log("OK %s %d bytes files %s" % (u.rsplit('/', 1)[-1], len(b), z.namelist()[:6]))
                b = z.read(z.namelist()[0])
            raw = b.decode("utf-8-sig", "replace")
            rows = list(csv.reader(io.StringIO(raw)))
            r.log("OK %s rows %d header %s" % (u.rsplit('/', 1)[-1], len(rows), rows[0]))
            for x in rows[1:4]:
                r.log("  row %s" % x)
            h = rows[0]
            for col in ("ReportTitle", "Commodity", "Attribute", "Region", "ProjEstFlag"):
                if col in h:
                    i = h.index(col)
                    r.log("  %s: %s" % (col, sorted({x[i] for x in rows[1:] if len(x) > i})[:60]))
        except Exception as e:  # noqa: BLE001
            bad += 1
            r.log("NO %s %s" % (u, repr(e)[:200]))
    if bad == len(PSD) + len(WASDE):
        r.fail("nothing answered")
        sys.exit(1)
    r.ok("probe done")
