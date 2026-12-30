"""Read-only probe for the energy map's refinery layer: EIA Refinery Capacity Report (table 3, by refinery) and its archive,
and the Census places gazetteer for city positions. Writes nothing."""
from pathlib import Path
import io
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def get(url, n=40_000_000):
    head = {} if "eia.gov" in url else {"User-Agent": "JustHodl Research"}
    req = urllib.request.Request(url, headers=head)
    with urllib.request.urlopen(req, timeout=90) as r:
        return r.status, r.headers.get("Content-Type", ""), r.read(n)


with report("ops_15058_refinery_probe") as r:
    good = 0
    for url in ("https://www.eia.gov/petroleum/refinerycapacity/", "https://www.eia.gov/petroleum/refinerycapacity/archive/"):
        try:
            st, ct, b = get(url)
            t = b.decode("utf-8", "replace")
            links = sorted(set(re.findall(r'href="([^"]+\.(?:xlsx?|pdf|zip|csv))"', t, re.I)))
            r.log("%s -> %s %s, %d links: %s" % (url, st, ct, len(links), links[:80]))
            good += 1
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (url, str(e)[:200]))
    for url in ("https://www.eia.gov/petroleum/refinerycapacity/table3.xlsx", "https://www.eia.gov/petroleum/refinerycapacity/table3.xls",
                "https://www.eia.gov/petroleum/refinerycapacity/refcap23.xls"):
        try:
            st, ct, b = get(url)
            r.log("%s -> %s %s %d bytes, head %r" % (url, st, ct, len(b), b[:8]))
            good += 1
            try:
                import openpyxl
                wb = openpyxl.load_workbook(io.BytesIO(b), read_only=True, data_only=True)
                for ws in wb.worksheets[:3]:
                    rows = list(ws.iter_rows(max_row=14, values_only=True))
                    r.log("sheet %s: %s" % (ws.title, [list(x)[:12] for x in rows]))
            except Exception as e:  # noqa: BLE001
                r.log("not xlsx: %s" % str(e)[:120])
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (url, str(e)[:200]))
    try:
        st, ct, b = get("https://www2.census.gov/geo/docs/maps-data/data/gazetteer/2023_Gazetteer/2023_Gaz_place_national.zip")
        z = zipfile.ZipFile(io.BytesIO(b))
        name = z.namelist()[0]
        lines = z.read(name).decode("latin-1").splitlines()
        r.log("gazetteer %d bytes, %s, %d lines: %s" % (len(b), name, len(lines), lines[:3]))
        good += 1
    except Exception as e:  # noqa: BLE001
        r.log("gazetteer: %s" % str(e)[:200])
    if not good:
        r.fail("nothing answered")
        sys.exit(1)
    r.ok("probe done")
