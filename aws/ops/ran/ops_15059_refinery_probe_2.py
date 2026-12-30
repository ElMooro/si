"""Read-only probe 2 for the refinery layer: the shape of EIA's refcap26.xlsx and of an old refcapYY.xls, and which archive
years exist under which names. Writes nothing."""
from pathlib import Path
import io
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-damodaran" / "source"))
from ops_report import report  # noqa: E402
import xlrd  # noqa: E402

B = "https://www.eia.gov/petroleum/refinerycapacity/"


def get(url, n=40_000_000):
    with urllib.request.urlopen(urllib.request.Request(url), timeout=90) as r:
        return r.read(n)


with report("ops_15059_refinery_probe_2") as r:
    good = 0
    try:
        b = get(B + "refcap26.xlsx")
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(b), read_only=True, data_only=True)
        r.log("refcap26.xlsx %d bytes, sheets %s" % (len(b), wb.sheetnames))
        for ws in wb.worksheets:
            rows = list(ws.iter_rows(max_row=9, values_only=True))
            n = sum(1 for _ in ws.iter_rows(values_only=True))
            r.log("sheet %s (%d rows): %s" % (ws.title, n, [[str(x)[:30] for x in list(row)[:14]] for row in rows]))
        good += 1
    except Exception as e:  # noqa: BLE001
        r.log("refcap26: %s" % str(e)[:200])
    try:
        b = get(B + "archive/2005/refcap05.xls")
        wb = xlrd.open_workbook(file_contents=b)
        r.log("refcap05.xls sheets %s" % wb.sheet_names())
        for sh in wb.sheets()[:4]:
            r.log("sheet %s (%d rows): %s" % (sh.name, sh.nrows, [[str(x)[:30] for x in sh.row_values(i)[:14]] for i in range(min(9, sh.nrows))]))
        good += 1
    except Exception as e:  # noqa: BLE001
        r.log("refcap05: %s" % str(e)[:200])
    found = {}
    for y in range(2006, 2026):
        yy = "%02d" % (y % 100)
        for name in ("archive/%d/refcap%s.xls" % (y, yy), "archive/%d/refcap%s.xlsx" % (y, yy), "archive/%d/refcap%s.pdf" % (y, yy),
                     "archive/%d/refcap%d.xls" % (y, y), "archive/%d/refcap%d.xlsx" % (y, y)):
            try:
                with urllib.request.urlopen(urllib.request.Request(B + name, method="HEAD"), timeout=30) as resp:
                    found.setdefault(y, []).append("%s %s" % (name, resp.headers.get("Content-Length")))
            except Exception:  # noqa: BLE001
                pass
    r.log("archive found: %s" % found)
    for y in (2010, 2020):
        try:
            b = get(B + "archive/%d/" % y)
            import re
            r.log("archive/%d/ links: %s" % (y, sorted(set(re.findall(r'href="([^"]+)"', b.decode("utf-8", "replace"))))[:60]))
        except Exception as e:  # noqa: BLE001
            r.log("archive/%d/: %s" % (y, str(e)[:120]))
    if not good:
        r.fail("nothing read")
        sys.exit(1)
    r.ok("probe done")
