"""ops 10730 (watchlist task, read only): the last rows and the newest columns of each sheet in ifo's Germany real-time workbook,
to see where its 2026 months are. Nothing is written."""
import pathlib
import re
import sys
import urllib.request
import zipfile
import io

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-national-stats" / "source"))
from ops_report import report  # noqa: E402


def main():
    import ns_read as NR
    raw = urllib.request.urlopen(urllib.request.Request("https://www.ifo.de/sites/default/files/facts/vintage/Germany-ifo-vintage.xlsx",
                                                        headers={"User-Agent": "Mozilla/5.0"}), timeout=60).read()
    names = re.findall(r'<sheet\b[^>]*name="([^"]+)"', zipfile.ZipFile(io.BytesIO(raw)).read("xl/workbook.xml").decode())
    with report("ops_10730_ifo_tail") as r:
        r.log("sheets %s" % names)
        for n in names:
            rows = NR.xlsx_rows(raw, "^%s$" % re.escape(n))
            r.log("%s: %d rows, header tail %s" % (n, len(rows), [str(c)[:10] for c in (rows[0] or [])[-4:]]))
            for rw in rows[-4:]:
                r.log("  %s | last cells %s | width %d" % (str(rw[0])[:20] if rw else "", [str(c)[:8] for c in (rw or [])[-4:]], len(rw or [])))
        r.ok("done")


if __name__ == "__main__":
    main()
