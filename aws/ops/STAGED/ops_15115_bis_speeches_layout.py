"""Read only: the layout of the BIS speeches files (2026 and 1997): file names, columns, counts by central bank, sizes. No speech text is printed."""
from pathlib import Path
import csv
import io
import sys
import urllib.request
import zipfile
from collections import Counter

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

csv.field_size_limit(1 << 30)
with report("ops_15115_bis_speeches_layout") as r:
    for y in ("2026", "1997", "2008"):
        u = "https://www.bis.org/speeches/download-central-bankers-speeches/speeches-%s.zip" % y
        u = "https://www.bis.org/pages/download-central-bankers-speeches/speeches-%s.zip" % y
        b = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (research)"}), timeout=120).read()
        z = zipfile.ZipFile(io.BytesIO(b))
        r.log("%s: zip %d KB, files %s" % (y, len(b) // 1024, [(i.filename, i.file_size) for i in z.infolist()][:5]))
        name = z.namelist()[0]
        raw = z.read(name).decode("utf-8", "replace")
        rows = list(csv.reader(io.StringIO(raw)))
        hdr = rows[0]
        r.log("  cols %s, %d rows" % (hdr, len(rows) - 1))
        for row in rows[1:3]:
            r.log("  row %s" % [c[:90] for c in row])
        for i, h in enumerate(hdr):
            vals = Counter(row[i] for row in rows[1:] if len(row) > i)
            lens = [len(row[i]) for row in rows[1:] if len(row) > i]
            r.log("  %s: %d distinct, mean length %d, top %s" % (h, len(vals), sum(lens) // max(1, len(lens)), [(k[:60], v) for k, v in vals.most_common(8)] if len(vals) < len(rows) * 0.8 else "-"))
    r.ok("layout read")
