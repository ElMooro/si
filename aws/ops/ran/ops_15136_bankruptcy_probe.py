"""Read only: how many 8-K filings each year name Item 1.03 (bankruptcy or receivership) in SEC EDGAR's full-text search, and what one
recent month's hits look like (form, date, company). Counts and names only; nothing is written."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
import edgar  # noqa: E402

UA = edgar.USER_AGENT


def fts(q, start, end, forms="8-K", frm=0):
    p = urllib.parse.urlencode({"q": q, "forms": forms, "dateRange": "custom", "startdt": start, "enddt": end})
    url = "https://efts.sec.gov/LATEST/search-index?%s&from=%d" % (p, frm)
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"}), timeout=60) as r:
        return json.loads(r.read())


with report("ops_15136_bankruptcy_probe") as r:
    for q in ('"Item 1.03"', '"Item 1.03" "Bankruptcy or Receivership"'):
        row = []
        for y in list(range(2001, 2027, 1)):
            try:
                d = fts(q, "%d-01-01" % y, "%d-12-31" % y)
                t = (d.get("hits") or {}).get("total") or {}
                row.append("%d:%s%s" % (y, t.get("value"), "+" if t.get("relation") == "gte" else ""))
            except Exception as e:  # noqa: BLE001
                row.append("%d:err %s" % (y, str(e)[:40]))
            time.sleep(0.2)
        r.log("%s -> %s" % (q, " ".join(row)))
    d = fts('"Item 1.03" "Bankruptcy or Receivership"', "2026-11-01", "2026-12-30")
    hits = (d.get("hits") or {}).get("hits") or []
    r.log("recent total %s, first page %d" % ((d.get("hits") or {}).get("total"), len(hits)))
    for h in hits[:40]:
        s = h.get("_source") or {}
        r.log("hit %s %s %s items=%s %s" % (s.get("file_date"), s.get("form"), (s.get("display_names") or ["?"])[0][:70], s.get("items"), s.get("adsh")))
    r.log("source keys %s" % (sorted((hits[0].get("_source") or {}).keys()) if hits else None))
    # monthly counts, one year, to see the noise
    m = []
    for k in range(1, 13):
        e = "2009-%02d-%02d" % (k, [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][k - 1])
        d = fts('"Item 1.03" "Bankruptcy or Receivership"', "2009-%02d-01" % k, e)
        m.append(((d.get("hits") or {}).get("total") or {}).get("value"))
        time.sleep(0.2)
    r.log("2009 months %s" % m)
    r.ok("probe done")
