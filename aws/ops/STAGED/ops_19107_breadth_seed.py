"""ops 19107 - puts the S&P 500 breadth history in place (data/sp500-breadth.json) for the chart's breadth panes (Khalid 2026-12-28:
"keep working on adding proven trend reversal detection tools and top tools and bottom tools to my system that it doesnt have").

The daily counts since 1998 were made by ops 19105 from the private Sharadar bank (S&P 500 members of each day); this run takes
them from that report, keeps the S&P columns only (counts, no licensed price), writes the document, then lets sharadar_breadth add
the bank's days after Dec 24 exactly as the daily engine will. Backup of any earlier document first."""
import base64
import gzip
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
import sharadar_bank as B  # noqa: E402
import sharadar_breadth as SB  # noqa: E402

NAME = "ops_19107_breadth_seed"

with report(NAME) as r:
    md = (ROOT / "aws/ops/reports/latest/ops_19105_turns_inputs.md").read_text()
    m = re.search(r"<!-- DATA turns-inputs \d+\n(.*?)\nDATA-END -->", md, re.S)
    if not m:
        r.fail("the 19105 report holds no DATA block")
        sys.exit(1)
    inp = json.loads(gzip.decompress(base64.b64decode(m.group(1).replace("\n", ""))))
    b = inp["breadth"]
    assert b["cols"][:12] == ["day", "sp_n", "sp_adv", "sp_dec", "sp_upv", "sp_dnv", "sp_a50", "sp_n50", "sp_a200", "sp_n200", "sp_nh", "sp_nl"]
    rows = [row[:12] for row in b["rows"] if row[1]]
    r.kv(rows=len(rows), first=rows[0][0], last=rows[-1][0])
    s3 = B.s3c()
    old = B.get_json(s3, SB.DOC, None)
    if old:
        B.put_json(s3, "sharadar-bank/backups/sp500-breadth-before-19107.json", old)
        r.log("backed up the earlier document (%d rows)" % len(old.get("rows") or []))
    SB.write(s3, rows)
    got = SB.refresh(s3, 600)
    r.kv(refresh=got)
    doc = B.get_json(s3, SB.DOC, {})
    r.kv(doc_rows=len(doc.get("rows") or []), doc_last=doc.get("last"), bytes=len(json.dumps(doc)))
    for row in (doc.get("rows") or [])[-4:]:
        r.log("row %s" % row)
    # the engine's way of counting (260 days of files before each day) must give the runner's numbers: recount Dec 18-24
    days = [x for x in SB.bank_days(s3, "2025") if x[0] <= rows[-1][0]][-(SB.LOOKBACK + 5):]
    mem = SB.members_by_day(B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}, [d for d, _ in days])
    again = SB.count([(d, SB._load(s3, k)) for d, k in days], mem)[-5:]
    want = {x[0]: x for x in rows}
    diff = [(x, want.get(x[0])) for x in again if want.get(x[0]) != x]
    r.kv(recount_days=[x[0] for x in again], differences=diff[:5])
    if diff:
        r.fail("the engine's count and the runner's count differ")
        sys.exit(1)
    r.ok("S&P 500 breadth since %s in place, last day %s" % (doc.get("first"), doc.get("last")))
