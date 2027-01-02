"""Read only: the credit cycle builder (aws/lambdas/justhodl-credit-cycle/source/cc_build.py) on today's BIS bulk files, printed, nothing written."""
from pathlib import Path
import io
import json
import sys
import urllib.request
import zipfile
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-credit-cycle" / "source"))
from ops_report import report  # noqa: E402
import cc_build as B  # noqa: E402

with report("ops_15112_credit_cycle_dry") as r:
    parsed, names = {}, {}
    for f in ("WS_CREDIT_GAP", "WS_DSR", "WS_SPP", "WS_TC"):
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(urllib.request.Request("https://data.bis.org/static/bulk/%s_csv_flat.zip" % f, headers={"User-Agent": "Mozilla/5.0"}), timeout=120).read()))
        rows, nm, keys = B.parse_flat(z.read(z.namelist()[0]).decode("utf-8", "replace"))
        names.update(nm)
        parsed[f] = rows
        if f == "WS_CREDIT_GAP":
            old = B.to_sdmx_csv(rows, keys)
            r.log("old-format head: %s" % old.splitlines()[:2])
    doc = B.build(parsed["WS_CREDIT_GAP"], parsed["WS_DSR"], parsed["WS_SPP"], parsed["WS_TC"], names, date(2026, 12, 30))
    body = json.dumps(doc, separators=(",", ":")).encode()
    import gzip
    r.log("doc %d KB, gz %d KB; newest %s; counts %s" % (len(body) // 1024, len(gzip.compress(body)) // 1024, doc["newest"], doc["counts"]))
    r.log("read: %s" % doc["read"])
    for row in doc["rows"]:
        r.log("row %s" % json.dumps(row)[:400])
    r.log("test %s" % json.dumps(doc["test"]))
    for e in doc["episodes"][:30]:
        r.log("episode %s" % e)
    r.log("episodes %d, slump after %d of %d known" % (len(doc["episodes"]), sum(1 for e in doc["episodes"] if e.get("slump")), sum(1 for e in doc["episodes"] if e.get("slump") is not None)))
    r.log("US hist keys %s, gap starts %s" % (list(doc["hist"]["US"]), doc["hist"]["US"]["gap"][0]))
    r.ok("dry done")
