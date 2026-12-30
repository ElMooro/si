#!/usr/bin/env python3
"""ops 19721 - industry booms and busts: the code lists of the public sources (Fed G.17, Census M3, BEA input-output), so that every industry
can be tied to its own orders, output, capacity, prices and metals.  Read only."""
import collections
import io
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402
import store as S  # noqa: E402

with report("ops_19721_boom_signs_codes") as r:
    r.heading("Code lists")
    ip = S.kept("in/g17_ip_sa.txt").decode("latin1").splitlines()
    r.log("ip_sa first lines: " + " || ".join(ip[:4]) + " ... " + ip[-1])
    seen = collections.OrderedDict()
    for ln in ip:
        q = ln.split('"')
        k = q[1] if len(q) > 1 else ln.split()[0]
        y = (q[2] if len(q) > 1 else ln[len(k):]).split()[0]
        seen.setdefault(k, [y, y])[1] = y
    r.log("ip codes: " + " ".join("%s:%s" % (k, v[0]) for k, v in seen.items()))
    for i, keep in ((13, ("IP", "CAPUTL", "CAP")), (95, ("A",))):
        rows = [x for x in S.doc(S.ROOT + "in/fred_release_%d.json.gz" % i) if x[2] == "M" and x[3] == "SA"]
        if i == 13:
            rows = [x for x in rows if x[0].startswith("IPG") or x[0].startswith("IPB")]
        r.log("release %d: " % i + " | ".join("%s %s (%s)" % (x[0], x[1].replace("Industrial Production: ", "").replace("Manufacturers' ", ""), x[4][:4]) for x in rows))
    import subprocess
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl"], check=True)
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(S.kept("in/IOUse_After_Redefinitions_PRO_DET.xlsx")), read_only=True, data_only=True)
    r.log("sheets: %s" % wb.sheetnames)
    ws = wb[wb.sheetnames[-1]]
    rows = list(ws.iter_rows(values_only=True))
    for q in range(0, 7):
        r.log("row %d: %s" % (q, [str(x)[:30] for x in rows[q][:12]]))
    r.log("commodities: " + " | ".join("%s %s" % (x[0], x[1]) for x in rows[5:] if x and x[0]))
    wb = openpyxl.load_workbook(io.BytesIO(S.kept("in/pink.xlsx")), read_only=True, data_only=True)
    ws = wb["Monthly Prices"]
    rows = list(ws.iter_rows(values_only=True))
    for q in range(3, 8):
        r.log("pink %d: %s" % (q, [str(x) for x in rows[q]]))
    r.log("pink last: %s" % [str(x) for x in rows[-1]][:8])
