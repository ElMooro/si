#!/usr/bin/env python3
"""ops 19723 - industry booms and busts (Khalid, Dec 30 2026 20:27 UTC): the public record of factories, metals, orders, freight and building into the
private bank (boom-signs-bank/v1/phys.json.gz).  Public government data; the report says what answered and how far back it goes."""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19723_boom_signs_inputs") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    import inputs as I
    import store as S
    from industries import MAP
    r.heading("The public record")
    D = I.main(log=r.log)
    for p in ("d:", "ppi:", "m3:"):
        r.log(p + " " + ", ".join("%s %s-%s" % (k[len(p):], min(v), max(v)) for k, v in D.items() if k.startswith(p)))
    r.log("pink: " + ", ".join("%s %s-%s" % (k[5:], min(v)[:4], max(v)) for k, v in D.items() if k.startswith("pink:")))
    for p in ("ip", "utl", "cap"):
        r.log("%s codes missing from the map: %s" % (p, " ".join("%s(%s)" % (n, "/".join(d["ip"])) for n, d in MAP.items() if d["ip"] and not any(p + ":" + c in D for c in d["ip"])) or "none"))
    use, names = I.bea_use(S.kept("in/IOUse_After_Redefinitions_PRO_DET.xlsx"))
    r.log("use table: %d commodities, %d buyers; last columns %s" % (len(use), len(names), " ".join(list(names)[-24:])))
    F = I.french(S.kept("in/49_Industry_Portfolios_CSV.zip"), "Average Value Weighted Returns -- Monthly")
    r.log("French 49: %d industries %s-%s" % (len(F), min(F["Steel"]), max(F["Steel"])))
