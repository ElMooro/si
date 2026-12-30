#!/usr/bin/env python3
"""ops 19724 - industry booms and busts (Khalid, Dec 30 2026 20:27 and 20:28 UTC): each sign held against what the industries' stocks did next, on
the years to 2010 and again on the years since.  Reads private banks; the report holds results of tests only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19724_boom_signs_study") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    import study as Y
    r.heading("Signs of booms and busts, tested")
    b, W, X, L, T, R = Y.main(log=r.log)
    f = lambda v, d=1: "-" if v is None else "%.*f" % (d, 100 * v)  # noqa: E731
    r.log("columns: link x100 (t) | top fifth less average, bottom fifth less average, points in 12 months | boom after top fifth % (usual), bust after bottom fifth % (usual); first to 2010, then since 2011; last the 3 month link (t) then and since")
    for k in sorted(R, key=lambda k: -abs(R[k][12]["then"]["t"] if R[k][12]["then"]["t"] == R[k][12]["then"]["t"] else 0)):
        q = R[k][12]
        s = []
        for p in ("then", "since"):
            x = q[p]
            if not x["months"]:
                s.append("none")
                continue
            s.append("%s (%.1f) | %s %s | %s (%s) %s (%s) n%d" % (f(x["ic"]), x["t"], f(x["top"] - x["mid"]), f(x["low"] - x["mid"]), f(x["up"], 0), f(x["b_up"], 0), f(x["dn"], 0), f(x["b_dn"], 0), x["n"]))
        z = R[k][3]
        r.log("%s: %s  ||  %s  || 3m %s (%.1f), %s (%.1f)" % (k, s[0], s[1], f(z["then"]["ic"]), z["then"]["t"], f(z["since"]["ic"]), z["since"]["t"]))
    sales, buys, metal = L
    ind = [str(x) for x in b["inds"]]
    m = metal.sum(1)
    r.log("metal bill, cents per dollar made: " + ", ".join("%s %.0f" % (ind[j], 100 * m[j]) for j in sorted(range(len(ind)), key=lambda j: -m[j])[:25]))
    for n in ("Steel", "Copper", "Semiconductors", "Railroads", "Trucking", "Electrical Equipment & Parts"):
        j = ind.index(n)
        o = sorted(range(len(ind)), key=lambda k: -sales[j, k])[:5]
        r.log("%s sells to %s (known %.0f%%)" % (n, ", ".join("%s %.0f%%" % (ind[k], 100 * sales[j, k]) for k in o), 100 * sales[j].sum()))
