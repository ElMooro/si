#!/usr/bin/env python3
"""ops 19722 - industry booms and busts (Khalid, Dec 30 2026 20:27 UTC): every US industry month by month since 1998, companies that no longer
trade included, with what those companies reported at the time.  Reads the private bank, writes boom-signs-bank/v1/panel.npz (private).
The report holds counts and industry averages only."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19722_boom_signs_panel") as r:
    import subprocess
    try:
        import numpy as np
    except ImportError:
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "numpy"], check=True)
        import numpy as np
    import panel
    r.heading("Every industry, month by month")
    b = panel.main(log=r.log)
    n = b["firms"]
    r.log("industries with 4 or more companies: %s" % ", ".join("%s %d" % (str(b["months"][i]), int((n[i] >= 4).sum())) for i in range(1, len(n), 24)))
    sp = b["sp"]
    for a in (36, 60, 120):
        c = np.nanprod(1 + np.nan_to_num(b["ret"][-a:]), 0) ** (12 / a) - 1
        o = np.argsort(-c)
        r.log("last %d months, S&P 500 %.1f%% a year; best: %s; worst: %s" % (a, 100 * (np.prod(1 + sp[-a:]) ** (12 / a) - 1),
              ", ".join("%s %.0f%%" % (b["inds"][k], 100 * c[k]) for k in o[:6]), ", ".join("%s %.0f%%" % (b["inds"][k], 100 * c[k]) for k in o[-6:])))
    for k in ("sales_yoy", "inv_yoy", "capex_yoy", "assets_yoy", "gross_margin_chg", "shares_mid", "breadth_faster", "sales_yield"):
        v = b[k]
        r.log("%s: %d readings, latest middle %.3f, tenth %.3f, ninetieth %.3f" % (k, int(np.isfinite(v).sum()), *np.nanpercentile(v[-2], [50, 10, 90])))
    r.log("all %d industries: %s" % (len(b["inds"]), "; ".join("%s %d" % (x, int(y)) for x, y in zip(b["inds"], n[-1]))))
