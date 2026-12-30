"""Read only: data rows of the MOF intervention CSV (first rows, 2011, 2022, 2024 and the newest)."""
from pathlib import Path
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15107_mof_rows") as r:
    u = "https://www.mof.go.jp/english/policy/international_policy/reference/feio/foreign_exchange_intervention_operations.csv"
    b = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (research)"}), timeout=40).read()
    lines = b.decode("cp932", "replace").splitlines()
    data = [ln for ln in lines if any(y in ln for y in (",1991,", ",2011,", ",2022,", ",2024,", ",2026,", ",2025,"))]
    for ln in lines[14:30] + ["-- picked --"] + data[:12] + data[-20:]:
        r.log("  " + ln[:260])
    r.ok("rows read")
