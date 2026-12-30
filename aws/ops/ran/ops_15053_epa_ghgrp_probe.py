"""Read-only probe for build 13 (company emissions): EPA Envirofacts GHGRP tables (facility list with parent companies, emissions
by facility and year), from a runner. Writes nothing."""
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://data.epa.gov/efservice/"


def get(path, n=8_000_000):
    req = urllib.request.Request(BASE + path, headers={"User-Agent": "JustHodl Research"})
    with urllib.request.urlopen(req, timeout=90) as r:
        return r.status, r.read(n)


with report("ops_15053_epa_ghgrp_probe") as r:
    good = 0
    for path in ("pub_dim_facility/year/=/2023/rows/0:3/JSON", "pub_dim_facility/year/=/2023/count/JSON",
                 "pub_facts_sector_ghg_emission/year/=/2023/rows/0:3/JSON", "pub_facts_sector_ghg_emission/year/=/2023/count/JSON",
                 "pub_facts_subp_ghg_emission/year/=/2023/rows/0:3/JSON", "pub_dim_sector/rows/0:40/JSON",
                 "pub_dim_facility/year/=/2010/count/JSON", "pub_dim_facility/year/=/2024/count/JSON"):
        try:
            st, b = get(path)
            t = b.decode("utf-8", "replace")
            r.log("%s -> %s, %d bytes: %s" % (path, st, len(b), t[:1500]))
            good += 1
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (path, str(e)[:160]))
    if not good:
        r.fail("EPA answered nothing")
        sys.exit(1)
    r.ok("probe done")
