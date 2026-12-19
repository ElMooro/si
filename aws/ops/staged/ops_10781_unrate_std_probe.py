"""ops 10781 - read only: does the standard name UNRATE (now an Economy row in Ctrl+K) chart the unemployment rate?

The app reads FRED WALCL through the data proxy's /series route (symdir). Build 200 (Dec 18 09:56 UTC) showed every
other plumbing row (SOFR, banks' Fed borrowing) but no Fed balance sheet. This op asks the proxy for WALCL and the
series beside it and reports how many points came back, the first and last points and the gaps the app's rule needs
(60+ weekly points, a value a year, a quarter and half a year back). It changes nothing. Desktop thread claims ops
10780-10799; 10780 and 10781 used.
"""
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10781_unrate_std_probe"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
IDS = ["UNRATE", "fred:UNRATE"]


def main():
    import requests
    with report(NAME) as r:
        r.heading("Proxy /series answers")
        for sid in IDS:
            t0 = time.time()
            try:
                res = requests.get(f"{PROXY}/series", params={"id": sid}, timeout=60)
                took = round(time.time() - t0, 1)
                try:
                    d = res.json()
                except ValueError:
                    r.warn(f"{sid}: HTTP {res.status_code} in {took}s, not JSON: {res.text[:200]!r}")
                    continue
                obs = d.get("obs") if isinstance(d, dict) else None
                good = [o for o in (obs or []) if isinstance(o, list) and len(o) > 1 and o[1] is not None]
                r.kv(series=sid, http=res.status_code, seconds=took, points=len(obs or []), usable=len(good),
                     first=str(good[0]) if good else None, last=str(good[-3:]) if good else None,
                     keys=",".join(sorted(d.keys()))[:200] if isinstance(d, dict) else type(d).__name__,
                     error=str(d.get("error"))[:200] if isinstance(d, dict) and d.get("error") else None)
            except Exception as e:  # noqa: BLE001
                r.warn(f"{sid}: {type(e).__name__}: {str(e)[:200]}")
        r.ok("probe done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
