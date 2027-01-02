"""ops 18605 - read-only: the data service answers with the new FMP key (questions it has no saved answer for), and the app's charts, search and watchlist prices load on a
desktop and a phone screen (the check of ops 17250).  Public: names and counts only."""
from pathlib import Path
import importlib.util
import json
import random
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    from ops_report import report
    import jh_pass
    bad = 0
    with report("ops_18605_fmp_in_the_app") as r:
        r.heading("ops 18605 - the data service on the new FMP key")
        base = "https://justhodl-data-proxy.raafouis.workers.dev"
        for path in ("/fmp?ep=shares-float&symbol=%s" % random.choice(["KMT", "CROX", "DECK", "WSM", "FIZZ"]), "/fmp?ep=income-statement&symbol=%s&period=annual&limit=%d" % (random.choice(["KMT", "CROX", "DECK", "WSM"]), random.choice([2, 3, 4])),
                     "/quote?ids=AMEX:SPY,NASDAQ:NVDA,NYSE:KMT"):
            try:
                q = urllib.request.Request(base + path, headers={"User-Agent": "justhodl-ops", **jh_pass.headers(base + path)})
                with urllib.request.urlopen(q, timeout=60) as f:
                    d = json.loads(f.read())
                n = len(d) if isinstance(d, (list, dict)) else 0
                ok = bool(n) and "error" not in (d if isinstance(d, dict) else {})
                what = "%s things, %s" % (n, sorted(d[0])[:4] if isinstance(d, list) and d and isinstance(d[0], dict) else sorted(d)[:4] if isinstance(d, dict) else "")
            except urllib.error.HTTPError as e:
                ok, what = False, "HTTP %d" % e.code
            bad += not ok
            (r.ok if ok else r.fail)("%s: %s" % (path.split("&limit")[0], what))
    spec = importlib.util.spec_from_file_location("ops_17250", next((ROOT / "aws/ops").glob("*/ops_17250_*.py")))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return 1 if m.main() or bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
