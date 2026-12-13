"""ops 7734 - bank the 58 blank watchlist ids the symdir free lanes serve, then read them as the chart does.

Khalid 2026-12-13 20:50 UTC: "Anything free source or source thats already in my system that would feel any gap ...
automatically fill it up".  symdir free_lanes (commit 0af600be): 11 whole-US breadth lines from data/market-internals.json,
10 FINRA:<SYM>_SHORT_VOLUME ids from FINRA's public CNMS daily files, 37 GLASSNODE/INTOTHEBLOCK measures from Coin
Metrics' free community API.  Steps:
  1. wait until justhodl-symdir answers USI:ADVN.US from the breadth lane (the free-lanes build is live);
  2. invoke {"mode": "fmp-warm", "ids": [id], "nocache": true} once per id, 6 at a time;
  3. read every id back through the public data proxy /series the way the chart accepts it.
Writes only symdir's own banks (data/warm/free-lanes/) and its series cache.
"""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def chart_accepts(sid):
    try:
        req = urllib.request.Request(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""),
                                     headers={"User-Agent": "Mozilla/5.0 (JustHodl ops check)"})
        with urllib.request.urlopen(req, timeout=90) as h:
            d = json.loads(h.read())
    except Exception as e:  # noqa: BLE001
        return False, "fetch %s" % type(e).__name__
    rows = d.get("ohlc") or []
    if d.get("id") != sid:
        return False, "id %s" % d.get("id")
    if d.get("via") or d.get("routing_evidence"):
        return False, "via"
    if len(rows) < 8:
        return False, "rows %d" % len(rows)
    return True, "%d rows %s..%s last %s (%s)" % (len(rows), rows[0][0], rows[-1][0], rows[-1][4], (d.get("source") or "")[:50])


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    import free_lanes
    with report("ops_7734_free_lanes_warm") as r:
        lam = boto3.client("lambda", region_name="us-east-1",
                           config=Config(read_timeout=900, connect_timeout=20, retries={"max_attempts": 0}))

        def warm(ids):
            res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                             Payload=json.dumps({"mode": "fmp-warm", "ids": ids, "nocache": True, "budget_s": 780}).encode())
            return json.loads(res["Payload"].read() or b"{}")
        live = False
        for _ in range(45):
            try:
                v = (warm(["USI:ADVN.US"]).get("results") or {}).get("USI:ADVN.US", "")
                if "market-internals" in v:
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(40)
        r.kv(free_lanes_live=live)
        if not live:
            r.fail("justhodl-symdir does not run the free-lanes build yet; nothing warmed")
            sys.exit(1)
        blank = json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7731_blank_ids.json").read_text())
        ids = [i for i in blank if free_lanes.handles(i)]
        from concurrent.futures import ThreadPoolExecutor
        res = {}
        with ThreadPoolExecutor(max_workers=6) as ex:          # one id per invoke: 8 series paths at once ran 6 GB out of memory
            for part in ex.map(lambda i: (warm([i]).get("results") or {i: "error: no result"}), ids):
                res.update(part)
        filled = [i for i, v in res.items() if str(v).startswith("bars:")]
        r.kv(free_lane_ids=len(ids), filled=len(filled))
        r.section("Warm results")
        r.log("\n".join("%s %s" % (i, res.get(i)) for i in ids))
        ok, lines = 0, []
        for sid in ids:
            a, why = chart_accepts(sid)
            ok += a
            lines.append("%s %s %s" % ("OK " if a else "NO ", sid, why))
        r.kv(chart_accepts=ok)
        r.section("Proxy /series as the chart reads it")
        r.log("\n".join(lines))
        if ok:
            r.ok("free lanes fill %d of %d blank ids; %d pass the chart's check" % (len(filled), len(ids), ok))
        else:
            r.warn("no free-lane id passed the chart's check")
    sys.exit(0)


if __name__ == "__main__":
    main()
