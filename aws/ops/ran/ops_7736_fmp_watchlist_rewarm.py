"""ops 7736 - rerun of ops 7733 with one id per symdir invoke (7733's 200-id batches ran the 6 GB function out of memory).

Bank the blank watchlist ids FMP carries (symdir 1.9.1 FMP lane), then check them through the proxy.

Khalid 2026-12-13 20:47 UTC "Yes, do it" (wire the FMP plan he already pays for into the watchlist for non-US
listings, world indexes and currency crosses).  Steps:
  1. wait until justhodl-symdir runs the FMP lane build (config description names it);
  2. ids from the ops 7641 census blanks (aws/ops/STAGED/ops_7731_blank_ids.json) that fmp_lane maps AND FMP's
     batch quote knows;
  3. invoke justhodl-symdir {"mode": "fmp-warm", "ids": [id], "nocache": true} once per id, 8 at a time;
  4. read a sample back through the public data proxy /series exactly as the chart does (id echoed, no "via",
     daily, >= 8 OHLC rows) and /quote.
Writes only the symdir bank (data/warm/fmp-tv/) and its normal series cache.  The FMP key is never printed.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import collections
import json
import os
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def get_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops check)"})
    with urllib.request.urlopen(req, timeout=60) as h:
        return json.loads(h.read().decode("utf-8", "replace"))


def chart_accepts(sid):
    try:
        d = get_json(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""))
    except Exception as e:  # noqa: BLE001
        return False, "fetch %s" % type(e).__name__
    rows = d.get("ohlc") or []
    if d.get("id") != sid:
        return False, "id %s" % d.get("id")
    if d.get("via") or d.get("routing_evidence"):
        return False, "via"
    if len(rows) < 8:
        return False, "rows %d" % len(rows)
    return True, "%d rows to %s" % (len(rows), rows[-1][0])


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    with report("ops_7736_fmp_watchlist_rewarm") as r:
        lam = boto3.client("lambda", region_name="us-east-1",
                           config=Config(read_timeout=900, connect_timeout=20, retries={"max_attempts": 0}))
        deployed = False
        for _ in range(40):
            desc = lam.get_function_configuration(FunctionName="justhodl-symdir").get("Description") or ""
            if "FMP lane" in desc:
                deployed = True
                break
            time.sleep(30)
        r.kv(symdir_fmp_lane_deployed=deployed)
        if not deployed:
            r.fail("justhodl-symdir does not run the FMP lane build yet; nothing warmed")
            sys.exit(1)
        time.sleep(20)
        env = lam.get_function_configuration(FunctionName="justhodl-confluence-meta")["Environment"]["Variables"]
        os.environ["FMP_KEY"] = env.get("FMP_KEY") or env.get("FMP_API_KEY") or ""
        if not os.environ["FMP_KEY"]:
            r.fail("no FMP key in justhodl-confluence-meta")
            sys.exit(1)
        import fmp_lane
        ids = json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7731_blank_ids.json").read_text())
        appl = {i: fmp_lane.candidates(i) for i in ids}
        appl = {i: c for i, c in appl.items() if c}
        known = fmp_lane.batch_quote(sorted({s for c in appl.values() for s in c}))
        covered = [i for i, c in appl.items() if any(s.upper() in known for s in c)]
        r.kv(blank=len(ids), lane_applies=len(appl), fmp_knows_ids=len(covered))

        batches = [[i] for i in covered]

        def run(b):
            try:
                res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                                 Payload=json.dumps({"mode": "fmp-warm", "ids": b, "nocache": True, "budget_s": 120}).encode())
                out = json.loads(res["Payload"].read() or b"{}")
                return out.get("results") or {i: "error: %s" % str(out)[:80] for i in b}
            except Exception as e:  # noqa: BLE001
                return {i: "error: invoke %s" % type(e).__name__ for i in b}
        results = {}
        with ThreadPoolExecutor(max_workers=8) as ex:
            for part in ex.map(run, batches):
                results.update(part)
        filled = [i for i, v in results.items() if str(v).startswith("bars:")]
        r.kv(warmed=len(results), filled=len(filled), empty=sum(1 for v in results.values() if v == "empty"),
             errors=sum(1 for v in results.values() if str(v).startswith("error")))
        byex = collections.Counter(i.split(":")[0] for i in filled)
        tot = collections.Counter(i.split(":")[0] for i in covered)
        r.section("Filled by exchange (filled / FMP knows)")
        r.log("\n".join("%s %d/%d" % (k, byex[k], tot[k]) for k, _ in tot.most_common()))
        r.section("Errors and empties (first 40)")
        r.log("\n".join("%s %s" % (i, v) for i, v in list((i, v) for i, v in results.items() if not str(v).startswith("bars:"))[:40]))

        sample = filled[::max(1, len(filled) // 60)][:60]
        ok = 0
        lines = []
        for sid in sample:
            a, why = chart_accepts(sid)
            ok += a
            lines.append("%s %s %s" % ("OK " if a else "NO ", sid, why))
        r.kv(chart_sample=len(sample), chart_accepts=ok)
        r.section("Proxy /series as the chart reads it")
        r.log("\n".join(lines))
        try:
            q = get_json(PROXY + "/quote?ids=" + urllib.parse.quote(",".join(sample[:20]), safe=","))
            qs = q.get("quotes", q) if isinstance(q, dict) else {}
            priced = sum(1 for v in qs.values() if isinstance(v, dict) and v.get("ok") and v.get("last") is not None)
            r.kv(quote_sample=min(20, len(sample)), quote_priced=priced)
        except Exception as e:  # noqa: BLE001
            r.warn("quote read failed: %s" % type(e).__name__)
        r.section("Filled ids")
        r.log(" ".join(sorted(filled)))
        if ok:
            r.ok("FMP lane fills %d blank watchlist ids; %d of %d sampled pass the chart's check" % (len(filled), ok, len(sample)))
        else:
            r.warn("no sampled id passed the chart's check yet (edge cache may hold old answers for 15 minutes)")
    sys.exit(0)


if __name__ == "__main__":
    main()
