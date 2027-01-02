#!/usr/bin/env python3
"""Option chain lane for justhodl-gamma-vol: fetches the Yahoo option chains from a GitHub runner (where Yahoo's
session answers) into the engine's private bank gamma-vol-bank/chains/<day>/<key>.json.gz, then can run the engine.

The engine tries Yahoo itself first and reads this bank when Yahoo refuses AWS. Same code as the engine (imported from
its source), same honest user agent. Prints counts only.

  python3 scripts/gamma_vol_chain_lane.py [--invoke] [--doc]
"""
import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-gamma-vol" / "source"))
import lambda_function as L  # noqa: E402

FN = "justhodl-gamma-vol"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--invoke", action="store_true", help="run the engine once after the bank is filled")
    ap.add_argument("--doc", action="store_true", help="print a summary of the documents the engine wrote")
    ap.add_argument("--bank-only", action="store_true", help="with --invoke: make the engine skip its own Yahoo fetch")
    a = ap.parse_args()
    now = datetime.now(timezone.utc)
    day, now_ts = now.date().isoformat(), int(now.timestamp())
    yh = L.Yahoo(print)
    if not yh.start():
        print("yahoo session failed on the runner")
        return 1
    print("yahoo session ok")

    def one(row):
        key, sym = row[0], row[2]
        try:
            ch = yh.chain(sym, now_ts)
            if not ch["expiries"]:
                return key, "empty"
            L.bank_put(day, key, ch)
            rows = [c for _, r in ch["expiries"] for c in r if c["oi"] > 0]
            live = sum(1 for c in rows if c["bid"] > 0)
            last = sum(1 for c in rows if c["last"] > 0)
            return key, "%d expiries, %d contracts, spot %s, with open interest %d (bid %d%%, last trade %d%%)" % (
                len(ch["expiries"]), sum(len(r) for _, r in ch["expiries"]), ch.get("spot"), len(rows),
                100 * live // max(len(rows), 1), 100 * last // max(len(rows), 1))
        except Exception as e:  # noqa: BLE001
            return key, "error %s" % str(e)[:80]

    ok = 0
    with ThreadPoolExecutor(4) as ex:
        for key, msg in ex.map(one, L.UNDERLYINGS):
            ok += msg[0].isdigit()
            print("%-6s %s" % (key, msg))
    print("banked %d of %d chains for %s" % (ok, len(L.UNDERLYINGS), day))
    if a.invoke and ok:
        import boto3
        from botocore.config import Config
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
        t = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"chains_from_bank": True} if a.bank_only else {}).encode())
        body = json.loads(resp["Payload"].read())
        print("engine %.0f s, error %s, status %s, %s markets, sources %s" % (time.time() - t, resp.get("FunctionError"), body.get("status"),
                                                                              body.get("underlyings"), json.dumps(body.get("sources"))[:400]))
        print("errors %s" % json.dumps(body.get("errors"))[:600])
    if a.doc:
        g = L.get_json(L.GAMMA_DOC) or {}
        for u in g.get("underlyings") or []:
            gx = u.get("gex") or {}
            print("%-6s spot %-9s net %-10s flip %-9s call wall %-8s put wall %-8s %s atm30 %s rv21 %s" % (
                u["key"], u.get("spot"), gx.get("net") and round(gx["net"] / 1e9, 2), gx.get("flip") and round(gx["flip"], 1),
                gx.get("call_wall"), gx.get("put_wall"), gx.get("regime"), (u.get("surface") or {}).get("atm30"), u.get("rv21"))
                  + " contracts %s live quotes %s%%" % (u.get("contracts"), u.get("live_quotes_pct")))
    return 0 if ok >= len(L.UNDERLYINGS) // 2 else 1


if __name__ == "__main__":
    sys.exit(main())
