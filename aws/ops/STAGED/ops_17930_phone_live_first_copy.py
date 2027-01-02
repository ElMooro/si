#!/usr/bin/env python3
"""ops 17930 - first copy of the phone app's file of the running session (data/moves/live.json), worked out by justhodl-market-map's own
code on the runner before the engine's next run, and a rehearsal: the last session taken as if it were still trading must give the same
day's changes as its closes. Counts only in the log. With --look nothing is written."""
import gzip
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-market-map" / "source")]


def main():
    import boto3
    import phone_live as P
    import split_heal
    s3 = boto3.client("s3", region_name="us-east-1")
    up = P._get(s3, "data/_upside/state.json.gz")
    rings, usual, as_of, today = up["rings"], up["dv"], up["last_date"], P._get(s3, P.TODAY_KEY)
    members = [t["t"] for t in P._get(s3, "data/market-map.json")["tiles"]]
    rec = split_heal.load_recorded(s3, P.BUCKET)
    print("not common stock", len(up.get("etf") or []), "; rings", len(rings), "to", as_of, "; today bar", today.get("session"), today.get("as_of"), len(today.get("rows") or {}), "; members", len(members))
    for t in members:
        if t not in rings:
            print("member without a ring:", t)
    e = P._get(s3, P.ETFS_KEY)
    funds = {r[e["columns"].index("t")] for r in e["rows"]}
    print("funds", len(funds), "with a ring", sum(t in rings for t in funds))
    if today.get("session") == as_of:                                   # the last session, as if it were noon of it
        cut = {t: r[:-1] for t, r in rings.items() if len(r) > 3}
        y, m, d = map(int, as_of.split("-"))
        live = P.compute(cut, usual, "2000-01-01", today, members, funds, rec, datetime(y, m, d, 17, 0, tzinfo=timezone.utc), set(up.get("etf") or ()))
        shut = P.compute(rings, usual, as_of, today, members, funds, rec, None, set(up.get("etf") or ()))
        both = [(live["stocks"][t], shut["stocks"][t]) for t in live["stocks"] if t in shut["stocks"]]
        print("rehearsal live", live["live"], "stocks", len(live["stocks"]), len(shut["stocks"]), "within 0.05:", sum(abs(a - b) <= 0.05 for a, b in both), "worst", max(abs(a - b) for a, b in both), "funds", len(live["funds"]), len(shut["funds"]), live["wide"], shut["wide"])
        for k in ("up", "down", "most", "odd"):
            print(k, len(live[k]), len(shut[k]), "same names", len({x[0] for x in live[k]} & {x[0] for x in shut[k]}))
    t0 = time.time()
    if "--look" not in sys.argv:
        print(P.build(s3, rings, usual, as_of, members, rec, up.get("etf")), round(time.time() - t0, 1), "s")
        d = P._get(s3, P.OUT_KEY)
        print("size", len(json.dumps(d, separators=(",", ":"))), "packed", len(gzip.compress(json.dumps(d).encode())), "without a name", [x[0] for k in ("up", "down", "most", "odd") for x in d[k] if not x[1]], "more", len(d["more"]), [x for x in sorted(d["more"]) if not x.endswith("-USD")])
        print("up", [x[0] for x in d["up"]], "down", [x[0] for x in d["down"]])
        for k in ("sectors", "themes", "assets"):
            m = P._get(s3, "data/moves/maps.json")["maps"][k]
            print(k, m["d"], "without a live figure:", [r[0] for r in m["t"] if r[0] not in d["funds"] and r[0] not in d["more"]])


if __name__ == "__main__":
    main()
