#!/usr/bin/env python3
"""ops 19730 - industry booms and busts (Khalid, Dec 30 2026): what the first daily run wrote, to check it by eye before the page goes up.  Read only."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402
import store as S  # noqa: E402

with report("ops_19730_boom_signs_read") as r:
    d, k = S.doc("data/boom-signs.json"), S.doc("data/boom-signs/record.json")
    r.heading("Tests")
    for s in k["signs"]:
        r.log(" ".join(str(s[x]) for x in ("k", "used", "dir", "then", "since", "boom", "bust", "ahead", "v")))
    r.log(json.dumps({x: k[x] for x in k if x not in ("signs", "own", "stocks", "metals")}))
    for a in ("own", "stocks"):
        for e, v in k[a].items():
            r.log(a + " " + e + " " + json.dumps(v))
    for m in k["metals"]:
        r.log(json.dumps(m))
    r.heading("Today")
    r.log(json.dumps(d["sp"]) + " as of " + d["as_of"])
    for x in d["industries"]:
        r.log("%d %s was %s fam %s r %s etf %s k%d | %s" % (x["s"], x["n"], x["was"], list(x["fam"].values()), list(x["r"].values()), x["etf"], x["k"], " ".join(q["t"] for q in x["stocks"][:5])))
    for x in d["metals"]:
        r.log(json.dumps(x))
    for x in d["series"]:
        r.log(json.dumps(x))
    r.log("why, first and last: " + json.dumps(d["industries"][0]["why"]) + json.dumps(d["industries"][-1]["why"]))
    r.log("best " + json.dumps([(x["t"], x["i"], x["o"]) for x in d["stocks"]["best"]]))
    r.log("worst " + json.dumps([(x["t"], x["i"], x["o"]) for x in d["stocks"]["worst"]]))
