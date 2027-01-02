"""ops 10502 - Beta vs leaders per market (Khalid, 2026-12-22): fill the engine's private price bank and build every group.

Runs justhodl-beta-leaders 2.0.0's own code on the runner (no 15-minute Lambda limit for the first fill):
  1. the US market reading as before (data/beta-leaders.json, data/beta-leaders/series.json: same numbers as Dec 18),
  2. FMP lists, profiles and daily bars of every S&P 500 member since 1994 plus today's larger chip / bank / biotech /
     energy / gold / silver / small companies into beta-leaders-bank/v2/ (private), Coin Metrics prices from the bucket,
     ICE BofA total return from FRED,
  3. every group's file data/beta-leaders/g/<group>.json and the index data/beta-leaders/groups.json.
The live chart pane (jh-chart-betalead.js 1.0.0) still reads series.json, so nothing on the page changes yet.
Prints each group's leaders and betas today, its reading, its record before and after the split year and its edge.
"""
from pathlib import Path
import importlib.util
import json
import os
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-beta-leaders" / "source"))
from ops_report import report  # noqa: E402

NAME = "ops_10502_beta_groups_fill_and_build"
os.environ.setdefault("S3_BUCKET", "justhodl-dashboard-live")

with report(NAME) as r:
    import boto3
    spec = importlib.util.spec_from_file_location("bl_lambda", str(ROOT / "aws/lambdas/justhodl-beta-leaders/source/lambda_function.py"))
    LF = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(LF)
    s3 = boto3.client("s3", region_name="us-east-1")
    old = json.loads(s3.get_object(Bucket=LF.BUCKET, Key=LF.DOC)["Body"].read())

    r.section("1. run (fill + build)")
    t0 = time.time()
    try:
        out = LF.run({"budget": 2700, "workers": 16})
    except Exception as e:  # noqa: BLE001
        import traceback
        r.fail("run failed: %s\n%s" % (e, traceback.format_exc()[-3000:]))
        raise
    r.kv(seconds=round(time.time() - t0, 1), as_of=out.get("as_of"), us_reading=json.dumps(out.get("reading"))[:600])
    for n in out.get("group_notes") or []:
        r.kv(note=n)
    r.kv(us_record_before=json.dumps(old.get("record", {}).get("test", {}).get("signal", {}).get("h63")),
         us_signals_before=len(old.get("events") or []))

    r.section("2. groups")
    idx = json.loads(s3.get_object(Bucket=LF.BUCKET, Key=LF.GROUPS_DOC)["Body"].read())
    r.kv(groups=len(idx["groups"]), map_size=len(idx.get("map") or {}), coins=len(idx.get("coins") or []))
    for g in idx["groups"]:
        rd, rec, m = g.get("reading") or {}, g.get("record") or {}, g.get("members_now") or {}
        tr, te = rec.get("train") or {}, rec.get("test") or {}
        r.kv(**{g["id"]: "%s | from %s | %s | edge %s | leaders %s | betas %s | train n=%s %s%% (%s%% up) vs %s%% (%s%%) | "
                         "test n=%s %s%% (%s%% up) vs %s%% (%s%%) | dips %s vs %s | today-only beta slots %s%% | %ss" % (
                             g["name"], g.get("from"), json.dumps({k: rd.get(k) for k in ("date", "pct", "gap_pts", "leaders_move", "betas_move", "sideways_band", "leaders", "signal", "last_signal")}),
                             g.get("edge"), [x[0] for x in m.get("leaders") or []][:6], [x[0] for x in m.get("betas") or []][:12],
                             tr.get("n"), tr.get("sig63"), tr.get("up63"), tr.get("base63"), tr.get("baseup63"),
                             te.get("n"), te.get("sig63"), te.get("up63"), te.get("base63"), te.get("baseup63"),
                             te.get("dip"), te.get("basedip"), g.get("beta_slots_today_only_pct"), g.get("seconds"))})
    for sym in ["NVDA", "AMD", "JPM", "KRE", "XBI", "GLD", "NEM", "SLV", "IWM", "EEM", "HYG", "AAPL", "XOM", "SPY", "MSFT"]:
        r.kv(**{"map_" + sym: idx["map"].get(sym)})
    for gid in ("crypto", "semis", "gold", "us"):
        try:
            g = json.loads(s3.get_object(Bucket=LF.BUCKET, Key=LF.GROUP_DOC % gid)["Body"].read())
            r.kv(**{gid + "_file": "%d days %s..%s, %d signals, %d months of members; last months %s" % (
                len(g["d"]), g["d"][0], g["d"][-1], len(g.get("signals") or []), len(g.get("members") or []),
                json.dumps((g.get("members") or [])[-2:])[:700])})
            r.kv(**{gid + "_signals": json.dumps((g.get("signals") or [])[-15:])})
        except Exception as e:  # noqa: BLE001
            r.fail("%s file: %s" % (gid, e))
