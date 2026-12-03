#!/usr/bin/env python3
"""ops 7189 - READ-ONLY sizing of three lanes that still need Massive after the rewire, from their own documents:
    1. the price engine (data/tradingview.json): how many rows are resolved through Polygon, and which
    2. the prospective evaluator (data/prospective-outcomes.json): how many marks rest on a Polygon original
    3. the buy desk (data/katlin.json): its shortlist (the names that get 4-hour bars), by tier and asset class,
       how much of it carries over from the day before, and its coin bars against the coins the warehouse keeps
Nothing is written; no provider is asked; no function is invoked.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7189_three_leftover_lanes_sizing"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(key, version=None):
        kw = dict(Bucket=BUCKET, Key=key)
        if version:
            kw["VersionId"] = version
        raw = s3.get_object(**kw)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731
        r.heading("7189 - three lanes that still need Massive: how large is each (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))

        r.section("1. the price engine, data/tradingview.json")
        try:
            tv = doc("data/tradingview.json")
            rows = []

            def walk(x):
                if isinstance(x, dict):
                    if "source" in x and ("value" in x or "status" in x):
                        rows.append(x)
                    for v in x.values():
                        walk(v)
                elif isinstance(x, list):
                    for v in x:
                        walk(v)
            walk(tv)
            by = {}
            for x in rows:
                k = str(x.get("source") or "none").split(":")[0]
                by[k] = by.get(k, 0) + 1
            say("generated %s; rows with a source: %d; by source: %s" % (tv.get("generated_at") or tv.get("generated"), len(rows), dict(sorted(by.items(), key=lambda kv: -kv[1]))))
            st = {}
            for x in rows:
                st[str(x.get("status"))] = st.get(str(x.get("status")), 0) + 1
            say("by status: %s" % st)
            poly = [x for x in rows if str(x.get("source", "")).startswith("polygon")]
            say("resolved through Polygon (%d): %s" % (len(poly), sorted({str(x.get("source")) for x in poly})[:60]))
        except Exception as e:                      # noqa: BLE001
            say("could not be read: %s" % type(e).__name__)

        r.section("2. the prospective evaluator, data/prospective-outcomes.json")
        try:
            po = doc("data/prospective-outcomes.json")
            txt = json.dumps(po)
            say("top fields: %s; size %d bytes; generated %s" % (sorted(po.keys())[:16] if isinstance(po, dict) else type(po).__name__, len(txt), po.get("generated_at") if isinstance(po, dict) else "-"))
            say("references to retained originals: polygon %d, warehouse %d; distinct polygon originals %d" % (
                txt.count("data/evidence/polygon/"), txt.count("data/evidence/warehouse/"), len(set(re.findall(r"data/evidence/polygon/[0-9a-f]{64}/[0-9a-f]{64}", txt)))))
            for k in ("quality", "summary", "counts", "coverage", "status"):
                if isinstance(po, dict) and k in po:
                    say("%s: %s" % (k, json.dumps(po[k])[:500]))
        except Exception as e:                      # noqa: BLE001
            say("could not be read: %s" % type(e).__name__)

        r.section("3. the buy desk, data/katlin.json")
        try:
            vs = sorted([v for v in s3.list_object_versions(Bucket=BUCKET, Prefix="data/katlin.json", MaxKeys=30).get("Versions", []) if v["Key"] == "data/katlin.json"], key=lambda v: v["LastModified"], reverse=True)
            say("versions kept: %d; newest written %s" % (len(vs), [v["LastModified"].strftime("%m-%d %H:%M") for v in vs[:4]]))
            k = doc("data/katlin.json")
            say("top fields: %s" % sorted(k.keys())[:40])
            rows = next((k[f] for f in ("rows", "board", "names", "candidates", "table") if isinstance(k.get(f), list) and k[f]), [])
            say("rows %d; a row's fields: %s" % (len(rows), sorted(rows[0].keys())[:50] if rows else "-"))

            def short(d):
                rs = next((d[f] for f in ("rows", "board", "names", "candidates", "table") if isinstance(d.get(f), list) and d[f]), [])
                return [x for x in rs if isinstance(x, dict) and x.get("sniper")]
            now_s = short(k)
            tiers, classes, states = {}, {}, {}
            for x in now_s:
                tiers[str(x.get("tier"))] = tiers.get(str(x.get("tier")), 0) + 1
                classes[str(x.get("asset_class"))] = classes.get(str(x.get("asset_class")), 0) + 1
                states[str((x.get("sniper") or {}).get("state"))] = states.get(str((x.get("sniper") or {}).get("state")), 0) + 1
            say("names carrying a 4-hour read today: %d; by tier %s; by asset class %s; by state %s" % (len(now_s), tiers, classes, states))
            alltiers = {}
            for x in rows:
                if isinstance(x, dict):
                    alltiers[str(x.get("tier"))] = alltiers.get(str(x.get("tier")), 0) + 1
            say("every row by tier: %s" % alltiers)
            if len(vs) > 1:
                names_now = {x.get("ticker") for x in now_s}
                for v in vs[1:4]:
                    try:
                        prev = doc("data/katlin.json", v["VersionId"])
                        prs = next((prev[f] for f in ("rows", "board", "names", "candidates", "table") if isinstance(prev.get(f), list) and prev[f]), [])
                        prev_short = {x.get("ticker") for x in prs if isinstance(x, dict) and x.get("sniper")}
                        prev_tier = {x.get("ticker") for x in prs if isinstance(x, dict) and x.get("tier") in ("KATLIN_PRIME", "READY", "BASING")}
                        say("against the document of %s: %d of today's %d were on its 4-hour list, %d were in its three tiers (that list held %d, the tiers %d)" % (
                            v["LastModified"].strftime("%m-%d %H:%M"), len(names_now & prev_short), len(names_now), len(names_now & prev_tier), len(prev_short), len(prev_tier)))
                    except Exception as e:          # noqa: BLE001
                        say("an older version could not be read: %s" % type(e).__name__)
            for f in ("degraded", "DEGRADED", "notes", "quality"):
                if f in k:
                    say("%s: %s" % (f, json.dumps(k[f])[:500]))
        except Exception as e:                      # noqa: BLE001
            say("could not be read: %s %s" % (type(e).__name__, e))
        try:
            mine = set()
            token = None
            while True:
                kw = dict(Bucket=BUCKET, Prefix="data/warm/katlin/crypto-bars/")
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                mine |= {o["Key"].split("/")[-1].replace(".json.gz", "") for o in page.get("Contents", [])}
                token = page.get("NextContinuationToken")
                if not token:
                    break
            kept = set()
            token = None
            while True:
                kw = dict(Bucket=BUCKET, Prefix="data/warm/exchange-bars/")
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                kept |= {o["Key"].split("/")[-1].replace(".json.gz", "") for o in page.get("Contents", [])}
                token = page.get("NextContinuationToken")
                if not token:
                    break
            coins = {x[2:-3] for x in kept if x.startswith("X:") and x.endswith("USD")} | {x[:-3] for x in kept if x.endswith("USD") and not x.startswith(("X:", "C:"))}
            say("the buy desk banks daily bars for %d coins; the warehouse's exchange-bars folder keeps %d documents (%d coins by name); the buy desk's coins it keeps: %d; not kept: %s" % (
                len(mine), len(kept), len(coins), len(mine & coins), sorted(mine - coins)[:40]))
            say("a few of the folder's names: %s" % sorted(kept)[:8])
        except Exception as e:                      # noqa: BLE001
            say("the coin folders could not be listed: %s" % type(e).__name__)
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
