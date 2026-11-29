#!/usr/bin/env python3
"""ops 7044 - READ-ONLY: what the warehouse holds about a dollar shortage, country by country.

Khalid, 2026-11-29 10:29 ET: "map should show dollar shortage and also all the different dollar index and data in fred
should show up on the map".  Reads the CISS engine's dollar-shortage document (shape only), and looks for anything kept
per country: the Federal Reserve's swap-line operations by central bank (NY Fed), Treasury holdings by country (TIC).
Nothing is written.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7044_dollar_map_shortage_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=1500):
            r.log(clean(text)[:limit])

        def listing(prefix, delimiter=None, limit=4000):
            out, folders = [], []
            kw = {"Bucket": LIVE, "Prefix": prefix}
            if delimiter:
                kw["Delimiter"] = delimiter
            for page in s3.get_paginator("list_objects_v2").paginate(**kw):
                out += [(o["Key"], o["Size"], o["LastModified"]) for o in page.get("Contents") or []]
                folders += [p["Prefix"] for p in page.get("CommonPrefixes") or []]
                if len(out) >= limit:
                    break
            return out, folders

        def doc(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        def shape(v, depth=0):
            if isinstance(v, dict):
                return {k: (shape(x, depth + 1) if depth < 1 else type(x).__name__) for k, x in list(v.items())[:14]}
            if isinstance(v, list):
                return "list[%d] of %s" % (len(v), shape(v[0], depth + 1) if v else "nothing")
            return v if isinstance(v, (int, float, bool)) or v is None else str(v)[:60]

        r.heading("7044 - a dollar shortage, country by country: what is held, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The dollar-shortage document")
        d = doc("data/ciss-dollar-shortage.json")
        say("top: %s" % {k: (type(v).__name__ if not isinstance(v, (str, int, float)) else v) for k, v in d.items() if k != "series"})
        say("order: %s | ecb: %s" % (d.get("order"), d.get("ecb")))
        say("parts: %s" % [(p.get("id"), p.get("name"), p.get("ids")) for p in d.get("parts") or []])
        meas = d.get("measures") or {}
        for k in ("AUX_FX_EA", "FED_SWAPS", "USD_BROAD", "USD_TED"):
            m = meas.get(k) if isinstance(meas, dict) else next((x for x in meas if x.get("id") == k), None)
            if m:
                say("%s: %s" % (k, json.dumps({a: (b if not isinstance(b, (list, dict)) or a in ("change", "peaks") and len(json.dumps(b)) < 300 else shape(b)) for a, b in m.items()}, ensure_ascii=False)[:1400]))
        ser = d.get("series") or {}
        say("series: %s; one: %s" % (len(ser), shape(ser.get("USD_BROAD"))))

        r.section("2. NY Fed: swap-line operations by central bank")
        for root in ("data/warm/nyfed-markets/", "data/warm/nyfed/", "data/warm/nyfed-research/"):
            got, sub = listing(root, delimiter="/")
            say("%s: folders %s; objects %s" % (root, [x[len(root):] for x in sub][:40], [(k[len(root):], s) for k, s, _ in got[:12]]))
            for f in sub:
                if re.search(r"fx|swap|liquid|cbls", f, re.I):
                    g2, s2 = listing(f, delimiter="/", limit=40)
                    say("  %s: folders %s; objects %s" % (f, [x[len(f):] for x in s2][:12], [(k[len(f):], s, m.strftime("%m-%d")) for k, s, m in g2[:8]]))
                    for k, size, _ in g2[:2]:
                        if size < 8_000_000 and k.endswith((".json", ".json.gz")):
                            try:
                                x = doc(k)
                                say("    %s -> %s" % (k[len(f):], json.dumps(shape(x), ensure_ascii=False)[:900]))
                            except Exception as exc:
                                say("    %s unreadable: %s" % (k, type(exc).__name__))
        hits = []
        for root in ("data/warm/nyfed-markets/", "data/warm/nyfed/"):
            got, _ = listing(root, limit=6000)
            hits += [(k, s) for k, s, _ in got if re.search(r"fxs|swap|cbls|liquidity", k, re.I)]
        say("objects named for swaps anywhere under the NY Fed banks (%d): %s" % (len(hits), hits[:12]))

        r.section("3. Treasury holdings by country (TIC)")
        got, sub = listing("data/warm/tic-full/", delimiter="/")
        say("tic-full: folders %s; objects %s" % ([x[len("data/warm/tic-full/"):] for x in sub][:40], [(k[len("data/warm/tic-full/"):], s, m.strftime("%Y-%m-%d")) for k, s, m in got[:14]]))
        for f in sub[:12]:
            g2, _ = listing(f, limit=30)
            say("  %s: %d objects, e.g. %s" % (f[len("data/warm/tic-full/"):], len(g2), [(k[len(f):], s, m.strftime("%Y-%m-%d")) for k, s, m in g2[:4]]))
        for key in ("data/tic-flows.json", "data/tic-holdings.json", "data/tic.json", "data/tic-major-holders.json", "data/foreign-holders.json"):
            try:
                x = doc(key)
                say("%s: %s" % (key, json.dumps(shape(x), ensure_ascii=False)[:700]))
            except Exception:
                pass
        got, _ = listing("data/tic", limit=60)
        say("documents named data/tic*: %s" % [(k, s, m.strftime("%Y-%m-%d")) for k, s, m in got[:20]])
        r.ok("read only: nothing was written, invoked or changed")


if __name__ == "__main__":
    main()
