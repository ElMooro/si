#!/usr/bin/env python3
"""ops 7050 - DRY RUN on the runner, READ-ONLY: the BIS exchange-rate bank and the Dollar desk 1.2.0 that reads it.

1. The bank engine's own code (justhodl-bis-xru) asks the BIS once, as a run would, and builds its document in memory.
2. The Dollar desk's engine (1.2.0) is built on the live warehouse through a bucket wrapper that refuses every write and
   answers the bank's key with the document of step 1 (the bank is not in the warehouse yet).
Nothing is deployed, invoked or written.  The desk document is embedded (FIXTURE) so the page can be built against real
figures.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import hashlib
import io
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BANK_SRC = ROOT / "aws" / "lambdas" / "justhodl-bis-xru" / "source"
DESK_SRC = ROOT / "aws" / "lambdas" / "justhodl-dollar-desk" / "source"
NAME = "ops_7050_bis_bank_and_monthly_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class Overlay:
    """The live bucket, read only, with one key answered from memory: the bank document this dry run built."""

    def __init__(self, s3, extra):
        self._s3, self._extra = s3, extra

    def get_object(self, **kw):
        if kw.get("Key") in self._extra:
            return {"Body": io.BytesIO(self._extra[kw["Key"]])}
        return self._s3.get_object(**kw)

    def put_object(self, **kw):
        raise RuntimeError("the dry run does not write")


def main():
    import boto3
    from ops_report import report
    sys.modules.setdefault("boto3", boto3)
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7050 - the BIS exchange-rate bank and the Dollar desk 1.2.0, dry run, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The bank: one request to the BIS")
        sys.path.insert(0, str(BANK_SRC))
        import xru_bank as B
        import lambda_function as BL
        t0 = time.time()
        text = BL.ask()
        took = time.time() - t0
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        areas = B.parse(text)
        values = sum(len(a[c]["d"]) for a in areas.values() for c in B.COLLECTIONS)
        refused = B.check(areas, values, now.strftime("%Y-%m"))
        bank = B.document(areas, now.replace(microsecond=0).isoformat(), BL.SOURCE, digest)
        packed = gzip.compress(json.dumps(bank, separators=(",", ":"), allow_nan=False).encode(), 6)
        check(refused is None and len(areas) >= 180 and bank["newest"] >= "2026-09",
              "the BIS answered in %.1f s: %.1f MB of CSV, %d economies, %d monthly values since %s, newest month %s; the bank document would be %.0f KB (%.1f MB unpacked); refused: %s" % (
                  took, len(text) / 1e6, len(areas), values, min(a["E"]["d"][0] for a in areas.values() if a["E"]["d"]), bank["newest"], len(packed) / 1024, len(json.dumps(bank)) / 1e6, refused))
        say("the newest month of each economy: %s" % bank["counts"]["newest_month_of_each_area"])
        xm = areas.get("XM") or {}
        say("the euro area: %s, %s; end of month %s; average %s" % (xm.get("ccy"), xm.get("name"), list(zip(xm["E"]["d"][-3:], xm["E"]["v"][-3:])), list(zip(xm["A"]["d"][-3:], xm["A"]["v"][-3:]))))
        for m in list(sys.modules):
            if m in ("lambda_function",):
                del sys.modules[m]
        sys.path.remove(str(BANK_SRC))

        r.section("2. The Dollar desk 1.2.0 on the live warehouse, with that bank")
        sys.path.insert(0, str(DESK_SRC))
        import dw_desk as D
        import dw_dollar as X
        import dw_monthly as Y
        import dw_universe as U
        import dw_warehouse as W
        store = W.Store(Overlay(s3, {Y.BANK_KEY: packed}), LIVE)
        logs = []
        t0 = time.time()
        built = D.build(store, now, log=logs.append)
        desk, docs = built["desk"], built["currencies"]
        X.extend(desk, store, now, asking=False, log=logs.append)                 # what the engine kept this afternoon: no series is asked for
        took = time.time() - t0
        body = json.dumps(desk, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
        say("; ".join(str(x) for x in logs))
        c = desk["counts"]
        live = json.loads(s3.get_object(Bucket=LIVE, Key="data/dollar-desk.json")["Body"].read())
        lc = live["counts"]
        check(desk["version"] == "1.2.0" and took < 120 and c["countries_with_a_quote"] == lc["countries_with_a_quote"] + c["countries_monthly"] and c["countries_blank"] == lc["countries_blank"] - c["countries_monthly"],
              "version %s in %.1f s, %.0f KB: %d of %d countries drawn (%d from the price bank as today, %d more from the BIS's month-ends), %d still blank (%d today)" % (
                  desk["version"], took, len(body) / 1024, c["countries_with_a_quote"], c["countries"], lc["countries_with_a_quote"], c["countries_monthly"], c["countries_blank"], lc["countries_blank"]))
        m = desk["monthly"] or {}
        by = {x["ccy"]: x for x in desk["currencies"]}
        lby = {x["ccy"]: x for x in live["currencies"]}
        for d in m.get("drawn") or []:
            x = by[d["ccy"]]
            u, g = x["usd"], x.get("gold") or {}
            say("  DRAWN %s %s (%s): %s to the dollar at the end of %s (%d months back); against the dollar %s -> %s%s; against gold %s -> %s; gold in it %s" % (
                d["ccy"], x["name"], ",".join(x["countries"]), x["per_usd"], Y.said(x["period"]), x["lag_months"], u["chg"], u["state"], " (fixed: %s)" % u["why"] if u["fixed"] else "", g.get("chg"), g.get("state"), g.get("px")))
        for d in m.get("stale") or []:
            say("  BLANK %s: %s" % (d["ccy"], d["why"]))
        none = sorted(k[2] for k in U.COUNTRIES if k[3] == "none")
        check(len(m.get("drawn") or []) >= 7 and sorted([d["ccy"] for d in m.get("drawn") or []] + [d["ccy"] for d in m.get("stale") or []]) == none,
              "each of the %d currencies without a daily quote is either drawn from the BIS (%d) or blank with its reason (%d)" % (len(none), len(m.get("drawn") or []), len(m.get("stale") or [])))
        same = [k for k in lby if k in by and (by[k]["usd"] or {}).get("chg") != (lby[k]["usd"] or {}).get("chg")]
        check(set(lby) <= set(by) and desk["as_of"] == live["as_of"] and len(same) <= 2 and desk["lists"]["usd"]["pumping"] == live["lists"]["usd"]["pumping"],
              "nothing else moved: the %d currencies of today's document are all there with the same moves (different: %s), the same day of closes, the same pumping list" % (len(lby), same))
        # a monthly row against the dollar carried into gold: gold in the currency = the BIS's rate times gold on that month-end
        gold = W.load(W.Store(Overlay(s3, {}), LIVE), [U.GOLD_SPOT])[U.GOLD_SPOT]
        import gm_math as M
        bad = []
        for d in m.get("drawn") or []:
            x = by[d["ccy"]]
            g = M.at_or_before(gold, x["date"])
            if x.get("gold") and g and abs(x["gold"]["px"] / (x["per_usd"] * g[1]) - 1) > 1e-4:
                bad.append(d["ccy"])
        check(not bad, "gold priced in each monthly currency equals the BIS's month-end times gold's close on or before that day (wrong: %s)" % bad)
        w1 = desk["breadth"]["usd"]["1W"]["n"], live["breadth"]["usd"]["1W"]["n"]
        m1 = desk["breadth"]["usd"]["1M"]["n"], live["breadth"]["usd"]["1M"]["n"]
        check(w1[0] == w1[1] and m1[0] >= m1[1], "a week counts the same %d currencies as today; a month counts %d (today %d)" % (w1[0], m1[0], m1[1]))
        one = next((d["ccy"] for d in m.get("drawn") or [] if not d["fixed"]), None)
        if one:
            doc = docs[one]
            check(doc.get("monthly_only") and doc["daily"]["d"] == [] and len(doc["monthly"]["d"]) >= 100 and doc["monthly"]["d"][-1] == by[one]["date"],
                  "%s's own document: %d month-ends from %s to %s, no daily history" % (one, len(doc["monthly"]["d"]), doc["monthly"]["d"][0], doc["monthly"]["d"][-1]))
        text2 = json.dumps(desk).lower()
        check(not any(w in text2 for w in ('"isin', '"cusip', "api_key", "apikey", "\x40")), "nothing in the document that may not be published")

        r.section("3. The documents")
        keep = [("desk", desk)] + [("currency-" + k, docs[k]) for k in ("BYN", "AZN") if k in docs]
        for name, obj in keep:
            raw = gzip.compress(json.dumps(obj, separators=(",", ":"), sort_keys=True).encode(), 9)
            b64 = base64.b64encode(raw).decode()
            r.lines.append("<!-- FIXTURE %s %d bytes" % (name, len(raw)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), drawn=len(m.get("drawn") or []), blank=len(m.get("stale") or []), areas=len(areas), newest=bank["newest"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("DRY RUN: nothing was deployed, invoked or written")


if __name__ == "__main__":
    main()
