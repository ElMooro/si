#!/usr/bin/env python3
"""ops 7047 - DRY RUN of justhodl-dollar-desk 1.1.0 on the runner, against the live warehouse.  READ-ONLY.

The new part (dw_dollar): every card of the Dollar desk with the card's own figures, the index baskets, the dollar-shortage
measures, the Federal Reserve's swap lines by central bank and Treasuries by country.  The engine's modules are imported
from the repo and run through a bucket wrapper that refuses every write; the site's resolver is asked for the 94 FRED series
exactly as a run would ask (one at a time).  Nothing is deployed, invoked or written.  The desk document is embedded
(FIXTURE) so the page can be built against real figures.  Re-runnable.
"""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-dollar-desk" / "source"
NAME = "ops_7047_dollar_desk_indexes_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


class ReadOnly:
    """The live bucket with every write refused: the dry run cannot change it even by mistake."""

    def __init__(self, s3):
        self._s3 = s3

    def get_object(self, **kw):
        return self._s3.get_object(**kw)

    def put_object(self, **kw):
        raise RuntimeError("the dry run does not write")

    def delete_object(self, **kw):
        raise RuntimeError("the dry run does not delete")


def main():
    import boto3
    from ops_report import report
    sys.path.insert(0, str(SRC))
    import dw_catalog as C
    import dw_desk as D
    import dw_dollar as X
    import dw_warehouse as W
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

        r.heading("7047 - the Dollar desk's engine 1.1.0, dry run of the indexes and the shortage, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The run")
        store = W.Store(ReadOnly(s3), LIVE)
        logs = []
        desk = D.build(store, now, log=logs.append)["desk"]
        before = len(json.dumps(desk, separators=(",", ":"), ensure_ascii=False))
        t0 = time.time()
        state, out = X.extend(desk, store, now, asking=True, budget_seconds=170, log=logs.append)
        took = time.time() - t0
        body = json.dumps(desk, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
        say("; ".join(str(x) for x in logs))
        say("the new part took %.1f s (%d series asked of the resolver); the desk document grows from %.0f to %.0f KB (%.0f compressed); the kept series would be %.0f KB" % (
            took, out.get("asked", 0), before / 1024, len(body) / 1024, len(gzip.compress(body)) / 1024, len(json.dumps(state or {}, separators=(",", ":"))) / 1024))
        check(desk["version"] == "1.1.0" and took < 170 and len(gzip.compress(body)) < 400_000, "version %s; inside the time and size it may take" % desk["version"])
        say("notes of the run: %s" % desk["notes"][-8:])

        r.section("2. Every card of the Dollar desk")
        f = desk.get("fred") or {}
        series = f.get("series") or {}
        check(f.get("cards") == 103 and len(f.get("families") or []) == 9 and len(f.get("missing") or []) <= 2,
              "%s cards in %d families; without a reading: %s; refused this run: %s" % (f.get("cards"), len(f.get("families") or []), f.get("missing"), f.get("errors")))
        for fam in f.get("families") or []:
            got = [series[i] for i in fam["ids"] if not series[i].get("missing")]
            say("%s: %d cards, %d ended, newest %s, oldest last print %s" % (fam["name"][:64], len(fam["ids"]), sum(1 for x in got if x.get("ended")), max([x["date"] for x in got] or ["-"]), min([x["date"] for x in got] or ["-"])))
        for sid in ("calc:dxy", "DEXUSEU", "DEXJPUS", "DTWEXBGS", "DTWEXAFEGS", "DTWEXEMEGS", "TWEXBGSMTH", "RTWEXBGS", "TWEXBGSANL", "RBUSBIS", "CCRETT01USQ661N", "DTWEXM", "TWEXMTHY", "RTWVDCA684NMFRBDAL",
                    "flows:ecb-dollar/AUX_EURUSD", "flows:ecb-dollar/FED_SWAPS", "flows:ecb-dollar/USD_TED"):
            x = series.get(sid) or {}
            say("  %s: %s on %s, W %s M %s Q %s Y %s, every %s days, %s%s" % (sid, x.get("last"), x.get("date"), (x.get("chg") or {}).get("W"), (x.get("chg") or {}).get("M"), (x.get("chg") or {}).get("Q"), (x.get("chg") or {}).get("Y"),
                                                                           x.get("spacing"), "ENDED" if x.get("ended") else "current", ", basket " + x["basket"] if x.get("basket") else ""))
        ended_fams = [fam for fam in f.get("families") or [] if fam["ended"]]
        wrong = [i for fam in ended_fams for i in fam["ids"] if not series[i].get("missing") and not series[i].get("ended")] + \
                [i for fam in (f.get("families") or []) if not fam["ended"] for i in fam["ids"] if series[i].get("ended") and i != "flows:ecb-dollar/USD_TED"]
        check(not wrong, "every card in a family the desk calls ended has stopped printing, and no other has (TED aside): %s" % wrong)
        # the same series stand in the dollar-shortage document, worked out by another engine: they must agree
        g = ((desk.get("shortage") or {}).get("gauges") or {}).get("measures") or {}
        pairs = [("calc:dxy", "USD_DXY"), ("DTWEXBGS", "USD_BROAD"), ("DTWEXAFEGS", "USD_AFE"), ("DTWEXEMEGS", "USD_EME"), ("flows:ecb-dollar/AUX_EURUSD", "AUX_EURUSD"), ("flows:ecb-dollar/FED_SWAPS", "FED_SWAPS")]
        agree = []
        for sid, mid in pairs:
            a, b = series.get(sid) or {}, g.get(mid) or {}
            same_day = a.get("date") == b.get("date")
            agree.append((sid, a.get("last"), a.get("date"), b.get("value"), b.get("date"), same_day and abs(a["last"] - b["value"]) <= 1e-3 * max(1.0, abs(b["value"]))))
        check(all(x[5] or x[2] != x[4] for x in agree) and sum(1 for x in agree if x[5]) >= 4, "the card's figure equals the dollar-shortage document's on the same day: %s" % [(x[0], x[1], x[2], x[3], x[5]) for x in agree])
        # an independent reading of the cards' rule on one series, straight from the resolver
        p = X.ask(X.RESOLVER + "fred%3ADTWEXBGS")
        obs = [(str(d)[:10], float(v)) for d, v in p["obs"] if v is not None]
        last_d, last_v = obs[-1]
        ld = date.fromisoformat(last_d)
        wk = [v for d, v in obs if d <= (ld - timedelta(days=7)).isoformat()][-1]
        yr_day = date(ld.year - 1, ld.month, min(ld.day, 28) if ld.month == 2 else ld.day).isoformat()
        yr = [v for d, v in obs if d <= yr_day][-1]
        mine = ((last_v / wk - 1) * 100, (last_v / yr - 1) * 100)
        got = series["DTWEXBGS"]
        check(got["date"] == last_d and abs(got["chg"]["W"] - mine[0]) < 1e-3 and abs(got["chg"]["Y"] - mine[1]) < 1e-3,
              "broad dollar index %s on %s: a week %+.3f%% (this op %+.3f%%), a year %+.3f%% (this op %+.3f%%)" % (got["last"], got["date"], got["chg"]["W"], mine[0], got["chg"]["Y"], mine[1]))

        r.section("3. The baskets")
        b = desk.get("baskets") or {}
        rows = {x["ccy"]: x for x in desk["currencies"]}
        for key, bk in b.items():
            mem = bk["members"]
            unq = [m["ccy"] for m in mem if m["ccy"] not in rows]
            say("%s: %d members, weights %s, sum %s; no quote in the bank: %s" % (key, len(mem), "yes" if "w" in mem[0] else "no", round(sum(m.get("w") or 0 for m in mem), 3), unq))
        dxy = b["dxy"]["members"]
        mv = sum(m["w"] / 100.0 * (rows[m["ccy"]]["usd"]["chg"]["1M"]) for m in dxy)
        say("DXY members' one-month moves against the dollar, weighted: %+.2f%% (the rebuilt index moved %+.2f%% the other way)" % (mv, desk["dollar"]["dxy"]["chg"]["1M"]))
        check(abs(sum(m["w"] for m in b["broad"]["members"]) - 100) < 0.01 and all(m["iso"] for k in b for m in b[k]["members"]), "the Fed's 26 weights add to 100 and every member has a place on the map")

        r.section("4. Dollar shortage: the measures")
        ga = (desk.get("shortage") or {}).get("gauges") or {}
        check(len(ga.get("measures") or {}) == 15 and ga.get("ecb") == ["AUX_EURUSD", "AUX_FX_EA", "AUX_FX_NONEA"], "%d measures from document %s of %s; the ECB's three: %s" % (len(ga.get("measures") or {}), ga.get("version"), str(ga.get("generated_at"))[:16], ga.get("ecb")))
        for p_ in ga.get("parts") or []:
            say("%s: %s" % (p_["name"], [(i, g[i].get("value"), g[i].get("date"), g[i].get("worse"), g[i].get("status")) for i in p_["ids"]]))

        r.section("5. Dollar shortage: swap lines by central bank")
        sw = (desk.get("shortage") or {}).get("swaps") or {}
        say("%d dollar operations from %s to %s (file refreshed %s); outstanding now $%.1f m at %d central banks" % (sw.get("operations", 0), sw.get("from"), sw.get("as_of"), str(sw.get("refreshed_at"))[:16], sw.get("now", 0) / 1e6, sw.get("drawing", 0)))
        for x in sw.get("banks") or []:
            say("  %s (%s, %d countries%s): now $%.1f m; last %s $%.1f m for %s days at %s%%; largest book $%.1f bn on %s; last 12 months %d operations, $%.1f m in all" % (
                x["bank"], x["ccy"], len(x["iso"]), ", standing line" if x["standing"] else "", x["now"] / 1e6, x["last"]["traded"], x["last"]["usd"] / 1e6, x["last"]["days"], x["last"]["rate"], x["peak"]["usd"] / 1e9, x["peak"]["date"],
                x["year"]["ops"], x["year"]["usd"] / 1e6))
        # the Fed's own weekly total (H.4.1, Wednesday) against the operations outstanding that Wednesday
        fs = g.get("FED_SWAPS") or {}
        wed = fs.get("date")
        raw = json.loads(store.raw(X.SWAPS_KEY))
        book = sum(float(o["amount"]) for o in raw["rows"] if o.get("operationType") == X.DOLLAR_SWAP and str(o.get("settlementDate"))[:10] <= wed < str(o.get("maturityDate"))[:10]) if wed else None
        check(bool(sw.get("banks")) and not sw.get("unknown") and book is not None and abs(book / 1e9 - fs["value"]) < 0.02,
              "the operations outstanding on %s add to $%.3f bn; the Federal Reserve's balance sheet that day says $%.3f bn; central banks not known to the engine: %s" % (wed, (book or 0) / 1e9, fs.get("value"), sw.get("unknown")))

        r.section("6. Dollar shortage: Treasuries by country")
        ho = (desk.get("shortage") or {}).get("holders") or {}
        say("%d countries for %s (compiled %s); all foreign holders $%s bn, 12 months %s" % (len(ho.get("rows") or []), ho.get("as_of"), str(ho.get("compiled_at"))[:16], (ho.get("total") or {}).get("bn"), (ho.get("total") or {}).get("chg_12m")))
        for x in ho.get("rows") or []:
            say("  %s %s: $%.1f bn, 3 months %+.1f, 12 months %+.1f (%+.1f%%)" % (x["iso3"], x["name"], x["bn"], x["chg_3m"] or 0, x["chg_12m"] or 0, x["pct_12m"] or 0))
        on_map = {c["iso3"] for c in desk["countries"]}
        off = [x["name"] for x in ho.get("rows") or [] if x["iso3"] not in on_map]
        check(len(ho.get("rows") or []) >= 20 and not ho.get("unknown"), "every name Treasury lists is known; not on the map (listed only): %s" % off)

        r.section("7. The document")
        keep = dict(desk)
        raw_fx = gzip.compress(json.dumps(keep, separators=(",", ":"), sort_keys=True).encode(), 9)
        b64 = base64.b64encode(raw_fx).decode()
        r.lines.append("<!-- FIXTURE desk %d bytes" % len(raw_fx))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("FIXTURE-END -->")
        text = json.dumps(desk).lower()
        check(not any(w in text for w in ('"isin', '"cusip', "api_key", "apikey", "\x40")), "nothing in the document that may not be published")
        r.kv(failed_checks=len(fails), seconds=round(took, 1), asked=out.get("asked"), cards=f.get("cards"), missing=len(f.get("missing") or []))
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("DRY RUN: nothing was deployed, invoked or written")


if __name__ == "__main__":
    main()
