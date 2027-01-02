"""ops 7095 - dry run of justhodl-dark-pool-weekly on the runner. Read-only, re-runnable: the engine's own code asks
FINRA's OTC transparency service for the twelve newest weeks (through its one gate), reads the whole-market daily files
from the warehouse and builds its documents in memory; nothing is written and no function is invoked.

The first run of this op (2026-11-30 16:27 UTC) read the FINRA bank's own copy of the weekly file and found it stops in
2023: the engine now asks FINRA itself and keeps each week. It also found NVIDIA's dark pools at a tenth of their size,
shares as traded over shares restated for a later split: the share of volume is now dollars over dollars.

Checks:
  1. FINRA answers: the weekly files on offer, the weeks asked, rows by tier and kind
  2. a stock's week: NVDA, AAPL, SPY, TSLA - dark-pool dollars, the rest of off-exchange, share of all volume
  3. the sums: the stocks of a tier add to FINRA's own figures for that week; a share of volume never passes 100%
  4. the boards and the venues
  5. sizes; no identifier anywhere
"""
from collections import Counter
from pathlib import Path
import json
import re
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-dark-pool-weekly" / "source"))
NAME = "ops_7095_dark_pool_weekly_dry_run"
MASKS = [(re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"), (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]")]


def clean(text):
    text = str(text)
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def main():
    from ops_report import report
    import lambda_function as L
    B = L.B
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        r.heading("1. The run (in memory)")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True, "weeks": 12, "budget_s": 1500}, None)
        secs = time.time() - t0
        for line in out.get("notes") or []:
            say(line, 2600)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes")}, default=str))
        say("FINRA %s" % ("answered once a token was sent (the plain request was refused)" if L._AUTH[0] else "answered the plain request: no credential was used"))
        check(not out.get("unanswered") and (out.get("asked_now") or 0) >= 60, "FINRA answered every weekly file asked: %s asked, %s unanswered" % (out.get("asked_now"), out.get("unanswered")))
        if not check(bool(out.get("ok")) and (out.get("stocks") or 0) >= 5000, "built in %.0f s with %.0f MB at its peak: %s stocks, %s on their tier's newest week, %s weeks, as of %s" % (
                secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("stocks"), out.get("current"), out.get("weeks"), out.get("as_of"))):
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)
        kept = out["kept"]
        head = json.loads(kept[L.HEAD_KEY][0])
        table = json.loads(kept[L.STOCKS_KEY][0])
        rows = [dict(zip(table["columns"], x)) for x in table["rows"]]
        by_t = {x["t"]: x for x in rows}
        say("tiers: %s" % json.dumps(head["tiers"]))
        say("source: %s" % json.dumps(head["source"]))

        r.heading("2. A stock's week")
        for t in ("NVDA", "AAPL", "SPY", "TSLA", "GME", "IWM"):
            x = by_t.get(t)
            if not x:
                say("%s: not in the table" % t)
                continue
            d = json.loads(kept["%s/t/%s.json" % (L.OUT, t)][0])
            say("%s (%s, %s) week %s: dark pools $%.2fbn (%s shares, %s trades, %s a trade), other off-exchange $%.2fbn; dark pools %s%% of all volume, off-exchange %s%%; against its four weeks: $%.2fbn, %s%%; %d weeks; venues %s" % (
                t, x["n"][:30], x["tier"], x["wk"], x["ats"] / 1e9, "{:,}".format(x["ats_sh"]), "{:,}".format(x["ats_tr"]), x["trade"], x["otc"] / 1e9, x["ats_pct"], x["off_pct"],
                (x["ats_4w"] or 0) / 1e9, x["ats_chg"], x["weeks"], [(v[0][:22], round(v[1] / 1e6), v[3]) for v in d["venues"][:5]]))
            say("    last weeks: %s" % [(s[0], round(s[2] / 1e6), round(s[5] / 1e6), s[8], s[9]) for s in d["series"][-6:]])
        nv = by_t.get("NVDA") or {}
        check(nv and (nv["ats"] or 0) > 5e9 and nv["ats_pct"] is not None and 3 < nv["ats_pct"] < 30 and 20 < (nv["off_pct"] or 0) < 75, "NVDA's week reads as a week: $%.1fbn in dark pools, %s%% of its volume there, %s%% off exchange" % (
            (nv.get("ats") or 0) / 1e9, nv.get("ats_pct"), nv.get("off_pct")))

        r.heading("3. The sums")
        tot = head["totals"]
        say("weeks in the totals: %d, %s to %s; last six [week, dark pools $bn, other off-exchange $bn, dark pools %% of volume, off-exchange %%]: %s" % (
            len(tot), tot[0][0] if tot else None, tot[-1][0] if tot else None, [(x[0], round(x[1] / 1e9, 1), round(x[2] / 1e9, 1), x[6], x[7]) for x in tot[-6:]]))
        check(len(tot) >= 8 and all(x[1] > 0 for x in tot), "the totals run %d weeks (twelve asked; the smaller stocks are published two weeks later), each with dark-pool dollars" % len(tot))
        shares = [x[6] for x in tot if x[6] is not None]
        offs = [x[7] for x in tot if x[7] is not None]
        check(len(shares) >= 6 and 5 < sorted(shares)[len(shares) // 2] < 20 and 30 < sorted(offs)[len(offs) // 2] < 65, "dark pools are a median %.1f%% of listed volume and all off-exchange trading %.1f%% (%d weeks with the whole tape)" % (
            sorted(shares)[len(shares) // 2] if shares else 0, sorted(offs)[len(offs) // 2] if offs else 0, len(shares)))
        over = [x for x in rows if (x["off_pct"] or 0) > 100 or (x["ats_pct"] or 0) > 100]
        check(not over, "no stock's share of volume passes 100%% (%d do)" % len(over))
        none = sum(1 for x in rows if x["ats_pct"] is None and x["wk"] == head["as_of"].get(x["tier"]))
        say("stocks on their tier's newest week: %d; without a share of volume (no tape for that week, or a tape smaller than what traded off it): %d" % (head["current"], none))
        check(none <= 0.25 * max(1, head["current"]), "at most a quarter of the stocks lack a share of volume")
        for t in B.LISTED:
            mine = sum(x["ats"] or 0 for x in rows if x["tier"] == t and x["wk"] == head["as_of"][t])
            check(abs(mine - head["tiers"][t]["ats"]) < 1 and mine > 1e9, "tier %s week %s: %d stocks, $%.1fbn in dark pools, $%.1fbn in other off-exchange trading" % (
                t, head["as_of"][t], head["tiers"][t]["stocks"], mine / 1e9, head["tiers"][t]["otc"] / 1e9))

        r.heading("4. Boards and venues")
        for name in ("largest", "share", "off_share", "rise", "fall", "share_rise", "share_fall", "blocks"):
            b = head["boards"].get(name) or []
            say("%-10s %s" % (name, [(x["t"], round((x["ats"] or 0) / 1e6), x.get("ats_pct"), x.get("ats_chg"), x.get("ats_pct_chg"), x.get("trade")) for x in b[:8]]))
            check(len(b) >= 20, "the %s board has %d stocks" % (name, len(b)))
        v = head["venues"]
        say("venues, week %s: %s" % (v["week"], [(x["name"][:26], round(x["usd"] / 1e9, 1), x["share"], x["chg"]) for x in v["rows"][:14]]))
        check(len(v["rows"]) >= 15 and 99 <= sum(x["share"] or 0 for x in json.loads(json.dumps(v["rows"]))) <= 100.5 or len(v["rows"]) == 40, "%d dark pools listed, the largest %s with %s%% of dark-pool dollars" % (
            len(v["rows"]), v["rows"][0]["name"] if v["rows"] else None, v["rows"][0]["share"] if v["rows"] else None))
        f = head["firms"]
        say("other off-exchange firms, week %s: %s" % (f["week"], [(x["name"][:26], round(x["usd"] / 1e9, 1), x["share"]) for x in f["rows"][:10]]))

        r.heading("5. Sizes; no identifier")
        size = sum(len(v[0]) for v in kept.values())
        say("documents %d, %.1f MB in all; headline %.0f KB; whole table %.0f KB; NVDA's own %.1f KB" % (len(kept), size / 1e6, len(kept[L.HEAD_KEY][0]) / 1024, len(kept[L.STOCKS_KEY][0]) / 1024,
                                                                                               len(kept.get("%s/t/NVDA.json" % L.OUT, (b"",))[0]) / 1024))
        blob = b" ".join(v[0] for k, v in list(kept.items())[:400]).decode("utf-8", "replace")
        ids = [w for w in re.findall(r'"([A-Z0-9]{9}|[A-Z]{2}[A-Z0-9]{9}[0-9])"', blob) if any(c.isdigit() for c in w) and any(c.isalpha() for c in w)]
        check(not ids and '"cusip"' not in blob.lower() and '"isin"' not in blob.lower(), "no identifier in 400 documents (%d identifier-shaped values)" % len(ids))
        check(len(kept[L.HEAD_KEY][0]) < 1.5e6 and secs < 1500, "headline %.0f KB; %.0f s on the runner" % (len(kept[L.HEAD_KEY][0]) / 1024, secs))
        kinds = Counter(x["tier"] for x in rows)
        r.kv(failed_checks=len(fails), stocks=len(rows), tiers=dict(kinds), weeks=len(tot), seconds=round(secs), as_of=json.dumps(head["as_of"]))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
