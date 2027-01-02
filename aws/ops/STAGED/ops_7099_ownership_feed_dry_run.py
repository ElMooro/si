"""ops 7099 - dry run of justhodl-ownership-feed on the runner. Read-only, re-runnable: the engine's own code reads the
stakes bank's months (ops 7097 filled them), the insider engine's document and the reference from the warehouse and
builds its documents in memory; nothing is written and no function is invoked.

Checks: what was read; the counts by form and by what happened; how many filings are named by a ticker; the boards;
filings a day; a stock's own page; no identifier; sizes and time.
"""
from pathlib import Path
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-ownership-feed" / "source"))
NAME = "ops_7099_ownership_feed_dry_run"
MASKS = [(re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"), (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]")]


def clean(text):
    text = str(text)
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def mm(x):
    return "$%.1fm" % ((x or 0) / 1e6)


def main():
    from ops_report import report
    import lambda_function as L
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1100])
            if not ok:
                fails.append(text)
            return ok

        r.heading("1. The run (in memory)")
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True}, None)
        secs = time.time() - t0
        for line in out.get("notes") or []:
            say(line)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes")}, default=str)[:1500])
        if not check(bool(out.get("ok")) and out.get("kept"), "built in %.0f s: %s documents, %s stocks" % (secs, out.get("documents"), out.get("stocks"))):
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)
        docs = out["kept"]
        head = docs[L.HEAD_KEY]
        c = head["counts"]
        say("as of %s; window %s" % (head["as_of"], head["window"]))
        say("counts: %s" % json.dumps(c))
        check(c["stake_filings"] >= 1500 and c["insider_buys"] + c["insider_sells"] >= 500, "%d stake filings and %d insider trades in the last %d days" % (
            c["stake_filings"], c["insider_buys"] + c["insider_sells"], head["window"]["days"]))
        check(c["named"] >= 0.5 * c["stake_filings"], "%d of %d stake filings are on a company with a US ticker" % (c["named"], c["stake_filings"]))
        check(c["by_what"].get("raised", 0) + c["by_what"].get("cut", 0) >= 20, "amendments held against the filing before: raised %s, cut %s, unchanged %s, below 5%% %s, the one before not on file %s" % (
            c["by_what"].get("raised"), c["by_what"].get("cut"), c["by_what"].get("unchanged"), c["by_what"].get("below 5%"), c["by_what"].get("amended")))

        r.heading("2. The boards")
        b = head["boards"]
        for x in b["new_activist"][:10]:
            say("  new 13D %s: %s took %s%% of %s (%s) worth %s%s" % (x["filed"], x["filer"][:36], x["pct"], x["company"][:34], x["t"], mm(x["usd"]), ("; " + x["purpose"][:130]) if x.get("purpose") else ""))
        for name in ("raised", "cut"):
            say("%s: %s" % (name, [(x["filer"][:24], x["t"] or x["company"][:18], x["pct_prev"], x["pct"], x["chg_pt"]) for x in b[name][:8]]))
        say("largest new stakes: %s" % [(x["filer"][:24], x["t"], x["form"], x["pct"], mm(x["usd"])) for x in b["largest_stakes"][:8]])
        say("below 5%%: %s" % [(x["filer"][:24], x["t"] or x["company"][:18], x["pct"]) for x in b["below_5"][:8]])
        say("insiders' largest buys: %s" % [(x["insider"][:22], x["t"], x["role"], mm(x["usd"]), x["filed"]) for x in b["insider_buys"][:8]])
        say("insiders' largest sales: %s" % [(x["insider"][:22], x["t"], x["role"], mm(x["usd"]), x["filed"]) for x in b["insider_sells"][:8]])
        say("clusters: %s" % [(x["t"], x["buyers"], mm(x["bought"])) for x in b["clusters"][:10]])
        say("insiders buying where a stake was taken or raised: %s" % [(x["t"], x["buyers"], mm(x["bought"]), x["new_stakes"], x["raised"]) for x in b["both"][:10]])
        say("sectors, insiders' net: %s" % [(x["name"], mm(x["net"])) for x in b["sectors"]])
        for name, least in (("new_activist", 10), ("new_passive", 20), ("raised", 10), ("cut", 10), ("below_5", 5), ("insider_buys", 50), ("insider_sells", 50)):
            check(len(b[name]) >= least, "the %s board has %d rows" % (name, len(b[name])))
        check(not [x for name in ("new_activist", "new_passive", "raised", "cut", "below_5", "largest_stakes") for x in b[name] if x["fund"]] and c.get("on_funds", 0) >= 50,
              "stakes in funds (%d of the filings) are in the whole feed and off the boards" % c.get("on_funds", 0))
        top_stake = (b["largest_stakes"] or [{}])[0]
        check((top_stake.get("usd") or 0) < 2.5e11, "the largest new stake is worth $%.1fbn (%s in %s): its percent of the company's market value" % ((top_stake.get("usd") or 0) / 1e9, str(top_stake.get("filer"))[:30], top_stake.get("t")))
        joint = [x for x in b["insider_sells"] + b["insider_buys"] if x.get("filers", 1) > 1]
        say("trades reported by several related filers, counted once: %s" % [(x["insider"][:40], x["t"], mm(x["usd"])) for x in joint[:8]])
        big = [x for x in b["insider_buys"] if (x["usd"] or 0) > 5e9]
        check(not big, "no insider purchase above $5bn stands in the feed (%d do)" % len(big))

        r.heading("3. Filings a day")
        days = head["days"]
        say("%d days; last eight: %s" % (len(days), [(d["day"], d["d13"], d["d13a"], d["g13"], d["g13a"], d["buys"], d["sells"], round(d["bought"] / 1e6), round(d["sold"] / 1e6)) for d in days[-8:]]))
        check(len(days) >= 20, "%d days carry a filing" % len(days))

        r.heading("4. A stock's own page")
        rows = [dict(zip(docs[L.STOCKS_KEY]["columns"], x)) for x in docs[L.STOCKS_KEY]["rows"]]
        say("stocks in the table: %d; with a stake filing %d; with an insider trade %d; with both %d" % (
            len(rows), sum(1 for x in rows if x["stake_filings"]), sum(1 for x in rows if x["buyers"] or x["sellers"]), sum(1 for x in rows if x["stake_filings"] and (x["buyers"] or x["sellers"]))))
        busiest = sorted(rows, key=lambda x: -(x["stake_filings"] or 0))[:3] + sorted(rows, key=lambda x: -(x["bought"] or 0))[:2]
        for x in busiest:
            d = docs.get("%s/t/%s.json" % (L.OUT, x["t"])) or {}
            say("%s %s: %d stake filings in the window (%d on its page), holders above 5%%: %s; insiders bought %s, sold %s" % (
                x["t"], (x["company"] or "")[:28], x["stake_filings"], len(d.get("stakes") or []), [(h[0][:26], h[1], h[2]) for h in (d.get("holders") or [])[:6]], mm(x["bought"]), mm(x["sold"])))
        held = [x for x in rows if (x["held_pct"] or 0) > 100]
        say("stocks whose holders above 5%% add to over 100%%: %d %s" % (len(held), [(x["t"], x["held_pct"]) for x in held[:12]]))

        r.heading("5. No identifier; sizes")
        blob = json.dumps(docs)
        check('"cusip"' not in blob.lower() and '"isin"' not in blob.lower(), "no identifier field in %d documents" % len(docs))
        sizes = {k: len(json.dumps(v, separators=(",", ":"))) for k, v in docs.items()}
        per = sorted(v for k, v in sizes.items() if "/t/" in k)
        say("documents %d, %.1f MB in all; headline %.0f KB; feed %.0f KB; stocks table %.0f KB; a stock's own: median %.1f KB, largest %.1f KB" % (
            len(docs), sum(sizes.values()) / 1e6, sizes[L.HEAD_KEY] / 1024, sizes[L.FEED_KEY] / 1024, sizes[L.STOCKS_KEY] / 1024, per[len(per) // 2] / 1024 if per else 0, per[-1] / 1024 if per else 0))
        check(secs < 240 and sizes[L.HEAD_KEY] < 1.5e6 and sizes[L.FEED_KEY] < 9e6, "%.0f s on the runner; headline %.0f KB; feed %.1f MB" % (secs, sizes[L.HEAD_KEY] / 1024, sizes[L.FEED_KEY] / 1e6))
        r.kv(failed_checks=len(fails), stake_filings=c["stake_filings"], insider_trades=c["insider_buys"] + c["insider_sells"], stocks=len(rows), seconds=round(secs))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
