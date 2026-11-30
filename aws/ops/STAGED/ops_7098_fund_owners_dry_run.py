"""ops 7098 - dry run of justhodl-fund-owners on the runner. Read-only, re-runnable: the engine's own code reads the two
newest N-PORT archives and the reference from the warehouse and builds its documents in memory; nothing is written and
no function is invoked.

Checks: the archives and their report months; the funds and their assets; dollars in and out by month and by kind of
fund; what funds hold by asset class; a stock's holders (AAPL, XOM, NVDA); the boards; no identifier in any document;
time and sizes.
"""
from pathlib import Path
import json
import re
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fund-owners" / "source"))
NAME = "ops_7098_fund_owners_dry_run"
MASKS = [(re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"), (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]")]


def clean(text):
    text = str(text)
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def bn(x):
    return "$%.1fbn" % ((x or 0) / 1e9)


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
        L.WORK = "/tmp/fund-owners-dry"
        cusips = {}
        real_reference = L.reference

        def reference():
            ref = real_reference()
            cusips["set"] = set(ref[0])
            return ref
        L.reference = reference
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True}, None)
        secs = time.time() - t0
        for line in out.get("notes") or []:
            say(line, 2600)
        say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes")}, default=str)[:1800])
        if not check(bool(out.get("ok")) and out.get("rebuilt") and (out.get("tickers") or 0) >= 3000, "built in %.0f s with %.0f MB at its peak: %s tickers, %s documents" % (
                secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, out.get("tickers"), out.get("documents"))):
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)
        docs = out["kept"]
        head = docs[L.HEAD_KEY]
        tot = head["totals"]
        say("period: %s" % json.dumps(head["period"]))
        say("totals: %s" % json.dumps(tot))
        say("quality: %s" % json.dumps(head["quality"])[:1500])
        check(tot["funds"] >= 9000 and 1.5e13 < tot["net_assets"] < 7e13, "%d funds with %s of net assets; %d report in both archives" % (tot["funds"], bn(tot["net_assets"]), tot["funds_in_both"]))
        check(tot["funds_in_both"] >= 0.8 * tot["funds"], "at least four funds in five report in both archives (%d of %d)" % (tot["funds_in_both"], tot["funds"]))

        r.heading("2. Dollars in and out")
        say("three months of each fund's report: sold %s, redeemed %s, new money %s; distributions reinvested %s" % (bn(tot["sales"]), bn(tot["redeem"]), bn(tot["flow"]), bn(tot["reinvest"])))
        check(abs(tot["flow"] - (tot["sales"] - tot["redeem"])) < 1e6, "new money is shares sold less shares redeemed")
        for g in head["by_kind"]:
            say("  %-16s %5d funds, %s of assets: sold %s, redeemed %s, net %s (%s%%)" % (g["name"], g["funds"], bn(g["net"]), bn(g["sales"]), bn(g["redeem"]), bn(g["flow"]), g["flow_pct"]))
        for g in head["by_wrapper"] + head["by_management"]:
            say("  %-30s %5d funds, %s of assets: sold %s, redeemed %s, new money %s (%s%%)" % (g["name"], g["funds"], bn(g["net"]), bn(g["sales"]), bn(g["redeem"]), bn(g["flow"]), g["flow_pct"]))
        wraps = {g["name"]: g for g in head["by_wrapper"]}
        check(head["quality"]["funds_in_the_census"] >= 0.8 * tot["funds"] and (wraps.get("ETF") or {}).get("funds", 0) >= 2500 and (wraps.get("Fund with an ETF share class") or {}).get("funds", 0) >= 20,
              "the census knows %d of %d funds: %s ETFs, %s funds with an ETF share class" % (head["quality"]["funds_in_the_census"], tot["funds"], (wraps.get("ETF") or {}).get("funds"),
                                                                                             (wraps.get("Fund with an ETF share class") or {}).get("funds")))
        for m in head["months"]:
            say("  %s%s %5d funds: sold %s, redeemed %s, net %s; by kind %s" % (m["month"], " " if m["full"] else "*", m["funds"], bn(m["sales"]), bn(m["redeem"]), bn(m["flow"]),
                                                                          {k: round(v / 1e9, 1) for k, v in sorted(m["by_kind"].items())}))
        full = [m for m in head["months"] if m["full"]]
        check(len(full) >= 3 and all(m["sales"] > 1e11 and m["redeem"] > 1e11 for m in full), "%d calendar months are covered by nine funds in ten, each with over $100bn sold and redeemed" % len(full))
        check(0.2 < tot["redeem"] / max(1.0, tot["sales"] + tot["reinvest"]) < 5, "redemptions and sales are of one size (%s against %s)" % (bn(tot["redeem"]), bn(tot["sales"] + tot["reinvest"])))
        say("largest inflows: %s" % [(f["name"][:34], round(f["flow"] / 1e9, 1), f["flow_pct"]) for f in head["funds_in"][:10]])
        say("largest outflows: %s" % [(f["name"][:34], round(f["flow"] / 1e9, 1), f["flow_pct"]) for f in head["funds_out"][:10]])
        say("registrants in: %s" % [(g["name"][:30], round(g["flow"] / 1e9, 1)) for g in head["registrants"]["in"][:10]])
        say("registrants out: %s" % [(g["name"][:30], round(g["flow"] / 1e9, 1)) for g in head["registrants"]["out"][:10]])

        r.heading("3. What funds hold, by asset class")
        for g in head["holdings"]:
            say("  %-28s %s; the same funds a quarter before %s -> %s (%s%%)" % (g["name"], bn(g["val"]), bn(g["before"]), bn(g["same"]), g["chg_pct"]))
        held = {g["name"]: g["val"] for g in head["holdings"]}
        check(held.get("US stocks", 0) > 5e12 and held.get("Treasuries", 0) > 3e11 and held.get("Corporate bonds", 0) > 3e11 and held.get("Municipal bonds", 0) > 1e11,
              "US stocks %s, Treasuries %s, corporate bonds %s, municipal bonds %s" % (bn(held.get("US stocks")), bn(held.get("Treasuries")), bn(held.get("Corporate bonds")), bn(held.get("Municipal bonds"))))

        r.heading("4. A stock's fund holders")
        stocks = docs[L.STOCKS_KEY]
        rows = [dict(zip(stocks["columns"], x)) for x in stocks["rows"]]
        by_t = {x["t"]: x for x in rows}
        for t in ("AAPL", "NVDA", "XOM", "KLAC", "BKNG", "HON", "HONA", "DD", "VDE", "SPY"):
            x = by_t.get(t)
            if not x:
                say("%s: not in the table" % t)
                continue
            d = docs.get("%s/t/%s.json" % (L.OUT, t)) or {}
            say("%s %s: %d funds (%d before) hold %s, %s%% of its shares; new %d, closed %d, added %d, cut %d; bought %s, sold %s, net %s; split %s; %s" % (
                t, (x["n"] or "")[:28], x["funds"], x["funds_b"], bn(x["val"]), x["out"], x["new"], x["closed"], x["add"], x["cut"], bn(x["buy"]), bn(x["sell"]), bn(x["net"]), x["split"], x["life"]))
            say("    largest: %s" % [(h[0][:34], round(h[3] / 1e9, 1), h[4], h[7]) for h in (d.get("holders") or [])[:6]])
            say("    buyers: %s; sellers: %s" % ([(h[0][:28], round(h[6] / 1e6)) for h in (d.get("buyers") or [])[:4]], [(h[0][:28], round(h[6] / 1e6)) for h in (d.get("sellers") or [])[:4]]))
        a, x = by_t.get("AAPL") or {}, by_t.get("XOM") or {}
        check(a and a["funds"] >= 1500 and a["val"] > 3e11 and (a["out"] or 0) > 10, "Apple: %s funds hold %s, %s%% of its shares" % (a.get("funds"), bn(a.get("val")), a.get("out")))
        check(x and x["funds"] >= 800 and x["new"] < 0.2 * x["funds"], "Exxon Mobil: %s funds, %s of them new (an identifier that changed is not read as every fund buying)" % (x.get("funds"), x.get("new")))
        over = [r_["t"] for r_ in rows if (r_["out"] or 0) > 60 and not r_["etf"]]
        say("stocks whose funds hold over 60%% of the shares: %d %s" % (len(over), over[:20]))
        splits = [(r_["t"], r_["split"]) for r_ in rows if r_["split"]]
        say("splits read from the holders: %d %s" % (len(splits), splits[:30]))

        r.heading("5. Boards")
        say("new listings (holders received them; not counted as buying): %s" % [(x_["t"], x_["funds"], round(x_["val"] / 1e9, 1)) for x_ in head["boards"]["listed"][:14]])
        say("gone (holders were paid out; not counted as selling): %s" % [(x_["t"], x_["funds_b"], round((x_["val_b"] or 0) / 1e9, 1)) for x_ in head["boards"]["gone"][:14]])
        say("every holder's shares moved together, no split (a merger paid in shares; not counted as buying or selling) [ticker, shares now for one before, funds, held $bn, net beyond it $bn]: %s" % [
            (x_["t"], x_["every"], x_["funds"], round(x_["val"] / 1e9, 1), round(x_["net"] / 1e9, 2)) for x_ in head["boards"]["reshaped"][:30]])
        check(len(head["boards"]["reshaped"]) <= 60, "stocks whose share count changed for every holder are few (%d)" % len(head["boards"]["reshaped"]))
        top_buy = head["boards"]["bought"][0]
        check(top_buy["net"] < 6e10, "no stock is bought for more than $60bn net in a quarter (the most: %s, $%.1fbn)" % (top_buy["t"], top_buy["net"] / 1e9))
        for name in ("bought", "sold", "held", "most_funds", "new", "closed", "share"):
            b = head["boards"][name]
            say("%-10s %s" % (name, [(x_["t"], round((x_["net"] or 0) / 1e9, 2), x_["funds"], x_["out"]) for x_ in b[:10]]))
            check(len(b) >= 50, "the %s board has %d stocks" % (name, len(b)))

        r.heading("6. No identifier; sizes")
        blob = json.dumps(docs)
        words = set(re.findall(r"\b[A-Z0-9]{9}\b", blob))
        hits = words & cusips.get("set", set())
        check(not hits and '"cusip"' not in blob.lower() and '"isin"' not in blob.lower() and "S0000" not in blob, "no CUSIP of the reference (%d known) stands in any of %d documents (%d found); no series number" % (
            len(cusips.get("set", ())), len(docs), len(hits)))
        sizes = {k: len(json.dumps(v, separators=(",", ":"))) for k, v in docs.items()}
        per = sorted(v for k, v in sizes.items() if "/t/" in k)
        say("documents %d, %.1f MB in all; headline %.0f KB; stocks table %.0f KB; funds table %.0f KB; a stock's own: median %.1f KB, largest %.1f KB" % (
            len(docs), sum(sizes.values()) / 1e6, sizes[L.HEAD_KEY] / 1024, sizes[L.STOCKS_KEY] / 1024, sizes[L.FUNDS_KEY] / 1024, per[len(per) // 2] / 1024, per[-1] / 1024))
        check(secs < 800 and sizes[L.HEAD_KEY] < 1.5e6 and sizes[L.FUNDS_KEY] < 8e6, "%.0f s on the runner; headline %.0f KB; funds table %.1f MB" % (secs, sizes[L.HEAD_KEY] / 1024, sizes[L.FUNDS_KEY] / 1e6))
        r.kv(failed_checks=len(fails), funds=tot["funds"], tickers=len(rows), seconds=round(secs), net_assets_bn=round(tot["net_assets"] / 1e9))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
