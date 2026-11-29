"""ops 7032 - DRY RUN of justhodl-global-markets 2.0 on the runner, against the live warehouse.  Re-runnable.
Nothing is written to the bucket, no function is invoked, nothing is sent: the engine's own modules are imported
from the repository and build() only reads.

  1. the run: what it read, how long, how much memory, how large the documents are
  2. the first engine's document rebuilt from the warehouse, against the one that is live
  3. stocks: coverage, states, an index in dollars against its own fund, what was left out
  4. bonds, sovereign CDS, SovCISS / CISS
  5. companies: baskets against their indexes, who led
  6. what was behind the moves
  7. when the banks it reads are written (for the hour it should run at)
The desk document and three country documents are kept at the end of this report as fixtures.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-global-markets" / "source"
NAME = "ops_7032_global_markets_dry_run"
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

    def head_object(self, **kw):
        return self._s3.head_object(**kw)

    def get_paginator(self, name):
        return self._s3.get_paginator(name)

    def put_object(self, **kw):
        raise RuntimeError("the dry run does not write")


def main():
    import boto3
    from ops_report import report
    sys.path.insert(0, str(SRC))
    import gm_desk as D
    import gm_legacy as G
    import gm_math as M
    import gm_universe as U
    import gm_warehouse as W
    s3 = ReadOnly(boto3.client("s3", region_name=REGION))
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text, width=1500):
            r.log(clean(text)[:width])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7032 - Global Markets 2.0, dry run on the live warehouse, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The run")
        store = W.Store(s3, LIVE)
        lines = []
        t0 = time.time()
        built = D.build(store, now, log=lines.append)
        took = time.time() - t0
        desk, docs, funds = built["desk"], built["countries"], built["funds"]
        for line in lines:
            say(line)
        body = json.dumps(desk, separators=(",", ":"), sort_keys=True).encode()
        sizes = sorted(((len(json.dumps(d, separators=(",", ":")).encode()), k) for k, d in docs.items()), reverse=True)
        say("built in %.1f s; %d objects read; peak memory %.0f MB; desk %.0f KB (%.0f KB gzip); %d country documents, %.1f MB in all, largest %s" % (
            took, store.reads, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, len(body) / 1024, len(gzip.compress(body)) / 1024, len(docs),
            sum(s for s, _ in sizes) / 1e6, [(k, "%.0f KB" % (s / 1024)) for s, k in sizes[:3]]))
        cov = desk["coverage"]
        say("coverage: %s" % cov)
        say("as of: %s" % desk["as_of"])
        check(took < 200 and cov["with_stocks"] >= 45 and cov["by_index"] >= 30, "the run fits a Lambda (%.0f s) and prices %d stock markets, %d by their own index" % (took, cov["with_stocks"], cov["by_index"]))
        say("not read: %s" % desk["not_read"])
        say("left out: %s" % [(x["what"], x["why"]) for x in desk["left_out"]], 2500)
        say("notes: %s" % desk["notes"])
        by = {x["iso3"]: x for x in desk["countries"]}

        r.section("2. The first engine's document, rebuilt from the warehouse")
        live = json.loads(s3.get_object(Bucket=LIVE, Key="data/global-markets.json")["Body"].read())
        mine = G.document(U.LEGACY, funds, live.get("composite_regime"), time.time(), now)
        keys_first = ["generated_at", "generated_at_unix", "version", "source", "elapsed_seconds", "n_etfs", "n_with_data", "n_with_err", "by_sym", "composite", "composite_regime",
                      "composite_signal", "regime_changed_from_prior", "history_60d"]
        check(list(mine)[:14] == keys_first and set(live) <= set(mine) | {"desk"}, "every key of the live document is in the rebuilt one: %s" % sorted(set(live) - set(mine)))
        worst, same_day, lines2 = 0.0, 0, []
        for sym, lv in (live.get("by_sym") or {}).items():
            mv = mine["by_sym"].get(sym) or {}
            if lv.get("last_date") == mv.get("last_date"):
                same_day += 1
                for k in ("ret_5d", "ret_20d", "ret_60d", "ret_ytd", "vol_60d_ann_pct"):
                    if lv.get(k) is not None and mv.get(k) is not None:
                        worst = max(worst, abs(lv[k] - mv[k]))
            lines2.append("%s live %s %s/%s/%s/%s | rebuilt %s %s/%s/%s/%s" % (sym, lv.get("last_date"), lv.get("ret_5d"), lv.get("ret_20d"), lv.get("ret_60d"), lv.get("ret_ytd"),
                                                                              mv.get("last_date"), mv.get("ret_5d"), mv.get("ret_20d"), mv.get("ret_60d"), mv.get("ret_ytd")))
        for i in range(0, len(lines2), 3):
            say(" || ".join(lines2[i:i + 3]))
        say("live keys of one fund: %s | missing in the rebuilt: %s" % (sorted(live["by_sym"]["SPY"]), sorted(set(live["by_sym"]["SPY"]) - set(mine["by_sym"]["SPY"]))))
        check(mine["n_with_data"] == 15 and set(live["by_sym"]["SPY"]) <= set(mine["by_sym"]["SPY"]), "all fifteen funds rebuilt, with every field the live rows carry")
        check(same_day == 0 or worst <= 0.25, "funds on the same last day as the live document: %d; largest difference in any return or volatility figure: %.2f points" % (same_day, worst))
        say("regime live %s (%s) | rebuilt %s (%s)" % (live.get("composite_regime"), live.get("composite_signal"), mine["composite_regime"], mine["composite_signal"]))

        r.section("3. Stocks")
        say("states: %s | booming %s | dumping %s | jumped today %s | dumped today %s" % (desk["counts"], desk["lists"]["booming"], desk["lists"]["dumping"], desk["lists"]["jumped"], desk["lists"]["dumped"]))
        say("world: %s" % {k: desk["world"].get(k) for k in ("sym", "date", "usd", "state")} if desk.get("world") else "world: not priced")
        say("benchmarks: %s" % [(b["sym"], b["usd"].get("1W"), b["usd"].get("1M"), b["usd"].get("YTD"), b["state"]) for b in desk["benchmarks"]])
        say("regions: %s" % [(x["id"], x["n"], x["avg"].get("1W"), x["avg"].get("1M"), x["avg"].get("YTD")) for x in desk["regions"]])
        rows = [x for x in desk["countries"] if x.get("stock")]
        table = []
        for x in sorted(rows, key=lambda x: -(x["stock"]["usd"].get("1M") or -999)):
            s = x["stock"]
            table.append("%s %s %s 1D %s 1W %s 1M %s 3M %s YTD %s 1Y %s | loc 1M %s | %s%s" % (
                x["iso2"], s["basis"][:3], s.get("sym") or "-", s["usd"].get("1D"), s["usd"].get("1W"), s["usd"].get("1M"), s["usd"].get("3M"), s["usd"].get("YTD"), s["usd"].get("1Y"),
                (s.get("loc") or {}).get("1M"), s.get("state") or "not rated", (" (%s)" % s["date"]) if s["date"] != desk["as_of"]["stocks"] else ""))
        for i in range(0, len(table), 3):
            say("   ".join(table[i:i + 3]), 900)
        gaps = []
        for x in rows:
            s = x["stock"]
            if s["basis"] == "index" and s.get("fund"):
                for w in ("1M", "3M", "1Y"):
                    a, b = s["usd"].get(w), s["fund"]["usd"].get(w)
                    if a is not None and b is not None:
                        gaps.append((abs(a - b), x["iso2"], w, a, b))
        gaps.sort(reverse=True)
        med = sorted(g[0] for g in gaps)[len(gaps) // 2] if gaps else None
        say("an index turned into dollars against the country's own fund: %d comparisons, median gap %.2f points; the widest: %s" % (len(gaps), med or 0, [(g[1], g[2], g[3], g[4]) for g in gaps[:10]]))
        check(med is not None and med < 3.0, "the dollar index and the fund tell the same story (median gap %.2f points over 1M / 3M / 1Y)" % (med or 99))
        unrated = [(x["iso2"], x["stock"]["state_why"][:90]) for x in rows if not x["stock"].get("state")]
        say("not rated: %s" % unrated, 2500)
        for iso3 in desk["lists"]["booming"][:6] + desk["lists"]["dumping"][:6]:
            say("  %s %s: %s" % (iso3, by[iso3]["stock"]["state"], by[iso3]["stock"]["state_why"]), 500)
        jp = by["JPN"]["stock"]
        ok = all(abs(((1 + jp["loc"][w] / 100) * (1 + by["JPN"]["fx"]["chg"][w] / 100) - 1) * 100 - jp["usd"][w]) < 0.6 for w in ("1W", "1M", "3M", "1Y") if w in jp["loc"] and w in by["JPN"]["fx"]["chg"])
        check(ok, "Japan in dollars is the Nikkei carried by the yen: local %s, yen %s, dollars %s" % (jp["loc"], by["JPN"]["fx"]["chg"], jp["usd"]))
        say("currencies: %s" % [(x["iso2"], x["fx"]["pair"], x["fx"]["usd_per"], x["fx"]["chg"].get("1W"), x["fx"]["chg"].get("1Y")) for x in desk["countries"] if x.get("fx")], 3000)

        r.section("4. Bonds, sovereign CDS, SovCISS and CISS")
        bonds = [x for x in desk["countries"] if x.get("bond")]
        say("10-year yields: %d countries; %d with a daily series; late %s" % (len(bonds), sum(1 for x in bonds if x["bond"].get("date")), [x["iso3"] for x in bonds if x["bond"].get("late")]))
        tab = ["%s %.2f%% %s 1D %s 1W %s 1M %s 3M %s 1Y %s [%s%s] cb %s %s" % (x["iso3"], x["bond"]["y10"], x["bond"].get("date"), x["bond"]["chg"].get("1D"), x["bond"]["chg"].get("1W"),
                                                                             x["bond"]["chg"].get("1M"), x["bond"]["chg"].get("3M"), x["bond"]["chg"].get("1Y"), (x["bond"].get("src") or "")[:22],
                                                                             ", n%s" % x["bond"].get("n"), x["bond"].get("cb_rate"), x["bond"].get("rating")) for x in bonds if x["bond"].get("y10") is not None]
        for i in range(0, len(tab), 3):
            say("   ".join(tab[i:i + 3]), 900)
        sov = json.loads(s3.get_object(Bucket=LIVE, Key=W.SOVEREIGN_KEY)["Body"].read())
        rep = {U.iso3_of(c.get("country")): c.get("yield_10y_pct") for c in sov.get("countries") or []}
        far = [(x["iso3"], x["bond"]["y10"], rep.get(x["iso3"])) for x in bonds if rep.get(x["iso3"]) is not None and x["bond"].get("y10") is not None and abs(x["bond"]["y10"] - rep[x["iso3"]]) > 0.25]
        check(len(far) <= 3, "the daily series and the reported table agree on the level within a quarter point, except: %s" % far)
        cds = [x for x in desk["countries"] if x.get("cds")]
        say("sovereign CDS: %d countries (%d reported day by day, %d measured from prints, %d outside the stock list); late %s" % (
            len(cds), sum(1 for x in cds if x["cds"]["src"] == "reported"), sum(1 for x in cds if x["cds"].get("measured")), sum(1 for x in cds if x.get("sovereign_only")),
            [x["iso3"] for x in cds if x["cds"].get("late")]))
        tab = ["%s %s %sbp 1W %s 1M %s%s" % (x["iso3"], x["cds"]["src"][:4], x["cds"]["bp"], x["cds"]["chg"].get("1W"), x["cds"]["chg"].get("1M"),
                                            (" | prints %s on %s" % (x["cds"]["measured"]["bp"], x["cds"]["measured"].get("date"))) if x["cds"].get("measured") and x["cds"]["src"] == "reported" else "") for x in cds]
        for i in range(0, len(tab), 5):
            say("   ".join(tab[i:i + 5]), 900)
        ciss = [x for x in desk["countries"] if x.get("ciss")]
        say("SovCISS: %s" % [(x["iso2"], x["ciss"]["sov"]["v"], x["ciss"]["sov"]["date"], x["ciss"]["sov"].get("pctile"), "ended" if x["ciss"]["sov"].get("ended") else "") for x in ciss if x["ciss"].get("sov")], 2500)
        say("CISS: %s" % [(x["iso2"], x["ciss"]["sys"]["v"], x["ciss"]["sys"]["date"]) for x in ciss if x["ciss"].get("sys")], 2000)
        check(cov["with_sovciss"] >= 11 and cov["with_ciss"] >= 13 and cov["with_bond"] >= 40 and cov["with_cds"] >= 40,
              "layers: %d yields, %d CDS, %d SovCISS (eleven current), %d CISS" % (cov["with_bond"], cov["with_cds"], cov["with_sovciss"], cov["with_ciss"]))

        r.section("5. Companies")
        lead = [x for x in desk["countries"] if x.get("leaders")]
        say("baskets: %s" % [(x["iso2"], x["leaders"]["n"], x["leaders"]["listed"], x["leaders"]["basket"]) for x in lead], 5000)
        pairs = []
        for x in lead:
            s = x["stock"]
            for w in ("1D", "1W", "1M"):
                a, b = x["leaders"]["basket"].get(w), (s.get("loc") or (s["usd"] if s.get("index_ccy") == "USD" or x["ccy"] == "USD" else {})).get(w) if s["basis"] == "index" else None
                if a is not None and b is not None:
                    pairs.append((abs(a - b), x["iso2"], w, a, b))
        pairs.sort(reverse=True)
        med = sorted(p[0] for p in pairs)[len(pairs) // 2] if pairs else None
        say("basket of the largest companies against the index in its own currency: %d comparisons, median gap %.2f points; the widest: %s" % (len(pairs), med or 0, [(p[1], p[2], p[3], p[4]) for p in pairs[:12]]))
        check(med is not None and med < 1.5, "the baskets move with their indexes (median gap %.2f points over 1D / 1W / 1M)" % (med or 99))
        for iso3 in ("USA", "JPN", "KOR", "DEU", "BRA", "GBR", "IND", "HKG"):
            ld = (by[iso3].get("leaders") or {}).get("lead", {}).get("1W")
            if ld:
                say("  %s week: up %s | down %s" % (iso3, [(v["n"][:22], v["r"], v["c"]) for v in ld["up"][:4]], [(v["n"][:22], v["r"], v["c"]) for v in ld["down"][:4]]), 700)
        d0 = docs["JPN"]["leaders"]
        say("Japan's document: %d companies, days %s vs %s; adjusted rows %s; first three %s" % (len(d0["rows"]), d0["day"], d0["earlier"], [(x["s"], x["adj"]) for x in d0["rows"] if x.get("adj")][:6],
                                                                                              [(x["s"], x["n"][:20], x["w"], x["cap_usd"], x["r"]) for x in d0["rows"][:3]]))
        say("sectors of Japan: %s" % [(s["sec"], s["w"], s["r"].get("1W"), s["c"].get("1W")) for s in d0["sectors"][:8]])
        adj = [(k, x["s"], x["adj"]) for k, d in docs.items() for x in (d.get("leaders") or {}).get("rows", []) if x.get("adj")]
        say("rows whose move came from market value, not price (a split or a change of unit): %d: %s" % (len(adj), adj[:25]))

        r.section("6. What was behind the moves")
        kinds = {w: {} for w in ("1D", "1W", "1M")}
        for x in desk["countries"]:
            for w, v in (x.get("why") or {}).items():
                k = "quiet" if v["quiet"] else (v["lead"] or "none stands out")
                kinds[w][k] = kinds[w].get(k, 0) + 1
        say("what leads, by window: %s" % kinds)
        movers = sorted([x for x in rows if x.get("why", {}).get("1W")], key=lambda x: -abs(x["stock"]["usd"].get("1W") or 0))[:8]
        for x in movers:
            v = x["why"]["1W"]
            say("  %s week %+.1f%%: %s" % (x["name"], v["r"], v["first"]), 700)
            say("     then: %s" % " | ".join("%s %.2f" % (d["k"], d["s"]) for d in v["drivers"]), 400)
            say("     events %s | headlines %d: %s" % ([(e["d"], e["ev"][:30], e.get("a"), e.get("e")) for e in v["events"][:3]], v["n_headlines"], [h["t"][:70] for h in v["headlines"][:2]]), 900)
        for iso3 in desk["lists"]["booming"][:3] + desk["lists"]["dumping"][:3]:
            v = by[iso3].get("why", {}).get("1M")
            if v:
                say("  %s month %+.1f%%: %s" % (by[iso3]["name"], v["r"], v["first"]), 700)
        n_ev = sum(len((d.get("events") or {}).get("released") or []) for d in docs.values())
        n_hd = sum(len(d.get("headlines") or []) for d in docs.values())
        say("dated releases kept: %d; ahead: %d; headlines kept: %d; countries with headlines: %d" % (n_ev, sum(len((d.get("events") or {}).get("ahead") or []) for d in docs.values()), n_hd,
                                                                                                    sum(1 for d in docs.values() if d.get("headlines"))))
        say("headline counts: %s" % sorted(((len(d.get("headlines") or []), k) for k, d in docs.items()), reverse=True)[:25])
        check(cov["with_why"] >= 40 and n_ev > 100, "%d markets carry a reading of their move; %d dated releases stand behind them" % (cov["with_why"], n_ev))
        blob = (json.dumps(desk) + json.dumps(docs)).lower()
        check('"isin' not in blob and '"cusip' not in blob and '"figi' not in blob and "apikey" not in blob, "no security identifier and no key in anything that would be published")

        r.section("7. When the banks are written")
        for key in (W.price_key("^N225"), W.price_key("^GDAXI"), W.price_key("^GSPC"), W.price_key("^BVSP"), W.price_key("USDJPY"), W.fund_key("EWJ"), W.TODAY_KEY,
                    W.PROFILE_ROOT + "part-0/daily/%s.csv.gz" % desk["as_of"]["companies"], W.WORLD_KEY, W.SOVEREIGN_KEY, W.CISS_KEY, W.CDS_KEY,
                    W.CALENDAR_ROOT + now.strftime("%Y-%m") + ".json.gz", W.NEWS_ROOTS[0][1] + desk["as_of"]["companies"] + ".json.gz", W.YIELD_ROOT + "de-10y-bbk.json"):
            try:
                h = s3.head_object(Bucket=LIVE, Key=key)
                say("%s written %s UTC" % (key[len("data/"):][:70], h["LastModified"].strftime("%a %m-%d %H:%M")), 200)
            except Exception as e:                          # noqa: BLE001
                say("%s: %s" % (key, type(e).__name__), 200)

        for name, doc in [("desk", desk)] + [("country-" + k, docs[k]) for k in ("JPN", "DEU", "BRA") if k in docs]:
            raw = gzip.compress(json.dumps(doc, separators=(",", ":"), sort_keys=True).encode(), 9)
            b64 = base64.b64encode(raw).decode()
            r.lines.append("<!-- FIXTURE %s %d bytes" % (name, len(raw)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), seconds=round(took, 1), markets=cov["with_stocks"], countries=cov["countries"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("DRY RUN: the engine builds from the warehouse alone; nothing written, nothing invoked, nothing sent")


if __name__ == "__main__":
    main()
