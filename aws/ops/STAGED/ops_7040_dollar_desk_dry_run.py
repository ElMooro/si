#!/usr/bin/env python3
"""ops 7040 - DRY RUN of justhodl-dollar-desk on the runner, against the live warehouse.  READ-ONLY.

The engine's own modules are imported from the repo and run on the live price bank through a bucket wrapper that
refuses every write.  Nothing is deployed, invoked or written.  It prints what the desk would say, checks it, and
embeds the documents (FIXTURE blocks) so the page can be built and tested against real figures.
Re-runnable.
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
SRC = ROOT / "aws" / "lambdas" / "justhodl-dollar-desk" / "source"
NAME = "ops_7040_dollar_desk_dry_run"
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


def pctl(values, p):
    v = sorted(values)
    return v[min(len(v) - 1, int(len(v) * p))] if v else None


def main():
    import boto3
    from ops_report import report
    sys.path.insert(0, str(SRC))
    import dw_desk as D
    import dw_universe as U
    import dw_warehouse as W
    import gm_math as M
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

        r.heading("7040 - the Dollar desk's engine, dry run on the live warehouse, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The run")
        store = W.Store(ReadOnly(s3), LIVE)
        logs = []
        t0 = time.time()
        built = D.build(store, now, log=logs.append)
        took = time.time() - t0
        desk, docs = built["desk"], built["currencies"]
        body = json.dumps(desk, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
        doc_bytes = sum(len(json.dumps(d, separators=(",", ":"), ensure_ascii=False, allow_nan=False)) for d in docs.values())
        say("; ".join(logs))
        say("%.1f s, %d objects read, peak memory %.0f MB; desk %.0f KB (%.0f compressed), %d currency documents %.1f MB; %d wanted series are not in the bank (the second direction of a pair, mostly)" % (
            took, store.reads, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, len(body) / 1024, len(gzip.compress(body)) / 1024, len(docs), doc_bytes / 1e6, len(store.missing)))
        c = desk["counts"]
        check(took < 120 and c["currencies"] >= 110 and c["countries_with_a_quote"] >= 150 and resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0 < 600,
              "%d currencies cover %d of %d countries (%d blank); as of %s, gold %s" % (c["currencies"], c["countries_with_a_quote"], c["countries"], c["countries_blank"], desk["as_of"]["currencies"], desk["as_of"]["gold"]))
        say("how the countries are drawn: %s" % c["by_how"])
        say("left out: %s" % [(x["ccy"], x["why"][:70]) for x in desk["left_out"]])
        say("blank: %s" % [(x["iso3"], x["ccy"]) for x in desk["blank"]])

        r.section("2. Gold and the dollar")
        g = desk["gold"]
        say("gold spot %s on %s: %s; state %s (%s); largest day of the year %s" % (g["spot"]["last"], g["spot"]["date"], g["spot"]["chg"], g["spot"]["state"], g["spot"]["why"], g["spot"]["big_day"]))
        say("gold future %s" % g["future"])
        dxy = desk["dollar"].get("dxy")
        say("the dollar index rebuilt: %s" % ({k: dxy[k] for k in ("last", "date", "chg", "state", "why", "legs")} if dxy else desk["dollar"].get("dxy_missing")))
        say("the dollar against the median currency: %s" % desk["dollar"]["against_all"])
        for sym in ("DX-Y.NYB", "^DXY", "DXY", "DXUSD", "^NYICDX", "DX"):
            try:
                s = W.weekday_series(store.get(W.price_key(sym)))
                if s:
                    back = dict(s)
                    mine = dict(zip(docs["USD"]["daily"]["d"], docs["USD"]["daily"]["usd_per"]))
                    common = sorted(set(back) & set(mine))[-250:]
                    gaps = sorted(abs(mine[d] / back[d] - 1.0) * 100 for d in common)
                    say("the bank's own %s: %d closes to %s, last %s; the rebuilt index against it over %d days: median gap %.3f%%, worst %.3f%%" % (
                        sym, len(s), s[-1][0], s[-1][1], len(common), gaps[len(gaps) // 2] if gaps else -1, gaps[-1] if gaps else -1))
            except Exception:
                pass
        try:
            dsd = store.get("data/ciss-dollar-shortage.json")
            ser = (dsd.get("series") or {}).get("AUX_EURUSD") or {}
            ecb = {str(d)[:10]: float(v) for d, v in zip(ser.get("d") or [], ser.get("v") or []) if isinstance(v, (int, float))}
            eur = dict(zip(docs["EUR"]["daily"]["d"], docs["EUR"]["daily"]["usd_per"]))
            common = sorted(set(ecb) & set(eur))[-250:]
            gaps = sorted(abs(eur[d] / ecb[d] - 1.0) * 100 for d in common)
            if gaps:
                check(gaps[len(gaps) // 2] < 0.6, "the bank's EURUSD against the ECB's reference rate on %d days to %s: median gap %.2f%%, nine in ten within %.2f%%, worst %.2f%% (the ECB fixes at 14:15 Frankfurt, the bank closes with New York)" % (
                    len(common), common[-1], gaps[len(gaps) // 2], gaps[int(len(gaps) * 0.9)], gaps[-1]))
            else:
                say("no day in common with the ECB's reference rate (%d ECB days)" % len(ecb))
        except Exception as exc:
            say("the ECB comparison could not be made: %s: %s" % (type(exc).__name__, str(exc)[:160]))

        r.section("3. The states")
        rows = desk["currencies"]
        by = {x["ccy"]: x for x in rows}
        for layer, label in (("usd", "against the dollar"), ("gold", "against gold")):
            st = c["states"][layer]
            say("%s - currencies %s | countries %s" % (label, st["currencies"], st["countries"]))
            have = [x for x in rows if x.get(layer) and not (layer == "usd" and x.get("is_dollar"))]
            for w in ("1D", "1W", "1M", "3M", "1Y"):
                mv = [x[layer]["chg"][w] for x in have if w in x[layer]["chg"]]
                b = desk["breadth"][layer][w]
                say("  %s: up %d, down %d, flat %d of %d; tenth / quarter / median / three quarters / nine tenths: %s" % (w, b["up"], b["down"], b["flat"], b["n"], [round(pctl(mv, p), 2) for p in (0.1, 0.25, 0.5, 0.75, 0.9)]))
            for key in ("pumping", "dumping", "steady", "rising", "falling", "mixed"):
                names = desk["lists"][layer][key]
                say("  %s (%d): %s" % (key, len(names), " ".join("%s %+.1f/%+.1f" % (k, by[k][layer]["chg"].get("1M", 0), by[k][layer]["chg"].get("3M", 0)) for k in names[:40])))
            not_rated = [x["ccy"] for x in have if not x[layer]["state"]]
            say("  not rated: %s" % not_rated)
        fixed = sorted(x["ccy"] for x in rows if x.get("usd") and x["usd"].get("fixed"))
        say("fixed or official (%d): %s" % (len(fixed), " ".join("%s(%s,%s)" % (k, by[k]["usd"]["flat_days"], by[k]["usd"]["width52"]) for k in fixed)))
        say("notes: %s" % desk["notes"], 3000)
        say("held back: %s" % [(x["ccy"], x["held_back"]) for x in rows if x.get("held_back")])

        r.section("4. Checks on every row")
        bad = []
        for x in rows:
            if x.get("is_dollar"):
                continue
            u, gv = x["usd"], x.get("gold")
            if abs(x["per_usd"] * x["usd_per"] - 1.0) > 1e-4:
                bad.append("%s: per_usd times usd_per is not 1" % x["ccy"])
            if set(u["chg"]) - set(M.WINDOWS):
                bad.append("%s: a window that is not one of the seven" % x["ccy"])
            if any(abs(v) > 95 for v in u["chg"].values()):
                bad.append("%s: a move over 95%%: %s" % (x["ccy"], u["chg"]))
            if gv:
                want = desk["gold"]["spot"]["last"] * x["per_usd"]
                if abs(gv["px"] / want - 1.0) > 2e-3:
                    bad.append("%s: gold in the currency %s is not gold in dollars times the quote %s" % (x["ccy"], gv["px"], want))
                for w in ("1M", "3M", "1Y"):
                    if w in gv["chg"] and w in u["chg"] and w in by["USD"]["gold"]["chg"]:
                        chained = ((1 + u["chg"][w] / 100.0) * (1 + by["USD"]["gold"]["chg"][w] / 100.0) - 1) * 100.0
                        if abs(chained - gv["chg"][w]) > 0.6:
                            bad.append("%s %s: against gold %.2f is not its move against the dollar carried by the dollar's against gold %.2f" % (x["ccy"], w, gv["chg"][w], chained))
            else:
                bad.append("%s: no gold measurement" % x["ccy"])
            if not u["state"]:
                bad.append("%s: not rated against the dollar (%s)" % (x["ccy"], u["why"]))
        check(len(bad) <= 3, "every row adds up: quote directions, the seven windows, gold in each currency = gold in dollars times its quote, a move against gold = the move against the dollar carried by the dollar's own (%d rows; %d exceptions: %s)" % (len(rows), len(bad), bad[:6]))
        listed = {layer: [k for v in desk["lists"][layer].values() for k in v] for layer in ("usd", "gold")}
        check(all(len(v) == len(set(v)) for v in listed.values()) and "USD" not in listed["usd"] and "USD" in listed["gold"], "each rated currency is on one list: %d against the dollar, %d against gold (the dollar itself only against gold)" % (len(listed["usd"]), len(listed["gold"])))
        cby = {x["iso3"]: x for x in desk["countries"]}
        check(len(cby) == 184 and all((x["ccy"] in by) != ("why_blank" in x) for x in desk["countries"]), "184 countries, each either drawn by a currency on the desk or blank with its reason")
        text = body.decode()
        check(not re.search(r'"(isin|cusip|figi|sedol)', text, re.I) and "\x40" not in text and "api_key" not in text.lower(), "nothing in the desk's document that should not be published")
        big = sorted(((abs(x["usd"]["big_day"][1]), x["ccy"], x["usd"]["big_day"]) for x in rows if x.get("usd") and x["usd"].get("big_day") and not x.get("is_dollar")), reverse=True)[:14]
        say("the largest one-day moves of the last year, as the desk keeps them: %s" % [(k, d) for _, k, d in big])
        jumps = sorted(((abs(x["usd"]["chg"].get("1D", 0)), x["ccy"], x["usd"]["chg"].get("1D"), x["usd"]["z1d"]) for x in rows if x.get("usd") and not x.get("is_dollar")), reverse=True)[:10]
        say("the largest moves of the last session (currency, percent, in its own sigmas): %s" % [(k, v, z) for _, k, v, z in jumps])
        sample = {k: {"pair": by[k]["pair"], "quote": by[k]["quote"], "usd": {w: by[k]["usd"]["chg"].get(w) for w in ("1D", "1W", "1M", "3M", "1Y")}, "state": by[k]["usd"]["state"],
                      "gold": {w: by[k]["gold"]["chg"].get(w) for w in ("1W", "1M", "3M", "1Y")}, "gold_state": by[k]["gold"]["state"], "gold_px": by[k]["gold"]["px"]}
                  for k in ("EUR", "JPY", "GBP", "CNY", "INR", "BRL", "TRY", "ARS", "NGN", "EGP", "RUB", "ZAR", "CHF", "MXN") if k in by}
        for k, v in sample.items():
            say("  %s %s" % (k, json.dumps(v)))

        for name, doc in [("desk", desk)] + [("currency-" + k, docs[k]) for k in ("JPY", "EUR", "TRY", "USD") if k in docs]:
            raw = gzip.compress(json.dumps(doc, separators=(",", ":"), sort_keys=True).encode(), 9)
            b64 = base64.b64encode(raw).decode()
            r.lines.append("<!-- FIXTURE %s %d bytes" % (name, len(raw)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("FIXTURE-END -->")
        r.kv(failed_checks=len(fails), seconds=round(took, 1), currencies=c["currencies"], countries=c["countries_with_a_quote"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("DRY RUN: nothing was deployed, invoked or written")


if __name__ == "__main__":
    main()
