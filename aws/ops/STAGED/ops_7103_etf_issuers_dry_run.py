"""ops 7103 - dry run of justhodl-etf-issuers on the runner. Read-only, re-runnable: the bank's own code asks each
issuer for eight of its funds and reads the files in memory; nothing is written and no function is invoked.

Checks: each issuer's list of funds; each issuer answers and its files are read; what the lines are (every asset
class); what a fund's lines are worth against its weights; no identifier in any row; how long a whole run would take.
"""
from collections import Counter
from pathlib import Path
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-issuers" / "source"))
NAME = "ops_7103_etf_issuers_dry_run"
MASKS = [(re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"), "[address]"), (re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}[0-9]\b"), "[id12]"),
         (re.compile(r"\b(?=[A-Z0-9]*[0-9][A-Z0-9]*[0-9][A-Z0-9]*[0-9])(?=[A-Z0-9]*[A-Z])[A-Z0-9]{8}[0-9]\b"), "[id9]"), (re.compile(r"\b[0-9a-fA-F]{20,}\b"), "[hex]")]
PER_ISSUER = 8


def clean(text):
    text = str(text)
    for rx, to in MASKS:
        text = rx.sub(to, text)
    return text


def main():
    from ops_report import report
    import lambda_function as L
    E = L.E
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1100])
            if not ok:
                fails.append(text)
            return ok

        r.heading("1. The issuers' lists")
        uni = L.universe()
        say("funds by family, from FMP's profile file: %s" % {k: len(v) for k, v in sorted(uni.items())})
        for k, v in sorted(uni.items()):
            say("  %-12s %s" % (k, v[:14]))

        r.heading("2. The run (in memory): %d funds an issuer" % PER_ISSUER)
        t0 = time.time()
        out = L.run({"dry_run": True, "keep": True, "cap": PER_ISSUER}, None)
        secs = time.time() - t0
        held = out.get("holdings") or {}
        for src, rep in (out.get("sources") or {}).items():
            say("%-12s %s" % (src, json.dumps(rep)))
        say("on file after this run (in memory): %s" % json.dumps(out.get("on_file"))[:1500])
        want = ("ssga", "globalx", "kraneshares", "proshares", "ark", "yieldmax", "innovator", "firsttrust", "vaneck", "vanguard")
        for src in want:
            rep = (out.get("sources") or {}).get(src) or {}
            check((rep.get("read_now") or 0) >= 1, "%s: %s funds listed, %s asked, %s read, newest day %s; not read: %s" % (L.ISSUER[src], rep.get("funds_listed"), rep.get("asked_now"), rep.get("read_now"),
                                                                                                                rep.get("newest_day"), rep.get("errors") or rep.get("status")))

        r.heading("3. What the files hold")
        by_issuer = {}
        for t, d in held.items():
            by_issuer.setdefault(d["issuer"], []).append(t)
        ids = 0
        for issuer, tickers in sorted(by_issuer.items()):
            for t in sorted(tickers, key=lambda x: -held[x]["worth"])[:3]:
                d = held[t]
                cls = Counter()
                for x in d["rows"]:
                    cls[x["cls"] + ((" / " + x["sub"]) if x.get("sub") else "")] += 1
                say("%s %s (%s): as of %s, %d lines worth $%.2fbn, weights add to %.1f; net assets %s; lines %s" % (
                    issuer, t, d["source"], d["as_of"], d["n"], d["worth"] / 1e9, d["weights"], ("$%.2fbn" % (d["net_assets"] / 1e9)) if d.get("net_assets") else None, dict(cls.most_common(6))))
                for x in sorted(d["rows"], key=lambda x: -(x.get("mv") or x.get("exp") or 0))[:3]:
                    say("      %s" % json.dumps(x)[:330])
            for t in tickers:
                blob = json.dumps(held[t]["rows"])
                ids += len(re.findall(r'"(?:cusip|isin|sedol|figi)"', blob, re.I))
                ids += sum(1 for w in re.findall(r"\b[A-Z0-9]{9}\b", blob) if E.id_shaped(w) and not w.isdigit())
        classes = Counter()
        dollars = Counter()
        for d in held.values():
            for x in d["rows"]:
                k = x["cls"] + ((" / " + x["sub"]) if x.get("sub") else "")
                classes[k] += 1
                dollars[k] += x.get("mv") or 0
        say("what the lines are, all funds read: %s" % {k: (n, round(dollars[k] / 1e9, 1)) for k, n in classes.most_common()})
        check(classes.get("Equity", 0) > 500 and sum(n for k, n in classes.items() if k.startswith("Fixed Income")) > 200 and classes.get("Cash", 0) >= 5,
              "the files hold every asset class: %d stock lines, %d bond lines, %d cash lines, %d swaps, %d options, %d futures" % (
                  classes.get("Equity", 0), sum(n for k, n in classes.items() if k.startswith("Fixed Income")), classes.get("Cash", 0), classes.get("Swaps", 0), classes.get("Options", 0), classes.get("Futures", 0)))
        other = classes.get("Other", 0)
        check(other <= 0.08 * max(1, sum(classes.values())), "lines the readers could not name: %d of %d" % (other, sum(classes.values())))
        by_iss = {}
        for d in held.values():
            for x in d["rows"]:
                if x["cls"] == "Other":
                    e = by_iss.setdefault(d["issuer"], [0, 0.0, []])
                    e[0] += 1
                    e[1] += x.get("mv") or 0.0
                    if len(e[2]) < 9:
                        e[2].append("%s (%s)" % (x.get("n"), d["fund"]))
        for iss, (n_o, usd_o, names_o) in sorted(by_iss.items(), key=lambda kv: -kv[1][1]):
            say("lines called Other, %-12s %5d lines, $%.2fbn: %s" % (iss, n_o, usd_o / 1e9, names_o))
        stale = sorted((d["as_of"], d["fund"], d["issuer"]) for d in held.values() if d["issuer"] != "Vanguard" and d["as_of"] < max(x["as_of"] for x in held.values() if x["issuer"] == d["issuer"]))
        say("funds whose file is older than their issuer's newest: %s" % stale[:20])
        check(ids == 0, "no identifier column and no identifier-shaped word in any row (%d found)" % ids)
        whole = [d for d in held.values() if 95 <= d["weights"] <= 105]
        check(len(whole) >= 0.6 * max(1, len(held)), "%d of %d funds' weights add to about 100" % (len(whole), len(held)))

        r.heading("4. A whole run")
        asked = sum((v.get("asked_now") or 0) for v in out["sources"].values())
        listed = sum((v.get("funds_listed") or 0) for v in out["sources"].values())
        reqs = sum((v.get("requests") or 0) for v in out["sources"].values())
        size = sum((v.get("bytes_read") or 0) for v in out["sources"].values())
        say("this run: %d funds asked of %d listed, %d requests, %.1f MB, %.0f s; by issuer seconds %s" % (asked, listed, reqs, size / 1e6, secs, {k: v.get("seconds") for k, v in out["sources"].items()}))
        est = sum((v.get("seconds") or 0) * (v.get("funds_listed") or 0) / max(1, v.get("asked_now") or 1) for k, v in out["sources"].items() if k != "vanguard")
        say("a whole run without Vanguard, at this pace: about %.0f s for %d funds, about %.0f MB" % (est, listed - (out["sources"].get("vanguard") or {}).get("funds_listed", 0), size / 1e6 * listed / max(1, asked)))
        check(est < 700, "a whole day's run fits in the function's time (about %.0f s of 900)" % est)
        r.kv(failed_checks=len(fails), funds_read=len(held), listed=listed, seconds=round(secs))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
