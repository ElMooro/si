#!/usr/bin/env python3
"""ops 7332 - read only, re-runnable: the fundamentals history engine's own code on a spread of the real store,
before the function exists.

Khalid, 2026-12-07 11:04 CT: "Continue with the fundamentals build" (item 5 of his 2026-12-06 21:50 CT list).

Nothing is asked of any provider; only the bucket is read; nothing is written; no function is run; no key is read.
About 330 of the 5,908 documents are read (every eighteenth by size, and a few named ones).

  1. the engine's run() itself against the real bucket, dry, for a few named companies: the reading path
  2. the builder over the spread: how many give a history, how deep, how long it takes
  3. each line: in how many company-years it has a value
  4. the gaps: where a company reports profit but the builder finds no revenue (and the like), which of the
     company's tags hold a figure for that year - the tags the builder's lists are missing
  5. splits: how many found, at which ratios, and what was seen and not taken
  6. beside the paid source's yearly statements (2022-2026): each line within 1, 5 and 10 percent, and the widest
     company-years

Company registration numbers and filing numbers are not printed.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fundamentals-history" / "source"))
NAME = "ops_7332_fundamentals_history_dry_run_and_score"
BUCKET = "justhodl-dashboard-live"
EVERY = 18
NAMED = ("AAPL", "MSFT", "TSLA", "CMG", "XOM", "BRK-B", "GOOGL", "META", "LLY", "V", "PG", "HD", "BAC", "GS", "CAT", "NEE", "PLD", "AMT", "MRK", "ORCL", "CRM", "AVGO", "SMCI", "PLTR")
GAPS = (("revenue", r"Revenue|Sales", "net_income"), ("net_income", r"^NetIncomeLoss|^ProfitLoss|^IncomeLoss", "revenue"),
        ("operating_income", r"OperatingIncomeLoss|IncomeLossFromOperations|IncomeLossFromContinuingOperationsBefore", "revenue"),
        ("capex", r"PaymentsToAcquire|PaymentsFor.*(Property|Capital|Construction)|CapitalExpenditure", "operating_cash_flow"),
        ("operating_cash_flow", r"NetCashProvidedByUsedInOperating", "net_income"), ("depreciation", r"Depreciation|Amortization", "operating_cash_flow"),
        ("cash", r"^Cash", "assets"), ("equity", r"StockholdersEquity|PartnersCapital|MembersEquity|^Equity", "assets"),
        ("eps_diluted", r"EarningsPerShare|IncomeLoss.*PerShare|PerOutstandingLimitedPartnershipUnit", "net_income"),
        ("shares_diluted", r"WeightedAverage.*(Shares|Units)", "net_income"))


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"\b\d{10}-\d{2}-\d{6}\b", "<accession>", text)
    text = re.sub(r"\bCIK\d{6,10}\b", "CIK<n>", text)
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return re.sub(r"\b0{2,}\d{4,8}\b", "<n>", text).replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    import fh_build as B
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    stamp = now.isoformat(timespec="seconds")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def read(key):
            body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body), len(body)

        r.heading("ops 7332 - fundamentals history: dry run on a spread of the real store (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the engine's own run, dry, for a few named companies")
        got = L.run(s3, now, {"dry_run": True, "tickers": list(NAMED[:8])}, log=lambda *a: None)
        check(got.get("refused") is None and got["run"]["read"] >= 6, "run(dry): %s; refused %s; %.1f s" % (got["run"], got.get("refused"), got["seconds"]))
        for t, row in sorted((got.get("shown") or {}).items()):
            r.log("   %s: %s" % (t, row if isinstance(row, str) else dict(zip(B.INDEX_COLUMNS, row))))

        r.section("2. the builder over a spread of the store")
        index, _ = read("data/xbrl-fundamentals-index.json")
        by_file = L.filers(index.get("tickers"))
        written = L._written(s3, L.RAW_PREFIX)
        keys = sorted((k for k in by_file if k in written), key=lambda k: -written[k][1])
        named = {t: k for k, ts in by_file.items() for t in ts if t in NAMED and k in written}
        sample = list(dict.fromkeys(keys[::EVERY] + [named[t] for t in NAMED if t in named]))
        docs, facts_of, whys, nbytes = {}, {}, Counter(), 0
        t_parse = t_build = 0.0
        for key in sample:
            a = time.time()
            try:
                facts, n = read(key)
            except Exception as e:  # noqa: BLE001
                whys["not read: " + type(e).__name__] += 1
                continue
            b = time.time()
            t = by_file[key][0]
            doc, why = B.build(facts, t, stamp)
            t_build += time.time() - b
            t_parse += b - a
            nbytes += n
            if doc is None:
                whys[why] += 1
                continue
            docs[t], facts_of[t] = doc, facts
        total = sum(written[k][1] for k in keys)
        depths = sorted(d["depth"]["years"] for d in docs.values())
        check(len(docs) >= 0.5 * len(sample), "%d documents read (%.0f MB of %.2f GB): a history from %d; middle depth %s fiscal years, deepest %s; %d with 10 years or more, %d with 15 or more; none from %s" % (
            len(sample), nbytes / 1e6, total / 1e9, len(docs), depths[len(depths) // 2] if depths else None, depths[-1] if depths else None,
            sum(1 for d in depths if d >= 10), sum(1 for d in depths if d >= 15), dict(whys)))
        r.log("read and parse %.1f s, build %.1f s; at that pace the whole store is %.0f s of building here" % (t_parse, t_build, t_build / max(1, nbytes) * total))
        sizes = sorted(len(gzip.compress(json.dumps(d, separators=(",", ":")).encode(), 6)) for d in docs.values())
        r.log("a company's history packed: middle %.1f KB, largest %.1f KB; the whole store about %.0f MB" % (sizes[len(sizes) // 2] / 1e3, sizes[-1] / 1e3, sum(sizes) / len(sizes) * len(keys) * len(docs) / len(sample) / 1e6))
        newest = Counter(d["depth"]["last_end"][:7] for d in docs.values())
        r.log("newest period by month: %s" % sorted(newest.items())[-8:])
        restated = sum(d["depth"]["restated"] for d in docs.values())
        cells = sum(d["depth"]["cells"] for d in docs.values())
        r.log("cells %s, of which changed by a later filing %s (%.1f%%)" % (format(cells, ","), format(restated, ","), 100.0 * restated / max(1, cells)))

        r.section("3. each line: company-years with a value")
        years_all = sum(len(d["years"]) for d in docs.values())
        quarters_all = sum(len(d["quarters"]) for d in docs.values())
        for item in B.ITEMS:
            k = item["key"]
            ny = sum(1 for d in docs.values() for c in (d["items"].get(k) or {}).get("y") or [] if c)
            nq = sum(1 for d in docs.values() for c in (d["items"].get(k) or {}).get("q") or [] if c)
            nc = sum(1 for d in docs.values() if k in d["items"])
            wy = sum(len((d["items"].get(k) or {}).get("yd") or []) for d in docs.values())
            r.log("   %-26s companies %3d of %d; years %5.1f%% (%d worked out); quarters %5.1f%%" % (k, nc, len(docs), 100.0 * ny / max(1, years_all), wy, 100.0 * nq / max(1, quarters_all)))

        r.section("4. the gaps: a company's own tags that hold a figure where the builder found none")
        for line, pattern, anchor in GAPS:
            rx = re.compile(pattern)
            best, any_tag, holes, firms = Counter(), Counter(), 0, set()
            stock = B.BY_KEY[line]["kind"] == "stock"
            for t, d in docs.items():
                mine, base = (d["items"].get(line) or {}).get("y") or [None] * len(d["years"]), (d["items"].get(anchor) or {}).get("y") or [None] * len(d["years"])
                missing = [i for i in range(len(d["years"])) if base[i] and not mine[i]]
                if not missing:
                    continue
                gaap = (facts_of[t].get("facts") or {}).get("us-gaap") or {}
                cands = {}
                for tag, node in gaap.items():
                    if not rx.search(tag):
                        continue
                    for unit, rows in ((node or {}).get("units") or {}).items():
                        if unit != B.BY_KEY[line]["unit"]:
                            continue
                        for o in rows:
                            if o.get("form") in B.DOMESTIC and isinstance(o.get("val"), (int, float)) and o.get("end"):
                                cands.setdefault(tag, {})[(o.get("start"), o["end"])] = o["val"]
                for i in missing:
                    y = d["years"][i]
                    here = {}
                    for tag, per in cands.items():
                        for (s, e), v in per.items():
                            if e == y["end"] and ((stock and not s) or (not stock and s and abs(B._o(s) - B._o(y["start"])) <= 8)):
                                here[tag] = v
                    holes += 1
                    if here:
                        firms.add(t)
                        best[max(here, key=lambda k: abs(here[k]))] += 1
                        for tag in here:
                            any_tag[tag] += 1
            r.log("%s: %d company-years with %s and without it; a tag of the company's holds a figure in %d of them (%d companies)" % (line, holes, anchor, sum(best.values()), len(firms)))
            if best:
                r.log("   the largest such tag, by company-years: %s" % best.most_common(14))
                r.log("   any such tag: %s" % any_tag.most_common(14))

        r.section("5. splits")
        ratios, loose = Counter(), []
        for t, d in docs.items():
            for e in d["splits"]:
                ratios[round(e["ratio"], 4)] += 1
            for e in B.split_events(B.Book(facts_of[t]), every=True):
                if not e["taken"]:
                    loose.append((t, e["after"], e["by"], round(e["ratio"], 4), e["periods"], e["backed_by_eps"]))
        r.log("%d companies of %d with a split; %d splits; by ratio %s" % (sum(1 for d in docs.values() if d["splits"]), len(docs), sum(ratios.values()), sorted(ratios.items(), key=lambda kv: -kv[1])[:24]))
        r.log("seen and not taken (%d): %s" % (len(loose), loose[:40]))
        for t in ("TSLA", "CMG", "AAPL"):
            if t in docs:
                r.log("   %s: %s" % (t, B.split_events(B.Book(facts_of[t]), every=True)))

        r.section("6. beside the paid source's yearly statements")
        theirs, years = L.paid_years(s3, set(docs))
        panel = {t: B.panel_row(d) for t, d in docs.items()}
        pairs, wide = [], []
        for t, by_day in theirs.items():
            for one in B.beside(panel[t], by_day):
                pairs.append(one)
                for k, (a, b) in one.items():
                    if b and abs(a / b - 1) > 0.10:
                        wide.append((k, t, a, b, round(100 * (a / b - 1), 1)))
        score = B.score(pairs)
        check(bool(score), "the paid source's files of %s; %d companies of the spread found there, %d company-years" % (years, len(theirs), len(pairs)))
        for k, v in score.items():
            r.log("   %-22s %s" % (k, v))
        by_line = Counter(w[0] for w in wide)
        r.log("more than 10%% apart, by line: %s" % dict(by_line))
        for line in ("revenue", "net_income", "eps_diluted", "total_debt", "operating_income"):
            r.log("   %s, the first of them: %s" % (line, [w[1:] for w in wide if w[0] == line][:14]))

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
