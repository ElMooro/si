"""ops 7076 - dry run of justhodl-etf-bank on the runner. Read-only, re-runnable: the engine's own code asks the issuers
and builds its ledgers in memory; nothing is written and no function is invoked.

Checks:
  1. every source answered, and how many funds each gave
  2. the issuers' shares outstanding against ETF Global's (the feed that ends with Massive), fund by fund, day by day
  3. a fund's flow from the issuer's own history against ETF Global's flow for the same days
  4. the holdings kept carry no identifier
  5. how much of the US fund market, in dollars, each tier covers
"""
from collections import Counter
from pathlib import Path
import gzip
import json
import re
import resource
import statistics
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-bank" / "source"))
NAME = "ops_7076_etf_bank_dry_run"
BUCKET = "justhodl-dashboard-live"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
FLOORS = {"ishares": 400, "ssga": 150, "invesco": 150, "proshares": 100, "direxion": 60, "fmp": 5000}


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def main():
    from ops_report import report
    import lambda_function as L
    s3 = boto3.client("s3", "us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                fails.append(text)

        def body(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw

        r.heading("1. The run (in memory)")
        t0 = time.time()
        # 60 workbooks: the funds that refused at first light and in the first own run are asked first here (nothing is saved in a dry run)
        out = L.run({"dry_run": True, "keep": True, "workbooks": 60, "invesco_holdings": 40}, None)
        secs = time.time() - t0
        say("universe: %s" % json.dumps(out.get("universe"))[:900])
        for name, rep in (out.get("sources") or {}).items():
            say("%-9s %s" % (name, json.dumps(rep)))
            check(rep["status"] == "ok" and rep["funds_read_now"] >= FLOORS.get(name, 1), "%s: %d funds read, newest day %s (%d funds on it), %d requests, %.1f MB, %.0f s%s" % (
                name, rep["funds_read_now"], rep["newest_day"], rep["funds_on_newest_day"], rep["requests"], rep["bytes_read"] / 1e6, rep["seconds"],
                "" if rep["status"] == "ok" else " - " + rep["status"]))
        say("samples: %s" % json.dumps(out.get("samples"))[:1500])
        say("holdings kept: %s; whole run %.0f s, peak memory %.0f MB" % (out.get("holdings_kept_now"), secs, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0))
        led = out.get("ledgers") or {}

        r.heading("2. Issuers' shares against ETF Global's")
        eg = {}
        try:
            keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/polygon-bank/etf-global-fund-flows-by-date/").get("Contents", []))
            for k in keys[-2:]:
                rows = json.loads(body(k))
                rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
                for x in rows:
                    if x.get("shares_outstanding") is not None:
                        eg[(x.get("composite_ticker"), x.get("effective_date"))] = (float(x["shares_outstanding"]), float(x.get("nav") or 0), float(x.get("fund_flow") or 0))
            say("ETF Global rows on file: %d (%s)" % (len(eg), ", ".join(k.split("/")[-1] for k in keys[-2:])))
        except Exception as exc:                # noqa: BLE001
            say("ETF Global: %s %s" % (type(exc).__name__, exc))
        aum_by_tier = Counter()
        eg_days = {}
        for (t, d), v in eg.items():
            eg_days.setdefault(t, {})[d] = v[0]
        say("Issuers do not date their shares alike: some post a day's creations on that day, some on the day after, and ETF Global follows each with its own lag. "
            "So a fund-day is held against ETF Global's same day, the day before and the day after; a split restated by one and not the other is told apart (ratio near a whole number).")
        for name, ledger in led.items():
            same = near = n = split = 0
            worst = []
            for t, f in ledger.items():
                days = sorted(eg_days.get(t) or {})
                if not days:
                    continue
                for row in f["rows"][:25]:
                    if row[0] not in eg_days[t]:
                        continue
                    i = days.index(row[0])
                    rels = [row[2] / eg_days[t][days[j]] - 1 for j in (i - 1, i, i + 1) if 0 <= j < len(days) and eg_days[t][days[j]]]
                    if not rels:
                        continue
                    n += 1
                    rel = min(rels, key=abs)
                    if abs(rel) <= 1e-4:
                        same += 1
                    if abs(rel) <= 5e-3:
                        near += 1
                    else:
                        ratio = rel + 1
                        k = round(ratio) if ratio >= 1 else 1.0 / max(round(1.0 / ratio), 1)
                        if k != 1 and abs(ratio / k - 1) <= 0.02:
                            split += 1
                        else:
                            worst.append((abs(rel), t, row[0], round(row[2]), round(eg_days[t][row[0]])))
            worst.sort(reverse=True)
            say("%-9s fund-days compared %d: equal within 0.01%% on %.1f%%, within 0.5%% on %.1f%%, a split apart on %d; furthest %s" % (name, n, 100.0 * same / max(n, 1), 100.0 * near / max(n, 1), split,
                [(w[1], w[2], w[3], w[4]) for w in worst[:4]]))
            if name in ("ishares", "invesco", "proshares", "direxion") and n >= 100:
                check((near + split) / n >= 0.9, "%s: the issuer's shares and ETF Global's agree within 0.5%% (or differ by a split) on %.1f%% of %d fund-days" % (name, 100.0 * (near + split) / n, n))

        r.heading("3. One fund each, side by side")
        for t in ("IVV", "TQQQ", "QQQ", "SPY", "SOXL"):
            line = []
            for name, ledger in led.items():
                f = ledger.get(t)
                if f and f["rows"]:
                    line.append("%s %s nav %s shares %s (%d days, %d exact)" % (name, f["rows"][0][0], f["rows"][0][1], "{:,.0f}".format(f["rows"][0][2]), len(f["rows"]), len(f.get("exact") or [])))
            e = max(((k[1], v) for k, v in eg.items() if k[0] == t), default=None)
            say("%s: %s | ETF Global %s" % (t, "; ".join(line), ("%s shares %s" % (e[0], "{:,.0f}".format(e[1][0]))) if e else None))

        r.heading("4. Holdings kept")
        hold = out.get("holdings") or {}
        by_src = Counter(d["source"] for d in hold.values())
        say("%d funds' holdings in memory: %s" % (len(hold), dict(by_src)))
        blob = json.dumps(hold)
        fields = Counter(k for d in hold.values() for row in d["rows"][:3] for k in row)
        # a fund's holdings are kept again only when its publication changed: a run after the bank's own may keep none
        check(not re.search(r'"(cusip|isin|sedol|figi)"', blob, re.I), "no holdings row carries an identifier column; %d funds' holdings new in this run; fields kept: %s" % (len(hold), dict(fields)))
        loose = [w for d in hold.values() for row in d["rows"] for w in re.findall(r"[A-Z0-9]{9,12}", "%s %s" % (row.get("t") or "", row.get("n") or "")) if L.E.id_shaped(w)]
        check(not loose, "no kept ticker or name carries an identifier-shaped word (%d found)" % len(loose))

        r.heading("4b. Workbooks asked for and not read")
        misses = out.get("workbook_misses") or {}
        nxt = out.get("workbooks_next") or []
        read_now = ((out.get("sources") or {}).get("ishares") or {}).get("errors", {}).get("workbooks read", 0)
        say("not read: %d funds, by reason %s" % (len(misses), dict(Counter(v["why"] for v in misses.values()))))
        say("which: %s" % " ".join(sorted(misses))[:1500])
        say("the next run would begin with: %s" % " ".join(nxt[:25]))
        check(read_now > 0, "workbooks read in this run: %d of 60 asked" % read_now)
        check(not set(nxt) & set(misses), "none of the %d funds not read is among the next run's first %d: a refusal waits its lap" % (len(misses), len(nxt)))
        ish = led.get("ishares") or {}
        classes = sorted(t for t in ish if len(t) == 5 and t.isalpha() and t.endswith("X"))
        rep_i = ((out.get("sources") or {}).get("ishares") or {}).get("errors", {})
        check(not classes and rep_i.get("not an ETF, left out", 0) >= 1, "the iShares ledger holds no mutual fund's share class (%d found); the catalogue named %s, %s taken out of the ledger" % (
            len(classes), rep_i.get("not an ETF, left out"), rep_i.get("not an ETF, taken out of the ledger")))
        for t in ("IAU", "SLV", "IAUM"):
            f = ish.get(t) or {}
            say("%s: %d days on file, %d exact; newest %s" % (t, len(f.get("rows") or []), len(f.get("exact") or []), (f.get("rows") or [[None]])[0][:1]))
        # the ledger keeps a fund's newest 420 days
        check(all(len((ish.get(t) or {}).get("exact") or []) >= 400 for t in ("IAU", "SLV") if t not in nxt), "the metal trusts' history of shares is read from a workbook without a holdings sheet")
        say("manifest: workbooks_seen %s, workbooks_not_read %s" % (out.get("workbooks_seen"), out.get("workbooks_not_read")))
        for t in ("IVV", "QQQ", "SOXL", "TLT"):
            d = hold.get(t)
            if d:
                say("%s (%s) as of %s, shares %s, %d rows; first %s" % (t, d["source"], d["as_of"], d["shares"], d["n"], json.dumps(d["rows"][:2])[:500]))

        r.heading("4c. What the catalogue calls each fund, and the funds whose workbook has other sheets")
        try:
            def safe(v):
                text = json.dumps(v, default=str)[:400]
                return " ".join("***" if L.E.id_shaped(w.strip('",{}[]:')) else w for w in text.split())
            st, raw = L.http(L.ISHARES_CATALOGUE)
            doc = json.loads(raw.decode("utf-8", "replace"))
            by_t = {str(v.get("localExchangeTicker") or "").strip().upper(): v for v in doc.values() if isinstance(v, dict)}
            fundlike = sorted(t for t in by_t if len(t) == 5 and t.endswith("X"))
            say("catalogue: status %s, %d entries, %d with a mutual fund's ticker (five letters ending in X); refused workbooks among them: %d of %d" % (
                st, len(by_t), len(fundlike), sum(1 for t, v in misses.items() if v["why"].startswith("workbook status") and t in fundlike),
                sum(1 for v in misses.values() if v["why"].startswith("workbook status"))))
            a, b = by_t.get("IVV") or {}, by_t.get(fundlike[0] if fundlike else "") or {}
            names = sorted(k for k in set(a) | set(b) if not re.search(r"cusip|isin|sedol|figi", k, re.I))
            say("fields: %s" % " ".join(names)[:1700])
            for k in names:
                if re.search(r"type|view|style|struct|vehicle|share|product|invest|categ|class|domicile|exchange", k, re.I) and a.get(k) != b.get(k):
                    say("  %s: IVV %s | %s %s" % (k, safe(a.get(k)), fundlike[0] if fundlike else "-", safe(b.get(k))))
                    kinds = Counter((t in fundlike, safe(v.get(k))) for t, v in by_t.items())
                    if len(kinds) <= 12:
                        say("    all entries (fund-like ticker, value): %s" % dict(kinds.most_common(12)))
            pub = json.loads(body("data/etf-universe/funds.json"))
            cols = pub.get("columns") or []
            rows = [dict(zip(cols, row)) for row in pub.get("rows") or []]
            hit = [x for x in rows if str(x.get("t") or "") in fundlike]
            say("published universe: %d funds, columns %s" % (len(rows), cols))
            say("published universe: %d of them carry a mutual fund's ticker; assets $%.1fbn; sources %s; first %s" % (
                len(hit), sum((x.get("aum") or 0) for x in hit) / 1e9, dict(Counter(str(x.get("src")) for x in hit)),
                [(x.get("t"), x.get("issuer"), round((x.get("aum") or 0) / 1e9, 1), x.get("w1"), x.get("w5"), x.get("current")) for x in hit[:10]]))
            say("published universe: funds from their issuers $%.2ftn; without those tickers $%.2ftn" % (
                sum((x.get("aum") or 0) for x in rows if x.get("src") == "issuer") / 1e12,
                sum((x.get("aum") or 0) for x in rows if x.get("src") == "issuer" and x not in hit) / 1e12))
            cat_now = L.E.ishares_screener(raw.decode("utf-8", "replace"))
            # what a workbook says of each line: is there a column that tells a Paris listing from a New York one
            for t in ("IEFA", "IEMG", "BINC", "IALT", "IVV"):
                if t not in cat_now:
                    continue
                st2, wb = L.http(L.ISHARES_WORKBOOK % cat_now[t]["pid"], timeout=90)
                rows_ = (L.E._sheets(wb.decode("utf-8", "replace")).get("Holdings") or [])
                at = next((i for i, c in enumerate(rows_[:25]) if c and c[0] in ("Ticker", "Name", "Issuer Ticker") and len(c) >= 5), None)
                if at is None:
                    say("%s: status %s, no holdings header in %d lines" % (t, st2, len(rows_)))
                    continue
                cols_ = [c for c in rows_[at] if not re.search(r"cusip|isin|sedol|figi", c, re.I)]
                say("%s: status %s, %d lines; columns %s" % (t, st2, len(rows_) - at - 1, cols_))
                keep_ = [j for j, c in enumerate(rows_[at]) if not re.search(r"cusip|isin|sedol|figi", c, re.I)]
                want_ = {"IEFA": ("AIR", "TRN", "NHC", "ASML"), "IEMG": ("PFC", "PDD", "NXST", "CNH"), "BINC": ("NXST", "ECPG"), "IALT": ("CNH",), "IVV": ("AAPL", "ACN", "LIN")}[t]
                shown = 0
                for line in rows_[at + 1:]:
                    if line and line[0] in want_ and shown < 8:
                        shown += 1
                        say("    %s" % safe([line[j] for j in keep_ if j < len(line)])[:420])
                from collections import Counter as _C2
                for name_ in ("Asset Class", "Exchange", "Market Currency", "Currency", "Location"):
                    if name_ in rows_[at]:
                        j_ = rows_[at].index(name_)
                        say("    %s: %s" % (name_, dict(_C2(line[j_] for line in rows_[at + 1:] if j_ < len(line) and any(line)).most_common(9))))
            for t in [t for t, v in misses.items() if v["why"] == "iShares workbook sheets"][:3]:
                st2, wb = L.http(L.ISHARES_WORKBOOK % cat_now[t]["pid"], timeout=90)
                sheets = L.E._sheets(wb.decode("utf-8", "replace"))
                say("%s: status %s, %.1f MB, sheets %s" % (t, st2, len(wb) / 1e6, {k: len(v) for k, v in sheets.items()}))
                for name, cells in sheets.items():
                    for line in cells[:9]:
                        if any(line):
                            say("    %s | %s" % (name, safe(line[:8])))
        except Exception as exc:                # noqa: BLE001
            say("catalogue look: %s %s" % (type(exc).__name__, exc))

        r.heading("5. What each tier covers")
        try:
            import fmp_bank
            cap = {str(p.get("symbol")).upper(): float(p.get("marketCap") or 0) for p in fmp_bank.snapshot("profile") or [] if p.get("isEtf") in (True, "true", "True")}
            total = sum(cap.get(t, 0) for t in (led.get("fmp") or {}))
            exact = set()
            for name in ("ishares", "ssga", "invesco", "proshares", "direxion"):
                got = set(t for t, f in (led.get(name) or {}).items() if f["rows"])
                aum_by_tier[name] = sum(cap.get(t, 0) for t in got)
                exact |= got
            say("US-listed funds by FMP's market value: $%.2ftn in %d funds" % (total / 1e12, len(led.get("fmp") or {})))
            say("issuers' own daily figures: %s" % {k: "$%.2ftn" % (v / 1e12) for k, v in aum_by_tier.items()})
            cov = sum(cap.get(t, 0) for t in exact)
            # FMP's total counts notes, closed-end funds and funds whose shares it never refreshed; ETF Global puts US-listed ETFs at about $15tn
            check(cov > 6e12 and len(exact) >= 1200, "issuers' own figures cover $%.2ftn in %d funds (about half of the US ETF market by assets); FMP's lagging shares are the tier below for the rest (%d funds)" % (
                cov / 1e12, len(exact), len(led.get("fmp") or {})))
        except Exception as exc:                # noqa: BLE001
            say("coverage: %s %s" % (type(exc).__name__, exc))
        r.kv(failed_checks=len(fails), seconds=round(secs), funds={k: v["funds_read_now"] for k, v in (out.get("sources") or {}).items()})
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
