#!/usr/bin/env python3
"""ops 7125 - amended 13F reports: is a manager's quarter counted twice? (READ-ONLY: the engine's own code builds its
working tables on the runner; nothing is written, no function is invoked.)

The September quarter on the site (2026-09-30 against 2026-06-30) has American Century as the largest buyer: +$234.7bn,
105% of the book it had, 2,626 of its 2,927 positions "added", its report amended (ops 7124). First Eagle, Cambridge
and MML show the opposite - half of nearly every position "sold". The engine's rule for amendments: an original
replaces what stood, an amendment marked NEW HOLDINGS ADDS to it, any other amendment restates it. A manager that
marks a full restatement as "new holdings" is then counted twice.

This op watches the engine's own `standing` step and prints, for both quarters:
  1. the filings of the managers in question: form, amendment kind, day filed, rows, dollars - and what stood
  2. every amendment marked NEW HOLDINGS, replayed in filing order: how many of its lines (security, put / call, kind)
     are already in what stood, and what the engine's rule (inst_build.new_holdings, 1.2.1) makes of it
  3. the ones read as additions though part of their lines are already there; 4. the small ones read as the report again
The engine's dry run then gives the quarter's totals under the corrected rule.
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
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-institutions" / "source"))
NAME = "ops_7125_institutions_amendments_look"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
WATCH = ("AMERICAN CENTURY COMPANIES", "FIRST EAGLE INVESTMENT", "CAMBRIDGE INVESTMENT RESEARCH", "MML INVESTORS", "CORIENT PRIVATE WEALTH", "TUDOR INVESTMENT", "ASSENAGON", "MORGAN STANLEY")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def bn(x):
    return "$%.1fbn" % ((x or 0) / 1e9)


def main():
    from ops_report import report
    import lambda_function as L
    B = L.B
    seen = {}
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        r.heading("7125 - amended 13F reports: is a manager's quarter counted twice? (read-only)")
        real = B.standing

        def watched(db, period):
            out = real(db, period)
            if period in seen:
                return out
            seen[period] = True
            r.section("quarter %s" % period)
            # per filing: rows and dollars as filed (a manager that files in thousands is 1000 times smaller here: the look is at shape, not size)
            size = {acc: (n, v) for acc, n, v in db.execute("SELECT i.acc, COUNT(*), SUM(i.value) FROM info i JOIN sub s ON s.acc = i.acc WHERE s.period = ? GROUP BY i.acc", (period,))}
            filings = {}
            for acc, cik, filed, typ, atype, name in db.execute("SELECT s.acc, s.cik, s.filed, s.type, COALESCE(c.amend_type, ''), COALESCE(c.name, '') FROM sub s LEFT JOIN cover c ON c.acc = s.acc WHERE s.period = ? ORDER BY s.cik, s.filed, s.acc", (period,)):
                filings.setdefault(cik, []).append((acc, filed, typ, atype, name))
            say("managers with a report %d; with more than one filing %d; filings by form and amendment kind: %s" % (
                len(filings), sum(1 for v in filings.values() if len(v) > 1), dict(Counter("%s / %s" % (f[2], f[3] or "-") for v in filings.values() for f in v).most_common(8))))
            say("1. the managers in question")
            for cik, lst in filings.items():
                name = next((f[4] for f in reversed(lst) if f[4]), "")
                if not any(w in name.upper() for w in WATCH):
                    continue
                stand = set((out.get(cik) or {}).get("accs") or [])
                say("  %s" % name[:60])
                for acc, filed, typ, atype, _n in lst:
                    n, v = size.get(acc, (0, 0))
                    say("      %s  %-10s %-14s rows %6d  %10s  %s" % (filed, typ, atype or "-", n, bn(v), "STANDS" if acc in stand else ""))

            def keys(acc):
                return {(c, pc, k): sh for c, pc, k, sh in db.execute("SELECT cusip, putcall, kind, SUM(shares) FROM info WHERE acc = ? GROUP BY cusip, putcall, kind", (acc,))}
            say("2. every amendment marked NEW HOLDINGS, replayed in filing order with the engine's own rule (inst_build.new_holdings)")
            rows, n_rows = [], {acc: n for acc, n in db.execute("SELECT acc, n FROM sub WHERE period = ?", (period,))}
            for cik, lst in filings.items():
                lst = [f for f in lst if n_rows.get(f[0])]
                if not any(f[2] != "13F-HR" and f[3].startswith("NEW") for f in lst):
                    continue
                stood, name = {}, next((f[4] for f in reversed(lst) if f[4]), "")
                for acc, filed, typ, atype, _n in lst:
                    k = keys(acc)
                    if typ == "13F-HR" or not atype.startswith("NEW"):
                        stood = dict(k)
                        continue
                    both = [x for x in k if x in stood]
                    near = [x for x in both if stood[x] and k[x] and 0.8 <= k[x] / stood[x] <= 1.25]
                    is_again = B.new_holdings({x: (v or 0.0) for x, v in k.items()}, {x: (v or 0.0) for x, v in stood.items()})
                    rows.append((size.get(acc, (0, 0))[1], name, len(k), len(both), len(near), len(stood), is_again, sum(v for a2, (_n2, v) in size.items() if a2 in {f[0] for f in lst} and a2 != acc)))
                    if is_again == "restates":
                        stood = dict(k)
                    elif is_again == "adds":
                        for x, sh in k.items():
                            stood[x] = stood.get(x, 0) + (sh or 0)
            rows.sort(key=lambda x: -x[0])
            say("   amendments: %d of %d managers; read as the report again (restates): %d, %s as filed; read as additions: %d, %s as filed" % (
                len(rows), len({x[1] for x in rows}), sum(1 for x in rows if x[6] == "restates"), bn(sum(x[0] for x in rows if x[6] == "restates")), sum(1 for x in rows if x[6] == "adds"), bn(sum(x[0] for x in rows if x[6] == "adds"))))
            say("   read as a repeat of part of the report (changes nothing): %d, %s as filed %s" % (sum(1 for x in rows if x[6] == "repeats"), bn(sum(x[0] for x in rows if x[6] == "repeats")), [str(x[1])[:30] for x in rows if x[6] == "repeats"][:10]))
            for v, name, n_add, n_both, n_near, n_base, is_again, _o in rows[:26]:
                say("      %-9s %-40s the amendment %5d lines %9s; already in what stood %5d (%3.0f%% of it, %3.0f%% of what stood; shares near the same on %5d); what stood %5d lines" % (
                    is_again.upper() if is_again != "adds" else "adds", str(name)[:40], n_add, bn(v), n_both, 100.0 * n_both / max(1, n_add), 100.0 * n_both / max(1, n_base), n_near, n_base))
            grey = [x for x in rows if x[6] == "adds" and x[3] and (x[3] >= 0.1 * x[2] or x[3] >= 0.1 * x[5])]
            say("3. read as additions though a tenth or more of the lines are already there: %d" % len(grey))
            for v, name, n_add, n_both, n_near, n_base, is_again, _o in grey[:20]:
                say("      %-40s the amendment %5d lines %9s; already in what stood %5d (%3.0f%% of it, %3.0f%% of what stood; shares near the same on %5d); what stood %5d lines" % (
                    str(name)[:40], n_add, bn(v), n_both, 100.0 * n_both / max(1, n_add), 100.0 * n_both / max(1, n_base), n_near, n_base))
            tiny = [x for x in rows if x[6] == "restates" and (x[2] < 10 or x[5] < 10)]
            say("4. read as the report again with fewer than ten lines on either side: %d %s" % (len(tiny), [(str(x[1])[:28], x[2], x[3], x[5]) for x in tiny[:12]]))
            say("5. what the engine's rule returns: managers %d, with an amendment standing %d, amendments not read as their mark says %d" % (
                len(out), sum(1 for m in out.values() if m["amended"]), sum(m.get("again", 0) for m in out.values())))
            return out
        B.standing = watched
        t0 = time.time()
        try:
            out = L.run({"dry_run": True, "force": True, "history": 0}, None)
            say("the engine's dry run: period %s against %s, %.0f s, peak memory %.0f MB" % (out.get("period"), out.get("prior"), time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0))
            say("totals under the corrected rule: %s" % json.dumps(out.get("totals"), default=str))
            say("on the site now (the rule as it was): managers 8,875, held $74.21tn, bought $5.37tn, sold $4.95tn, net +$427bn")
            say("quality: %s" % json.dumps(out.get("quality"), default=str))
        finally:
            B.standing = real
        r.kv(read_only=True, quarters=len(seen))


if __name__ == "__main__":
    main()
