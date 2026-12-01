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
  2. every manager whose standing set holds a NEW HOLDINGS amendment: how much of the amendment is already in what it
     is added to (the same security, the same side, shares within a quarter of each other)
  3. how many dollars are counted twice by the rule as it is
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
            say("2. standing sets that hold a NEW HOLDINGS amendment")
            twice, rows = 0.0, []
            for cik, m in out.items():
                if len(m["accs"]) < 2:
                    continue
                base, extra_all = keys(m["accs"][0]), m["accs"][1:]
                for acc in extra_all:
                    add = keys(acc)
                    same = [k for k, sh in add.items() if k in base and base[k] and sh and 0.8 <= sh / base[k] <= 1.25]
                    n, v = size.get(acc, (0, 0))
                    share = len(same) / max(1, len(add))
                    rows.append((v, m["name"], len(add), len(same), share, len(base), size.get(m["accs"][0], (0, 0))[1]))
                    if share >= 0.5 and len(add) >= 10:
                        twice += v
                    for k, sh in add.items():
                        base[k] = base.get(k, 0) + (sh or 0)
            rows.sort(reverse=True)
            say("   managers with an amendment added to a report: %d; amendments: %d" % (len({x[1] for x in rows}), len(rows)))
            for v, name, n_add, n_same, share, n_base, v_base in rows[:22]:
                say("      %-44s the amendment %5d lines %10s; already in the report it is added to: %5d lines (%3.0f%%); that report %5d lines %10s" % (str(name)[:44], n_add, bn(v), n_same, 100 * share, n_base, bn(v_base)))
            dup = [x for x in rows if x[4] >= 0.5 and x[2] >= 10]
            say("3. amendments that repeat the report they are added to (half their lines or more, ten lines or more): %d, %s as filed, counted twice by the rule as it is; by share repeated: %s" % (
                len(dup), bn(twice), dict(sorted(Counter(round(x[4], 1) for x in rows if x[2] >= 10).items()))))
            return out
        B.standing = watched
        t0 = time.time()
        try:
            out = L.run({"dry_run": True, "force": True, "history": 0}, None)
            say("the engine's dry run: period %s against %s, %.0f s, peak memory %.0f MB" % (out.get("period"), out.get("prior"), time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0))
            say("result: %s" % json.dumps({k: v for k, v in out.items() if k not in ("kept", "notes")}, default=str)[:900])
        finally:
            B.standing = real
        r.kv(read_only=True, quarters=len(seen))


if __name__ == "__main__":
    main()
