#!/usr/bin/env python3
"""ops 17703 - how many companies pass each gate of the investor styles, year by year (counts only): is a style idle because it is strict or
because a figure is missing? Writes nothing."""
from pathlib import Path
import collections
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "scripts"), str(ROOT / "aws" / "shared")]


def main():
    from ops_report import report
    import investor_styles_test as V
    F = V.X.F
    with report("ops_17703_investor_styles_gates") as r:
        w = V.make(r.log)
        nan = lambda x: x != x  # noqa: E731
        have = collections.defaultdict(lambda: [0, 0])
        for m in range(12, len(w.months), 12):
            y = w.days[w.months[m]][:4]
            rows = w.rows[m]
            r.log("%s companies %d; filled %%: %s" % (y, len(rows), " ".join("%s %d" % (n, 100 * sum(1 for x in rows.values() if not nan(x[i])) / max(1, len(rows))) for n, i in F.items())))
            B = V.Z.Buffett()
            q = [B.tests(w, m, t) for t in rows]
            r.log("   buffett quality %d, value known %d, under 0.75 %d | graham pe<=10 & half equity %d | lynch g 10-30 %d" % (sum(1 for a, _ in q if a), sum(1 for a, v in q if a and v is not None), sum(1 for a, v in q if a and v is not None and v <= .75),
                  sum(1 for x in rows.values() if x[F["pe"]] <= 10 and x[F["eq_ta"]] >= .5), sum(1 for x in rows.values() if .1 <= x[F["g_long"]] <= .3 and x[F["g_years"]] >= 3)))
        gate = collections.Counter()
        for i, ev in w.ev["breakout"].items():
            m = w.month_of(i)
            for t, f in ev:
                gate["breakouts"] += 1
                if w.market[0][i] != "up":
                    continue
                gate["1 market up"] += 1
                if m < 0 or t not in w.rows[m]:
                    continue
                gate["2 in the universe"] += 1
                if (w.rank[m]["rs"].get(t) or 0) < .8:
                    continue
                gate["3 strength 80"] += 1
                g = lambda n: w.f(m, t, n) or 0  # noqa: E731, B023
                if g("epsq") < .25:
                    continue
                gate["4 quarter eps 25"] += 1
                if not (g("revq") >= .25 or (g("revq") > (w.f(m, t, "revq_was") or 9) and g("revq") >= .1)):
                    continue
                gate["5 sales"] += 1
                if g("roe_ttm") < .17:
                    continue
                gate["6 roe 17"] += 1
                if g("eps_cagr3") < .25:
                    continue
                gate["7 three-year growth 25"] += 1
                if g("eps_up3") < 1:
                    continue
                gate["8 up each year"] += 1
        r.log("O'Neil gates: %s" % dict(gate))
        up = collections.Counter((w.days[i][:4], s) for i, s in enumerate(w.market[0]))
        r.log("market up days by year: %s" % {y: up[(y, "up")] for y in sorted({k[0] for k in up})})
        n = collections.Counter(f["passed"] for ev in w.ev["strength"].values() for _, f in ev)
        r.log("Wyckoff tests passed: %s" % dict(n))
        miss = collections.Counter(k for ev in w.ev["strength"].values() for _, f in ev for k, x in f["tests"].items() if x is False)
        r.log("Wyckoff tests missed: %s" % dict(miss))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("failed", repr(e))
        sys.exit(1)
