#!/usr/bin/env python3
"""ops 7228 - read only, re-runnable: the one date on the desk's chart that stands at about $430bn.

Seen by LOOKING at the live desk (ops 7226's screenshot): the market's dollars by settlement date run $3bn to $17bn,
except one bar in late June at about $430bn. This op reads the kept SEC records and says which date, which securities,
at which shares and which price - and how the SEC's price column for those securities reads on the dates around it.
It also counts, over the whole window, the observations whose price stands far from both of its neighbours.

Nothing is written; no key is read.
"""
from pathlib import Path
import importlib.util
import re
import statistics
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"
NAME = "ops_7228_ftd_dollar_spike_study"
MASK = re.compile(r"[\w.+-]+\x40[\w.-]+|(?:api_?key|token|auth)=[^&\s\"']+|Bearer\s+\S+|\b[A-Za-z0-9_\-]{28,}\b|\b\d{12}\b")


def clean(text):
    return MASK.sub("[masked]", str(text))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def money(v):
    return "-" if v is None else ("$%sbn" % format(round(v / 1e9, 2), ",") if abs(v) >= 1e9 else "$%sM" % format(round(v / 1e6, 1), ","))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))
    with report(NAME) as r:
        r.heading("ops 7228 - the $430bn date on the fails-to-deliver chart (read only)")
        sys.path.insert(0, str(SRC))
        B = load("ftd_build", SRC / "ftd_build.py")
        L = load("ftd_engine", SRC / "lambda_function.py")

        class ReadOnly:
            def get_object(self, **kw):
                return s3.get_object(**kw)

            def list_objects_v2(self, **kw):
                return s3.list_objects_v2(**kw)

            def put_object(self, **kw):
                raise AssertionError("nothing is written")
        L.s3 = ReadOnly()
        L.print = lambda *a, **k: None
        summary = L._doc("data/squeeze-fuel.json")
        dates = summary["dates"]
        fold = B.Fold(summary.get("point_fields") or [], dates)
        L.read_records(summary, fold)
        n = len(dates)
        series = fold.series

        r.section("A. dollars by date")
        usd = [0.0] * n
        for cells in series.values():
            for at, c in cells.items():
                if c[2] is not None:
                    usd[at] += c[2]
        order = sorted(range(n), key=lambda i: -usd[i])
        med = statistics.median(usd)
        r.log("median date %s; the eight largest: %s" % (money(med), "; ".join("%s %s" % (dates[i], money(usd[i])) for i in order[:8])))

        r.section("B. who makes the largest dates")
        for i in order[:3]:
            top = sorted(((c[2], s) for s, cells in series.items() for at, c in cells.items() if at == i and c[2] is not None), reverse=True)[:8]
            r.log("-- %s %s" % (dates[i], money(usd[i])))
            for v, s in top:
                cells = series[s]
                c = cells[i]
                near = "; ".join("%s %s sh at %s" % (dates[j][5:], format(int(cells[j][0]), ","), cells[j][1]) for j in range(max(0, i - 3), min(n, i + 4)) if j in cells)
                r.log(clean("   %-7s %s = %s sh at %s (%d rec) | %s | around: %s" % (s, money(v), format(int(c[0]), ","), c[1], c[3], fold.name(s)[:34], near)))

        r.section("C. a price far from both of its neighbours, over the whole window")
        found = []
        for s, cells in series.items():
            idx = sorted(at for at, c in cells.items() if c[1] and c[1] > 0)
            for k, at in enumerate(idx):
                if k == 0 or k == len(idx) - 1:
                    continue
                p, a, b = cells[at][1], cells[idx[k - 1]][1], cells[idx[k + 1]][1]
                lo, hi = min(a, b), max(a, b)
                if p > 10 * hi or p < lo / 10:
                    found.append((cells[at][2] or 0.0, s, at, p, a, b, idx[k - 1], idx[k + 1]))
        found.sort(reverse=True)
        r.log("observations whose price is over ten times, or under a tenth of, BOTH neighbouring reported prices: %s of %s; dollars they carry: %s" % (
            format(len(found), ","), format(fold.observations, ","), money(sum(x[0] for x in found))))
        for v, s, at, p, a, b, ia, ib in found[:25]:
            r.log(clean("   %-7s %s price %s (before %s on %s, after %s on %s) x %s sh = %s" % (s, dates[at], p, a, dates[ia][5:], b, dates[ib][5:], format(int(series[s][at][0]), ","), money(v))))
        over5 = [x for x in found if x[0] >= 5e6]
        r.log("of those, carrying $5M or more: %d" % len(over5))
        # the same test at the ends of a series (one neighbour only) and for a first observation
        ends = []
        for s, cells in series.items():
            idx = sorted(at for at, c in cells.items() if c[1] and c[1] > 0)
            if len(idx) >= 3:
                others = statistics.median(cells[j][1] for j in idx)
                for at in (idx[0], idx[-1]):
                    p = cells[at][1]
                    if (p > 20 * others or p < others / 20) and (cells[at][2] or 0) >= 5e6:
                        ends.append((cells[at][2], s, at, p, others))
        ends.sort(reverse=True)
        r.log("first or last observations over twenty times (or under a twentieth of) the symbol's median price, carrying $5M or more: %d: %s" % (
            len(ends), "; ".join("%s %s at %s (median %s) %s" % (s, dates[at], p, round(m, 2), money(v)) for v, s, at, p, m in ends[:12])))

        r.section("D. the dates again without those observations")
        drop = {(x[1], x[2]) for x in found}
        usd2 = [0.0] * n
        for s, cells in series.items():
            for at, c in cells.items():
                if c[2] is not None and (s, at) not in drop:
                    usd2[at] += c[2]
        order2 = sorted(range(n), key=lambda i: -usd2[i])
        r.log("the eight largest then: %s" % "; ".join("%s %s" % (dates[i], money(usd2[i])) for i in order2[:8]))
        r.log("latest date %s: %s as published, %s then" % (dates[-1], money(usd[-1]), money(usd2[-1])))
        r.kv(dates=n, largest=dates[order[0]], largest_usd=round(usd[order[0]]), far_prices=len(found))


if __name__ == "__main__":
    main()
