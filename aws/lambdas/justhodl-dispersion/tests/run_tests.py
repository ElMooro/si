import math
import pathlib
import random
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import dp_core as B  # noqa: E402


def days(n):
    out, y, m, d = [], 1998, 1, 1
    for _ in range(n):
        out.append("%04d-%02d-%02d" % (y, m, d))
        d += 1
        if d > 21:
            d, m = 1, m + 1
        if m > 12:
            m, y = 1, y + 1
    return out


def market(n_days, n_names, rho):
    random.seed(7)
    px = {"T%03d" % i: 100.0 for i in range(n_names)}
    out = []
    for d in days(n_days):
        f = random.gauss(0, 0.01)
        doc = {}
        for t in px:
            px[t] *= 1 + math.sqrt(rho) * f + math.sqrt(1 - rho) * random.gauss(0, 0.01)
            doc[t] = [px[t] * 0.998, px[t] * 1.01, px[t] * 0.99, px[t], 1e6, px[t], px[t]]
        out.append((d, doc))
    return out


def t_correlation_recovered():
    dd = market(200, 150, 0.4)
    mem = {d: frozenset(doc) for d, doc in dd}
    rows = B.count(dd, mem)
    c = [r[2] for r in rows if r[2] is not None]
    assert c and abs(statistics_mean(c[-50:]) - 0.4) < 0.08, statistics_mean(c[-50:])
    assert rows[-1][3] is not None and rows[-1][4] is not None and rows[-1][1] == 150


def statistics_mean(x):
    return sum(x) / len(x)


def t_members_only_and_bad_prints():
    dd = market(120, 140, 0.2)
    dd[60][1]["T000"][5] *= 3          # a split the day file did not know
    mem = {d: frozenset(list(doc)[:120]) for d, doc in dd}
    rows = B.count(dd, mem)
    assert max(r[1] for r in rows) <= 120


def t_test_and_build():
    dd = market(21 * 12 * 20, 110, 0.3)
    mem = {d: frozenset(doc) for d, doc in dd}
    rows = B.count(dd, mem)
    spx = {}
    lvl = 100.0
    for y in range(1998, 2026):
        for mo in range(1, 13):
            lvl *= 1 + 0.01 * math.sin(y * 12 + mo)
            spx["%04d-%02d" % (y, mo)] = lvl
    doc = B.build(rows, spx, "2026-12-31")
    assert doc["now"]["corr"] is not None and doc["years"] and "correlation" in doc["read"]
    nd = doc["night_day"]
    assert "tom" in nd
    assert nd["months"] and set(nd["periods"]) <= {"early", "late"} and len(doc["rows"][-1]) == len(B.COLS), nd["periods"]
    assert doc["now"]["illiq"] is not None and doc["now"]["hl"] is not None and len(doc["years"][-1]) == 5 and "illiq" in doc["test"]
    assert doc["test"]["corr"]["verdict"] in ("no edge", "warned in both periods")


for f in (t_correlation_recovered, t_members_only_and_bad_prints, t_test_and_build):
    f()
print("ok 3 tests")
