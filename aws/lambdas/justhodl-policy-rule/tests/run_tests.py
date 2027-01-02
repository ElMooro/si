import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import pr_build as B  # noqa: E402


def months(a, n):
    out, m = [], a
    for _ in range(n):
        out.append(m)
        m = B.madd(m, 1)
    return out


def t_rule_math():
    ms = months("1988-01", 460)
    core = {m: 100 * (1.03 ** (i / 12)) for i, m in enumerate(ms)}          # 3% a year
    ff = {m: 4.0 for m in ms}
    gdp = {m: 101.0 for m in ms if int(m[5:7]) in (1, 4, 7, 10) and m <= "2026-07"}
    pot = {m: 100.0 for m in ms if int(m[5:7]) in (1, 4, 7, 10)}
    rows = B.rules(ff, core, gdp, pot)
    m, f, t, b, i, p, g = rows[-1]
    assert abs(p - 3.0) < 0.05 and abs(g - 1.0) < 0.01
    assert abs(t - (2 + 3 + 0.5 + 0.5)) < 0.05 and abs(b - 6.5) < 0.05 and 4.0 < i < 6.1
    assert rows[0][0] == "1990-01" and m == ms[-1]
    spx = {m: 100 + i for i, m in enumerate(ms)}
    import math
    ff2 = {m: 5 + 2.5 * math.sin(i / 20) for i, m in enumerate(ms)}
    doc = B.build(ff2, core, gdp, pot, spx, "2026-12-31")
    assert "Taylor rule" in doc["read"] and doc["test"]["loose"]["early"]["n_in"] > 0 and doc["years"][0][0] == "1990"


t_rule_math()
print("ok 1 tests")
