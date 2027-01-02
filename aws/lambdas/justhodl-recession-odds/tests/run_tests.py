import math
import pathlib
import random
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import ro_build as B  # noqa: E402


def months(a, n):
    out, m = [], a
    for _ in range(n):
        out.append(m)
        m = B.madd(m, 1)
    return out


def t_build():
    random.seed(5)
    ms = months("1958-01", 828)
    rec, spread, unrate = {}, {}, {}
    for i, m in enumerate(ms):
        in_rec = (i % 96) in range(80, 88)
        rec[m] = 1 if in_rec else 0
        spread[m] = (-0.8 if (i % 96) in range(60, 80) else 1.5) + random.gauss(0, 0.3)
        unrate[m] = 5 + (1.5 if in_rec else 0) + random.gauss(0, 0.05)
    doc = B.build(spread, unrate, rec, "2026-12-31")
    assert doc["rows"][0][0] >= "1960-01" and doc["now"]["nyfed"] is not None and doc["own_model"]["coef"]
    s = doc["score"]["own"]
    assert s["early"]["skill"] > 20 and s["late"]["months"] > 100, s
    assert doc["leads"] and doc["leads"][0]["nyfed"] is not None and doc["leads"][0]["nyfed"] > 0, doc["leads"][0]
    assert "New York Fed" in doc["read"]
    assert abs(B.phi(0) - 0.5) < 1e-12 and B.solve([[2, 0], [0, 4]], [2, 4]) == [1.0, 1.0]


t_build()
print("ok 1 tests")
