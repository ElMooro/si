import math
import pathlib
import random
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import cc_build as B  # noqa: E402


def t_flat_and_steep():
    flat = [4.0, 0.0, 0.0, 0.0, 1.0, 1.0]
    c = B.carry_roll(flat, 10)
    assert abs(c[0] - 4) < 1e-9 and abs(c[1]) < 1e-9, c
    steep = [5.0, -3.0, 0.0, 0.0, 2.0, None]
    c = B.carry_roll(steep, 10)
    assert c[1] > 0 and c[2] > 0 and B.zero(steep, 0.25) < B.zero(steep, 10)
    # unchanged curve: realised equals the carry and roll-down
    assert abs(B.realised(steep, steep, 10) - c[1]) < 0.01


def t_build_and_test():
    random.seed(2)
    days = []
    b0, b1 = 5.0, -2.0
    for y in range(1965, 2027):
        for mo in range(1, 13):
            b0 += random.gauss(0, 0.15)
            b1 = max(-5, min(3, b1 + random.gauss(0, 0.25)))
            days.append(["%04d-%02d-28" % (y, mo), [b0, b1, 0.5, 0.2, 1.8, 9.0]])
    doc = B.build(days, "2026-12-31")
    assert len(doc["now"]) == 8 and doc["hist"][0][0] == "1972-01" and doc["test"]["pick"].get("verdict") and doc["read"]
    assert set(doc["test"]["maturity"]) == {"2", "3", "5", "7", "10", "20", "30"} and doc["year_ago"]


for f in (t_flat_and_steep, t_build_and_test):
    f()
print("ok 2 tests")
