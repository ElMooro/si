"""Tests for ring_splits (split repair of the upside radar's close rings). Run: python3 tests/run_tests.py"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import ring_splits as RS

FAILS = []


def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond:
        FAILS.append(name)


def ring_with_split(n, at, before, after):
    return [before] * at + [after] * (n - at)


# factor: 10-for-1 -> 0.1 ; 1-for-10 reverse -> 10
check("factor 10:1", abs(RS.factor_of(10, 1) - 0.1) < 1e-9)
check("factor 1:10", abs(RS.factor_of(1, 10) - 10) < 1e-9)
check("factor bad", RS.factor_of(0, 1) is None and RS.factor_of("x", 1) is None)
check("weekdays", RS.weekdays_between("2026-12-14", "2026-12-18") == 5)

# KLAC-like: 9-for-1 (ratio ~0.113), split 2026-07-01, ring last 2026-12-15 (256 closes)
last = "2026-12-15"
k = RS.weekdays_between("2026-07-01", last)
n = 256
at = n - k + 2          # two holidays put it a little nearer the end
ring = ring_with_split(n, at, 2135.64, 241.164)
i = RS.find_jump(ring, "2026-07-01", last, 1 / 9)
check("find_jump KLAC", i == at)
rings = {"KLAC": list(ring)}
applied = {}
done = RS.repair(rings, {"KLAC": [("2026-07-01", 9, 1)]}, last, applied)
check("KLAC rebased", any("at" in d for d in done) and abs(rings["KLAC"][0] - 2135.64 / 9) < 0.01)
check("KLAC no jump left", "KLAC" not in RS.jumps(rings))
before = list(rings["KLAC"])
RS.repair(rings, {"KLAC": [("2026-07-01", 9, 1)]}, last, applied)
check("idempotent", rings["KLAC"] == before)

# reverse split 1-for-10: price 4.08 -> 40.4
k2 = RS.weekdays_between("2026-10-01", last)
r2 = ring_with_split(n, n - k2, 4.08, 40.4)
rings = {"TZA": r2}
RS.repair(rings, {"TZA": [("2026-10-01", 1, 10)]}, last, {})
check("reverse split rebased", abs(rings["TZA"][0] - 40.8) < 0.01 and "TZA" not in RS.jumps(rings))

# crash with no event: untouched, still listed as a jump
crash = ring_with_split(n, 200, 10.0, 2.0)
rings = {"EYPT": list(crash)}
done = RS.repair(rings, {}, last, {})
check("crash untouched", rings["EYPT"] == crash and "EYPT" in RS.jumps(rings))

# event with no matching jump (day file already adjusted), older than 15 sessions: marked, ring untouched
flat = [50.0] * n
rings, applied = {"AAA": list(flat)}, {}
done = RS.repair(rings, {"AAA": [("2026-08-03", 2, 1)]}, last, applied)
check("no jump skipped", rings["AAA"] == flat and applied["AAA"] == ["2026-08-03"] and done[0].get("skipped"))

# very recent event with no print yet: waits (not marked)
applied = {}
RS.repair({"BBB": list(flat)}, {"BBB": [("2026-12-14", 2, 1)]}, last, applied)
check("recent waits", applied.get("BBB") == [])

# small split (11-for-10) skipped as too small
applied = {}
RS.repair({"CCC": list(flat)}, {"CCC": [("2026-08-03", 11, 10)]}, last, applied)
check("small skipped", applied["CCC"] == ["2026-08-03"])

# event before the ring
applied = {}
RS.repair({"DDD": list(flat)}, {"DDD": [("2024-01-02", 2, 1)]}, last, applied)
check("before ring", applied["DDD"] == ["2024-01-02"])

# us_rows
rows = [{"symbol": "KLAC", "date": "2026-07-01", "numerator": 9, "denominator": 1, "splitType": "stock-split"},
        {"symbol": "SHOP.TO", "date": "2026-07-01", "numerator": 2, "denominator": 1},
        {"symbol": "XYZ", "date": "2026-07-01", "numerator": 1, "denominator": 1, "splitType": "dividend"},
        "junk"]
u = RS.us_rows(rows)
check("us_rows", list(u) == ["KLAC"] and u["KLAC"] == [("2026-07-01", 9, 1)])

print(f"\n{len(FAILS)} failed")
sys.exit(1 if FAILS else 0)
