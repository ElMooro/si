import math
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import fv_build as B  # noqa: E402

HDR = "STRUCTURE,STRUCTURE_ID,ACTION,FREQ:Frequency,EER_TYPE:Type,EER_BASKET:Basket,REF_AREA:Reference area,TIME_PERIOD:Time period or range,OBS_VALUE:Observation Value\n"


def months(a, n):
    out, m = [], a
    for _ in range(n):
        out.append(m)
        m = B.madd(m, 1)
    return out


def fake():
    lines = [HDR]
    areas = ["US", "JP", "CH", "GB", "CA", "AU", "NO", "SE", "NZ", "MX", "BR", "ZA", "KR"]
    for i, a in enumerate(areas):
        for t in ("R", "N"):
            for b, start, n in (("B", "1994-01", 395), ("N", "1964-01", 755)):
                for k, m in enumerate(months(start, n)):
                    v = 100 + 15 * math.sin((k + 7 * i) / 23.0) + (0.02 * k if t == "N" else 0)
                    lines.append("dataflow,BIS,I,M: Monthly,%s: x,%s: x,%s: Name %s,%s,%.3f\n" % (t, b, a, a, m, v))
    lines.append("dataflow,BIS,I,D: Daily,R: x,B: x,US: Name US,2026-11-03,99\n")
    return "".join(lines)


def t_read_and_build():
    eer, names = B.read_eer(fake())
    assert ("R", "B", "US") in eer and len(eer[("R", "B", "US")]) == 395 and names["US"] == "Name US"
    doc = B.build(eer, names, "2026-12-31")
    assert doc["rows"][0]["c"] == "US" and len(doc["rows"]) == 13
    g = [r["gap10"] for r in doc["rows"][1:]]
    assert g == sorted(g, reverse=True)
    assert doc["world"] and doc["world_long"][0][0] == "1974-01"
    assert "dollar" in doc["read"]
    return doc


def t_gap_and_rank():
    s = {m: 100.0 for m in months("2000-01", 130)}
    last = max(s)
    s[last] = 110.0
    assert abs(B.gap_at(s, last, 120) - 100 * (110 / (100 + 10 / 120) - 1)) < 0.05
    assert B.rank_at(s, last) == 100
    assert B.gap_at(s, "2000-05", 120) is None


def t_test():
    doc = t_read_and_build()
    t = doc["test"]
    assert t["early"]["n"] > 100 and t["late"]["n"] > 100 and t["verdict"] in ("held up in both periods", "no edge", "the dear currencies did better in both periods")
    assert t["early"]["to"] < "2011-01" <= t["late"]["from"]


def t_styles():
    eer, names = B.read_eer(fake())
    pol_csv = "STRUCTURE,STRUCTURE_ID,ACTION,FREQ:Frequency,REF_AREA:Reference area,TIME_PERIOD:Time period or range,OBS_VALUE:Observation Value\n"
    areas = ["US", "JP", "CH", "GB", "CA", "AU", "NO", "SE", "NZ", "MX", "BR", "ZA", "KR"]
    for i, a in enumerate(areas):
        for m in months("1980-01", 563):
            pol_csv += "dataflow,BIS,I,M: Monthly,%s: x,%s,%.2f\n" % (a, m, 1 + i * 0.5)
    pol = B.read_policy(pol_csv)
    assert pol["JP"]["2000-01"] == 1.5
    doc = B.build(eer, names, "2026-12-31", pol)
    st = doc["styles"]
    assert st["rows"][0]["c"] == "US" and len(st["rows"]) >= 10 and all(k in st["rows"][1] for k in ("carry", "value", "momentum", "score"))
    t = doc["style_test"]
    assert set(t) >= {"all", "carry", "value", "momentum", "rule"} and t["carry"]["early"]["n"] > 100


for f in (t_read_and_build, t_gap_and_rank, t_test, t_styles):
    f()
print("ok 4 tests")
