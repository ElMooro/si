"""Pure tests of wc_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import wc_build as B  # noqa: E402


def months(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = B.madd(m, 1)
    return out


CPI_CSV = ('STRUCTURE,STRUCTURE_ID,ACTION,FREQ:Frequency,REF_AREA:Reference area,UNIT_MEASURE:Unit of measure,TIME_PERIOD:Time period or range,OBS_VALUE:Observation Value\n'
           'dataflow,BIS:WS_LONG_CPI(1.0),I,M: Monthly,US: United States,771: Year-on-year changes,2026-11,2.9\n'
           'dataflow,BIS:WS_LONG_CPI(1.0),I,M: Monthly,US: United States,628: Index,2026-11,150\n'
           'dataflow,BIS:WS_LONG_CPI(1.0),I,A: Annual,US: United States,771: Year-on-year changes,2025,2.7\n')
FX_CSV = ('STRUCTURE,STRUCTURE_ID,ACTION,FREQ:Frequency,REF_AREA:Reference area,CURRENCY:Currency,COLLECTION:Collection,TIME_PERIOD:Time period or range,OBS_VALUE:Observation Value\n'
          'dataflow,BIS:WS_XRU(1.0),I,M: Monthly,JP: Japan,JPY: Yen,E: End of period,2026-11,155.5\n'
          'dataflow,BIS:WS_XRU(1.0),I,M: Monthly,JP: Japan,JPY: Yen,A: Average,2026-11,154\n')


def test_readers_keep_monthly_yoy_and_month_end_fx():
    c, n = B.read_cpi(CPI_CSV)
    assert c == {"US": {"2026-11": 2.9}} and n["US"] == "United States"
    assert B.read_fx(FX_CSV) == {"JP": {"2026-11": 155.5}}


def test_row_real_rate_and_currency():
    ms = months("1995-01", "2026-11")
    cpi = {"US": {m: 3.0 for m in ms}, "BR": {m: 5.0 + (1 if m >= "2026-01" else 0) + (1 if m >= "2026-10" else 0) for m in ms}, "DE": {m: 2.0 for m in ms}, "XM": {m: 2.1 for m in ms}}
    pol = {"US": {m: 4.0 for m in ms}, "BR": {m: 12.0 for m in ms}, "XM": {m: 2.0 for m in ms}}
    fx = {"BR": {m: 5.0 for m in ms}, "XM": {m: 0.9 for m in ms}}
    fx["BR"]["2026-11"] = 4.0
    doc = B.build(cpi, {"US": "United States", "BR": "Brazil", "DE": "Germany", "XM": "Euro area"}, pol, fx, date(2026, 12, 31))
    assert [r["a"] for r in doc["rows"]][:2] == ["US", "XM"] and doc["rows"][2]["a"] == "BR"
    br = doc["rows"][2]
    assert br["real"] == 5.0 and br["fx12"] == 25.0 and br["rising"], br
    de = [r for r in doc["rows"] if r["a"] == "DE"][0]
    assert de["euro"] and de["fx12"] == 0.0 and de["rate"] == 2.0 and de["real"] == 0.0, de
    assert "real policy rate is +1.0" in doc["read"], doc["read"]


def test_real_rate_test_finds_a_made_up_edge():
    ms = months("1990-01", "2026-11")
    cpi, pol, fx = {}, {}, {}
    for k in range(12):
        a = "A%d" % k
        cpi[a] = {m: 3.0 for m in ms}
        pol[a] = {m: 3.0 + k for m in ms}
        v, s = 100.0, {}
        for m in ms:
            s[m] = v
            v /= (1 + 0.002 * k)        # high real rate -> currency rises (fewer units per dollar)
        fx[a] = s
    t = B.real_test(cpi, pol, fx)
    assert t["verdict"] == "held up in both periods" and t["late"]["gap"] > 1, t


def test_years_and_pack():
    ms = months("1990-01", "2026-11")
    cpi = {"A%d" % k: {m: float(k) for m in ms} for k in range(12)}
    ys = B.years(cpi, {})
    assert ys[0]["y"] == 1990 and ys[0]["mid"] == 6.0 and ys[0]["hot"] == 50, ys[0]
    p = B.pack({"2026-01": 1.0, "2026-03": 3.0})
    assert p == ["2026-01", [1.0, None, 3.0]]


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
