"""Cloud-free regressions for justhodl-worldbank-wgi: long-format parser, hot-tail override, doctrine."""
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "shared"))
sys.path.insert(0, str(HERE.parent / "source"))
import risk_sources as RS  # noqa: E402
import lambda_function as L  # noqa: E402


def test_parse_long():
    rows = [["codeindyr", "code", "countryname", "year", "indicator", "estimate", "stddev", "nsource", "pctrank", "pctranklower", "pctrankupper"],
            ["USAcc2022", "USA", "United States", 2022.0, "cc", 1.1, 0.1, 10, 85.0, 80, 90],
            ["USAcc2023", "USA", "United States", 2023.0, "cc", 1.0, 0.1, 10, 83.0, 78, 88],
            ["USAzz2023", "USA", "United States", 2023.0, "zz", 1.0, 0.1, 10, 83.0, 78, 88]]
    d = L.parse(rows)
    assert list(d) == [("USA", "cc")] and d[("USA", "cc")]["est"] == [["2022-12-31", 1.1], ["2023-12-31", 1.0]] and d[("USA", "cc")]["rank"][-1] == ["2023-12-31", 83.0]


def test_hot_tail_override():
    pk = RS.Packet(L.SLUG, "WGI", "t", "d", {"provider": "WB"})
    pk.hot_tail = 2
    pk.add_series("CC_USA", "c", [[f"{y}-12-31", 1.0] for y in range(2000, 2024)], unit="est")
    p = pk.build()
    assert len(p["series"]["CC_USA"]["tail"]) == 2 and p["series"]["CC_USA"]["n"] == 24 and not p["series"]["CC_USA"]["tail_is_full"]
    assert RS.check_doctrine(p) == [] and p["decision"]["call"] is None and p["warm_prefix"] == "data/warm/worldbank-wgi/"


def _new_rows(years=(2023, 2025), dims=None, n=185, scale=1.0):
    head = ["Economy (name)", "Economy (code)", "Year", "Governance dimension", "Governance estimate (approx. -2.5 to +2.5)", "Governance score (0-100)"]
    return [["WGI 2026"], head] + [["N%d" % i, "C%02d" % i, float(y), L.DIMS[d], (i - n / 2) / 60 * scale, 50.0]
                                   for d in (dims or L.DIMS) for i in range(n) for y in years]


def test_revised_workbook():
    d = L.parse_new([("Read me", [["text"]]), ("Data", _new_rows())])
    assert len(d) == 185 * 6 and d[("C00", "cc")]["est"][-1][0] == "2025-12-31" and d[("C00", "cc")]["name"] == "N0"
    assert L.fill_ranks(d) and d[("C00", "cc")]["rank"][-1][1] == 0 and d[("C184", "cc")]["rank"][-1][1] == 100


def test_revised_workbook_refused_when_unsure():
    for rows in (_new_rows(n=20), _new_rows(dims=["cc"]), _new_rows(scale=30)):
        try:
            L.parse_new([("Data", rows)])
        except RuntimeError:
            continue
        raise AssertionError("accepted a workbook it should not trust")


def test_refusal_falls_back_to_the_older_zip():
    calls = []
    def get(url, **kw):
        calls.append(url)
        raise RuntimeError("403")
    old, L.RS.http_get = L.RS.http_get, get
    pk = RS.Packet(L.SLUG, "WGI", "t", "d", {"provider": "WB"})
    try:
        L.load(pk)
    except RuntimeError:
        pass
    finally:
        L.RS.http_get = old
    assert calls == [L.NEW, L.ZIP] and any("older download" in str(n) for n in pk.build()["notes"])


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f()
            print("PASS", n)
        except Exception as exc:  # noqa: BLE001
            failed += 1
            print("FAIL", n, repr(exc))
    print("%d/%d passed" % (len(tests) - failed, len(tests)))
    sys.exit(1 if failed else 0)
