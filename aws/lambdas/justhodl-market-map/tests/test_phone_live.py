"""The phone's file of the running session: today against the last close, splits and dead names left out, funds kept off the lists."""
import importlib.util, io, json, pathlib
from datetime import datetime, timezone

SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "phone_live.py"
spec = importlib.util.spec_from_file_location("phone_live", SRC)
P = importlib.util.module_from_spec(spec)
spec.loader.exec_module(P)
DAY = "2026-12-30"
AT = datetime(2026, 12, 30, 17, 0, tzinfo=timezone.utc)                     # noon in New York


def ms(h, m=0):
    return int(datetime(2026, 12, 30, h, m, tzinfo=P.NY).timestamp() * 1000)


def world():
    rings = {f"A{i}": [100.0] * 252 for i in range(1100)}
    rows = {t: [100, 101, 99, 100.5 if i % 2 else 99.5, 1e6, 100, ms(11)] for i, t in enumerate(rings)}
    usual = {t: 50e6 for t in rings}
    return rings, rows, usual


def today(rows, session=DAY):
    return {"session": session, "as_of": "2026-12-30T16:45:00Z", "rows": rows}


def test_live_lists():
    rings, rows, usual = world()
    rows["A1"][3], rows["A2"][3], rows["A3"][3], rows["A4"][3] = 130.0, 70.0, 50.0, 140.0
    rows["A5"][4] = 2e6                                                   # $200 million against a usual 50
    rows["A6"] = [100, 100, 100, 180.0, 1e6, 100, ms(8)]                  # only traded before the open
    usual["A4"] = 1e6                                                     # too thin for the lists
    rings["FUND"], rows["FUND"], usual["FUND"] = [100.0] * 252, [1, 1, 1, 160.0, 1e6, 100, ms(11)], 90e6
    d = P.compute(rings, usual, "2026-12-29", today(rows), ["A1", "A6", "ZZ"], {"FUND"}, None, AT)
    assert d["live"] and d["session"] == DAY and d["before"] == "2026-12-29"
    assert d["stocks"] == {"A1": 30.0} and d["funds"] == {"FUND": 60.0}
    assert d["up"][0][:3] == ["A1", "", 30.0] and all(x[0] not in ("A4", "FUND", "A6") for x in d["up"])
    assert d["down"][0][0] == "A2" and all(x[0] != "A3" for x in d["down"])      # half the price is a 2 for 1 split
    assert d["most"][0][0] == "A5" and d["most"][0][3] == 200 and d["odd"][0][4] == 4.0
    w = d["wide"]
    assert w["n"] == w["up"] + w["down"] + w["flat"] == 1098 and w["high"] > 500 and w["low"] > 500


def test_what_is_no_common_stock_counts_for_nothing():
    rings, rows, usual = world()
    rows["A1"][3] = 130.0
    d = P.compute(rings, usual, "2026-12-29", today(rows), [], set(), None, AT, other={"A1"})
    assert d["wide"]["n"] == 1099 and d["up"][0][0] == "A1"


def test_recorded_split():
    rings, rows, usual = world()
    rows["A7"][3] = 70.0
    rec = {"by": {"A7": [(DAY, 2 / 3)]}}
    assert all(x[0] != "A7" for x in P.compute(rings, usual, "2026-12-29", today(rows), [], set(), rec, AT)["down"])


def test_day_off_shows_the_last_session():
    rings, rows, usual = world()
    rings["A1"] = [100.0] * 251 + [110.0]
    rings["GONE"] = [100.0] * 251 + [200.5]
    usual["GONE"] = 90e6
    d = P.compute(rings, usual, DAY, today(rows), ["A1"], set(), None, datetime(2027, 1, 1, 17, tzinfo=timezone.utc))
    assert not d["live"] and d["at"] is None and d["session"] == DAY and d["stocks"]["A1"] == 10.0
    assert [x[0] for x in d["up"]] == ["A1"] and d["up"][0][3] == 100
    # the forming bar belongs to another day: closes alone, no figure of what was traded
    d = P.compute(rings, usual, "2026-12-31", today(rows), ["A1"], set(), None, AT)
    assert d["up"][0][3] is None and d["most"] == []


def test_too_little_says_nothing():
    assert P.compute({"A": [1, 2, 3]}, {}, DAY, None, [], set(), None, AT) is None


def test_build_names_and_needs_funds():
    rings, rows, usual = world()
    rows["A1"][3], rows["A2"][3], rows["A3"][3] = 130.0, 70.0, 140.0
    docs = {P.ETFS_KEY: {"columns": ["n", "t"], "rows": [["x", f"F{i}"] for i in range(1200)]}, P.TODAY_KEY: today(rows), "data/smart-money-footprints/t/A1.json": {"n": "Alpha Holdings, Inc. Common Stock", "mcap": 2e9}, "data/smart-money-footprints/t/A3.json": {"n": "Tiny", "mcap": 2e8},
            "data/smart-money-footprints/t/A2.json": {"n": "Beta", "mcap": 5e9}, "data/commodity-map.json": {"tiles": [{"t": "GCUSD", "c": 1.234, "lv": True}, {"t": "OLD", "c": 3}]}, "data/crypto-map.json": {"tiles": [{"t": "BTC", "c": -2}]}}
    put = {}

    class S3:
        def get_object(self, Bucket, Key):
            return {"Body": io.BytesIO(json.dumps(docs[Key]).encode())}

        def put_object(self, **k):
            put[k["Key"]] = json.loads(k["Body"])
    P.build(S3(), rings, usual, "2026-12-29", ["A1"], None)
    d = put[P.OUT_KEY]
    assert d["up"][0][1] == "Alpha Holdings" and d["down"][0][1] == "Beta" and d["more"] == {"GCUSD": 1.23, "BTC-USD": -2}
    assert len(d["up"]) == 1                                              # the nameless rest and the tiny one are not shown
    docs[P.ETFS_KEY] = {}
    put.clear()
    assert P.build(S3(), rings, usual, "2026-12-29", ["A1"], None) == "no list of funds" and not put
