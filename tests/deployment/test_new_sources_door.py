"""The buy desk's entry module (aws/lambdas/justhodl-katlin/source/new_sources_door.py): the splits list and the 4-hour
lane have a second source, asked in the order the fleet's switch says; the engine's own file is not edited."""
import gzip
import importlib.util
import io
import json
import os
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ENGINE = os.path.join(ROOT, "aws", "lambdas", "justhodl-katlin")
DOOR = os.path.join(ENGINE, "source", "new_sources_door.py")


class S3:
    def __init__(self):
        self.store = {}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key])}


def world(mode="auto", polygon_splits=None, polygon_bars=None, fmp=None, kept=None):
    """The door loaded over a stub engine.  polygon_splits / polygon_bars: what the engine's own functions give
    (an Exception instance to raise); fmp: what the JSON GET gives for an FMP address."""
    s3, puts, calls = S3(), {}, []
    engine = types.ModuleType("lambda_function")
    engine.s3, engine.BUCKET = s3, "bucket"
    engine.SPLIT_REPAIR_SINCE, engine.SPLITS_KEY, engine.INTRADAY_ROOT = "2026-08-29", "data/warm/katlin/splits.json", "data/warm/katlin/intraday-4h/"
    engine.FMP_KEY = "FMPSECRET"
    engine.now_iso = lambda: "2026-12-03T04:10:00+00:00"
    engine.s3_json_quiet = lambda key: kept if key == engine.SPLITS_KEY else None
    engine.s3_put_json = lambda key, obj, gz=False: puts.__setitem__(key, obj)

    def own_splits(today):
        calls.append("polygon splits")
        if isinstance(polygon_splits, Exception):
            raise polygon_splits
        return polygon_splits

    def own_bars(sym, asset_class, today):
        calls.append("polygon 4h " + sym)
        if isinstance(polygon_bars, Exception):
            return None, "err:%s" % polygon_bars
        return polygon_bars

    def get(url, timeout=40):
        calls.append("fmp " + url.split("?")[0].rsplit("/", 1)[-1])
        assert "apikey=FMPSECRET" in url and "historical-chart/4hour" in url
        if isinstance(fmp, Exception):
            raise fmp
        return fmp

    engine.load_splits, engine.bank_intraday, engine.poly_get = own_splits, own_bars, get
    engine.lambda_handler = lambda event, context: {"handled": event}
    standin = types.ModuleType("massive_standin")
    standin.installed = []
    standin.install = lambda: standin.installed.append(1)
    standin.mode = lambda: mode
    old = {k: sys.modules.get(k) for k in ("lambda_function", "massive_standin")}
    sys.modules["lambda_function"], sys.modules["massive_standin"] = engine, standin
    try:
        spec = importlib.util.spec_from_file_location("new_sources_door_under_test", DOOR)
        door = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(door)
    finally:
        for k, v in old.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    return door, engine, s3, puts, calls, standin


def shelf(s3, door, rows, since="2025-07-21"):
    s3.store[door.SPLITS_SHELF] = gzip.compress(json.dumps({"schema": "splits-recent.v1", "since": since, "results": rows}).encode())


ROWS = [{"ticker": "old", "execution_date": "2026-08-01", "split_from": 1, "split_to": 2},
        {"ticker": "nvda", "execution_date": "2026-09-10", "split_from": 1, "split_to": 10},
        {"ticker": "BAD", "execution_date": "2026-09-11", "split_from": 0, "split_to": 2},
        {"ticker": "AAA", "execution_date": "2026-11-12", "split_from": 20.0, "split_to": 1.0, "stand_in_source": "fmp splits-calendar"}]
WANT = [{"ticker": "NVDA", "execution_date": "2026-09-10", "split_from": 1.0, "split_to": 10.0}, {"ticker": "AAA", "execution_date": "2026-11-12", "split_from": 20.0, "split_to": 1.0}]
MASSIVE = [{"ticker": "NVDA", "execution_date": "2026-09-10", "split_from": 1.0, "split_to": 10.0}]


def test_it_puts_the_stand_in_in_place_replaces_two_names_and_hands_the_event_on():
    door, engine, _s3, _puts, _calls, standin = world()
    assert standin.installed == [1]
    assert engine.load_splits is door.load_splits and engine.bank_intraday is door.bank_intraday
    assert door.lambda_handler({"x": 1}, None) == {"handled": {"x": 1}}
    cfg = json.load(open(os.path.join(ENGINE, "config.json"), encoding="utf-8"))
    assert cfg["handler"] == "new_sources_door.lambda_handler" and cfg["update_handler"] is True
    src = open(DOOR, encoding="utf-8").read()
    assert "\x40" not in src and src.count("print(") == 2 and "apikey" in src and "print(url" not in src
    own = open(os.path.join(ENGINE, "source", "lambda_function.py"), encoding="utf-8", errors="replace").read()
    assert "new_sources_door" not in own and "massive_standin" not in own and "def load_splits(today):" in own and "def bank_intraday(sym, asset_class, today):" in own, \
        "the engine's own file is as other lanes' tests hold it"


def test_the_splits_list_is_massives_in_auto_and_the_warehouses_when_massive_fails():
    door, engine, s3, puts, calls, _ = world("auto", polygon_splits=MASSIVE)
    shelf(s3, door, ROWS)
    assert door.load_splits("2026-12-03") == MASSIVE and calls == ["polygon splits"] and puts == {}, "while Massive answers nothing changes"
    door, engine, s3, puts, calls, _ = world("auto", polygon_splits=RuntimeError("HTTP Error 403: Forbidden"))
    shelf(s3, door, ROWS)
    assert door.load_splits("2026-12-03") == WANT and calls == ["polygon splits"], "rows before the boundary and broken rows are left out; tickers upper case"
    kept = puts[engine.SPLITS_KEY]
    assert kept["banked_at"] == "2026-12-03" and kept["n"] == 2 and kept["splits"] == WANT and kept["source"].startswith("warehouse: "), "kept for the day as the engine keeps Massive's"
    door, engine, s3, puts, calls, _ = world("auto", polygon_splits=RuntimeError("HTTP Error 403: Forbidden"))
    try:
        door.load_splits("2026-12-03")
        raise AssertionError("answered")
    except RuntimeError as exc:
        assert "403" in str(exc) and puts == {}, "no list in the warehouse: the engine gets Massive's failure, as before"


def test_with_the_switch_on_first_the_warehouses_list_is_asked_first():
    for mode in ("first", "off"):
        door, engine, s3, puts, calls, _ = world(mode, polygon_splits=MASSIVE)
        shelf(s3, door, ROWS)
        assert door.load_splits("2026-12-03") == WANT and calls == [], mode
    door, engine, s3, puts, calls, _ = world("first", polygon_splits=MASSIVE)
    assert door.load_splits("2026-12-03") == MASSIVE and calls == ["polygon splits"], "no list: Massive's, as before"
    door, engine, s3, puts, calls, _ = world("first", polygon_splits=MASSIVE)
    shelf(s3, door, ROWS, since="2026-09-01")
    assert door.shelf_splits() is None and door.load_splits("2026-12-03") == MASSIVE, "a list that does not reach back to the boundary is not used"
    door, engine, s3, puts, calls, _ = world("first", polygon_splits=MASSIVE)
    s3.store[door.SPLITS_SHELF] = b"not gzip"
    assert door.load_splits("2026-12-03") == MASSIVE
    # the engine's own rule stays: one list a day
    door, engine, s3, puts, calls, _ = world("first", polygon_splits=MASSIVE, kept={"banked_at": "2026-12-03", "splits": [{"ticker": "KEPT"}]})
    shelf(s3, door, ROWS)
    assert door.load_splits("2026-12-03") == [{"ticker": "KEPT"}] and calls == [] and puts == {}


FMP_STOCK = [{"date": "2026-12-02 13:30:00", "open": 351.2, "low": 350.4, "high": 352.2, "close": 351.0, "volume": 12704131},
             {"date": "2026-12-02 09:30:00", "open": 350.0, "low": 349.5, "high": 352.3, "close": 351.2, "volume": 20000000},
             {"date": "2026-07-01 09:30:00", "open": 300.0, "low": 299.0, "high": 301.0, "close": 300.5, "volume": 1000},
             {"date": "junk", "close": 5}, {"date": "2026-12-01 09:30:00", "close": 0}]
MASSIVE_DOC = ({"symbol": "AAPL", "source": "polygon AAPL 4h", "rows": [["2026-12-02T12:00Z", 1, 2, 0.5, 1.5, 9]], "n": 1}, "ok:1")


def test_fmps_4_hour_bars_are_in_the_banks_own_shape():
    door, engine, _s3, _puts, calls, _ = world(fmp=FMP_STOCK)
    rows = door.fmp_4h("BRK.B", "stock", "2026-09-24", "2026-12-03")
    assert [r[0] for r in rows] == ["2026-07-01T13:30Z", "2026-12-02T14:30Z", "2026-12-02T18:30Z"], "New York's clock turned to UTC, summer and winter; oldest first"
    assert rows[-1] == ["2026-12-02T18:30Z", 351.2, 352.2, 350.4, 351.0, 12704131.0] and calls == ["fmp 4hour"]
    door, engine, _s3, _puts, _calls, _ = world(fmp=[{"date": "2026-12-02 16:00:00", "open": 59591.0, "low": 58746.0, "high": 59593.0, "close": 59000.0, "volume": 5900000.0}])
    coin = door.fmp_4h("BTC", "crypto", "2026-09-24", "2026-12-03")
    assert coin == [["2026-12-02T16:00Z", 59591.0, 59593.0, 58746.0, 59000.0, 100.0]], "a coin's clock is UTC and its dollars traded become coins"
    door, engine, _s3, _puts, _calls, _ = world(fmp={"Error Message": "nope"})
    try:
        door.fmp_4h("AAPL", "stock", "a", "b")
        raise AssertionError("answered")
    except RuntimeError:
        pass


def test_the_4_hour_lane_is_massives_in_auto_and_fmps_when_massive_gives_none():
    door, engine, _s3, puts, calls, _ = world("auto", polygon_bars=MASSIVE_DOC, fmp=FMP_STOCK)
    assert door.bank_intraday("AAPL", "stock", "2026-12-03") == MASSIVE_DOC and calls == ["polygon 4h AAPL"] and puts == {}, "while Massive answers nothing changes"
    for nothing in (RuntimeError("HTTP Error 403: Forbidden"), ({"symbol": "AAPL", "source": "polygon AAPL 4h", "rows": [], "n": 0}, "ok:0")):
        door, engine, _s3, puts, calls, _ = world("auto", polygon_bars=nothing, fmp=FMP_STOCK)
        doc, status = door.bank_intraday("AAPL", "stock", "2026-12-03")
        assert calls == ["polygon 4h AAPL", "fmp 4hour"] and status == "ok:3" and doc["source"] == "fmp AAPL 4h (regular session)" and doc["n"] == 3
        assert puts[engine.INTRADAY_ROOT + "AAPL.json.gz"] is doc and doc["banked_at"] == "2026-12-03T04:10:00+00:00"
    # neither answers: the engine gets what Massive's lane gave, and no address is in it
    door, engine, _s3, puts, calls, _ = world("auto", polygon_bars=RuntimeError("HTTP Error 403: Forbidden"), fmp=RuntimeError("https://x/?apikey=FMPSECRET failed"))
    doc, status = door.bank_intraday("AAPL", "stock", "2026-12-03")
    assert doc is None and status == "err:HTTP Error 403: Forbidden" and puts == {}
    assert "FMPSECRET" not in json.dumps(door._bank_from_fmp("AAPL", "stock", "2026-12-03")[1])


def test_with_the_switch_on_first_fmp_is_asked_first_and_massive_only_when_it_gives_none():
    door, engine, _s3, puts, calls, _ = world("first", polygon_bars=MASSIVE_DOC, fmp=FMP_STOCK)
    doc, status = door.bank_intraday("AAPL", "stock", "2026-12-03")
    assert calls == ["fmp 4hour"] and status == "ok:3" and doc["source"].startswith("fmp AAPL 4h")
    for nothing in ([], RuntimeError("timed out")):
        door, engine, _s3, puts, calls, _ = world("first", polygon_bars=MASSIVE_DOC, fmp=nothing)
        assert door.bank_intraday("AAPL", "stock", "2026-12-03") == MASSIVE_DOC and calls == ["fmp 4hour", "polygon 4h AAPL"] and puts == {}
    door, engine, _s3, puts, calls, _ = world("first", polygon_bars=MASSIVE_DOC, fmp=[{"date": "2026-12-02 16:00:00", "close": 2.0, "volume": 10.0}])
    doc, _status = door.bank_intraday("SOL", "crypto", "2026-12-03")
    assert doc["source"] == "fmp SOL 4h (round the clock)" and doc["rows"][0][5] == 5.0


def test_a_stand_in_that_cannot_be_loaded_never_stops_the_engine():
    old = {k: sys.modules.get(k) for k in ("lambda_function", "massive_standin")}
    engine = types.ModuleType("lambda_function")
    engine.load_splits = lambda today: ["own"]
    engine.bank_intraday = lambda *a: ("own", "ok:1")
    engine.lambda_handler = lambda event, context: "handled"
    broken = types.ModuleType("massive_standin")            # no install(): the door's own try catches it
    sys.modules["lambda_function"], sys.modules["massive_standin"] = engine, broken
    try:
        spec = importlib.util.spec_from_file_location("new_sources_door_broken", DOOR)
        door = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(door)
        assert door.massive_first() is False and door.lambda_handler({}, None) == "handled"
    finally:
        for k, v in old.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
