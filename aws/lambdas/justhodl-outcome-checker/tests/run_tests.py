"""justhodl-outcome-checker v5 -- grading from dated bank closes (fake S3 + fake DynamoDB, no AWS, no network)."""
from __future__ import annotations

import gzip
import importlib.util
import json
import sys
import types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "source" / "lambda_function.py"
sys.path.insert(0, str(HERE.parents[2] / "shared"))

sys.path.insert(0, str(HERE.parent / "source"))
import price_bank as PB  # noqa: E402
import grade_ledger as GL  # noqa: E402
from outcome_integrity import assess_outcome  # noqa: E402
from outcome_price_evidence import PriceEvidenceVerifier  # noqa: E402

UTC = timezone.utc


class NoSuchKey(Exception):
    def __init__(self):
        super().__init__("NoSuchKey")
        self.response = {"Error": {"Code": "NoSuchKey"}}


class FakeS3:
    def __init__(self):
        self.objects, self.modified = {}, {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.modified.setdefault(Key, datetime(2026, 1, 1, tzinfo=UTC))

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise NoSuchKey()
        data = self.objects[Key]
        return {"Body": types.SimpleNamespace(read=lambda *a: data), "LastModified": self.modified.get(Key)}

    def head_object(self, Bucket, Key):
        if Key not in self.modified:
            raise NoSuchKey()
        return {"LastModified": self.modified[Key]}


def sessions(start, end):
    d, out = date.fromisoformat(start), []
    while d <= date.fromisoformat(end):
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


DAYS = sessions("2026-01-05", "2026-04-30")


def put_equity(s3, sym, closes, days=DAYS):
    # the live bank stamps a session's bar at its close (16:00 ET) or 20:00 ET, never at midnight
    rows = [[PB.et_midnight_ms(d) + (16 if k % 2 else 20) * 3_600_000, c, c, c, c, 1000, c, 10]
            for k, (d, c) in enumerate(zip(days, closes)) if c is not None]
    s3.put_object("b", PB.EOD_ROOT + sym + ".json.gz",
                  gzip.compress(json.dumps({"ticker": sym, "adjusted": True, "fields": ["t", "o", "h", "l", "c", "v", "vw", "n"],
                                            "rows": rows}).encode()))


def put_crypto(s3, base, closes, start="2026-01-01", banked="2026-05-01"):
    d0 = date.fromisoformat(start)
    rows = [[(d0 + timedelta(days=i)).isoformat(), c, c, c, c, 1] for i, c in enumerate(closes)]
    s3.put_object("b", PB.CRYPTO_ROOT + base + ".json.gz",
                  gzip.compress(json.dumps({"symbol": base + "-USD", "rows": rows, "banked_at": banked + "T03:00:00Z"}).encode()))


def world():
    """SPY rises 0.1%/session. AAA 2:1 split on 2026-02-16 (rows before it were fetched before the split, so they are on
    the old share basis); BBB delists 2026-02-27; CCC is flat; ETH beats BTC."""
    s3 = FakeS3()
    spy = [500.0 * (1.001 ** i) for i in range(len(DAYS))]
    put_equity(s3, "SPY", spy)
    split_i = DAYS.index("2026-02-16")
    aaa = [100.0 + i for i in range(len(DAYS))]
    aaa = [c if i < split_i else c / 2.0 for i, c in enumerate(aaa)]
    put_equity(s3, "AAA", aaa)
    put_equity(s3, "BBB", [50.0 - 0.1 * i if d <= "2026-02-27" else None for i, d in enumerate(DAYS)])
    put_equity(s3, "CCC", [20.0] * len(DAYS))
    put_equity(s3, "XLK", [200.0 * (1.002 ** i) for i in range(len(DAYS))])
    for d in DAYS:  # grouped files written the evening after each session
        s3.modified["%s%s/%s.json.gz" % (PB.GROUPED_ROOT, d[:4], d)] = datetime.fromisoformat(d + "T23:30:00-05:00")
    s3.put_object("b", PB.SPLITS_ROOT + "2026-02.json.gz", gzip.compress(json.dumps(
        [{"execution_date": "2026-02-16", "split_from": 1, "split_to": 2, "ticker": "AAA", "id": "x"}]).encode()))
    put_crypto(s3, "BTC", [40000.0 + 100 * i for i in range(121)])
    put_crypto(s3, "ETH", [2000.0 + 20 * i for i in range(121)])
    return s3


NOW = datetime(2026, 5, 1, 12, tzinfo=UTC)


def sig(**kw):
    base = {"signal_id": "t#AAA#2026-02-02", "signal_type": "fixture", "status": "pending", "measure_against": "AAA",
            "predicted_direction": "UP", "logged_at": "2026-02-02T15:00:00+00:00", "check_windows": ["30"],
            "outcomes": {}}
    base.update(kw)
    return base


def graded(s3, item):
    bank = PB.Bank(s3, "b", NOW)
    rows, mark = GL.grade(GL.normalize(item), bank, NOW)
    return rows, mark, bank


def verify(s3, row):
    o = GL.materialize(row)
    return assess_outcome(o, evidence_verifier=PriceEvidenceVerifier(s3, "b")), o


def test_entry_is_the_first_close_after_the_signal_and_exit_the_first_close_after_the_window():
    s3 = world()
    rows, mark, _ = graded(s3, sig(measure_against="CCC", signal_id="t#CCC#x", logged_at="2026-01-06T22:00:00+00:00", check_windows=["7"]))
    r = rows[0]
    assert r[GL.IDX["status"]] == "graded", r
    # logged after Tuesday's 16:00 ET close -> entry is Wednesday's close; +7 days lands on Tuesday 13 Jan 17:00 ET -> Wednesday 14 Jan
    assert PB.session_of(r[GL.IDX["entry_t"]]) == "2026-01-07" and PB.session_of(r[GL.IDX["exit_t"]]) == "2026-01-14", r
    assert mark["as_of"] == "2026-01-07" and mark["price"] == 20.0
    assert r[GL.IDX["return_pct"]] == 0.0 and r[GL.IDX["correct"]] is None, "a flat move is not a hit or a miss"
    assert r[GL.IDX["bench"]] == "SPY" and r[GL.IDX["excess_pct"]] < 0


def test_split_inside_the_window_is_put_on_one_share_basis_and_the_grade_verifies():
    s3 = world()
    rows, _, _ = graded(s3, sig(logged_at="2026-02-02T15:00:00+00:00", check_windows=["30"]))
    r = rows[0]
    assert r[GL.IDX["status"]] == "graded", r
    plan = r[GL.IDX["plan"]]
    assert plan == [["2026-02-16", 1.0, 2.0, True]] and r[GL.IDX["entry_factor"]] == 0.5, plan
    e, x = PB.session_of(r[GL.IDX["entry_t"]]), PB.session_of(r[GL.IDX["exit_t"]])
    ie, ix = DAYS.index(e), DAYS.index(x)
    expect = ((100.0 + ix) / 2.0) / ((100.0 + ie) / 2.0) - 1.0
    assert abs(r[GL.IDX["return_pct"]] - 100 * expect) < 1e-9 and r[GL.IDX["correct"]] is True
    a, o = verify(s3, r)
    assert a["verified"], a["reasons"]
    assert abs(a["return_pct"] - r[GL.IDX["return_pct"]]) < 1e-9 and a["excess_return"] is not None


def test_a_split_the_bars_do_not_show_and_the_record_says_applied_is_refused():
    s3 = world()
    # the split file now claims a 3:1 the bars never printed on the execution session
    s3.put_object("b", PB.SPLITS_ROOT + "2026-02.json.gz", gzip.compress(json.dumps(
        [{"execution_date": "2026-02-16", "split_from": 1, "split_to": 3, "ticker": "AAA"}]).encode()))
    rows, _, _ = graded(s3, sig())
    assert rows[0][GL.IDX["status"]] == "unscoreable" and rows[0][GL.IDX["reason"]] == "split_basis_ambiguous", rows[0]


def test_delisted_stock_is_graded_at_its_last_close():
    s3 = world()
    rows, _, _ = graded(s3, sig(signal_id="t#BBB#x", measure_against="BBB", predicted_direction="DOWN",
                               logged_at="2026-02-02T15:00:00+00:00", check_windows=["60"]))
    r = rows[0]
    assert r[GL.IDX["status"]] == "graded" and r[GL.IDX["exit_rule"]] == "last_close_before_delisting", r
    assert PB.session_of(r[GL.IDX["exit_t"]]) == "2026-02-27" and r[GL.IDX["correct"]] is True
    assert verify(s3, r)[0]["verified"]


def test_window_still_open_gives_no_row_and_an_unknown_ticker_is_refused_only_once_mature():
    s3 = world()
    rows, _, _ = graded(s3, sig(logged_at="2026-04-20T15:00:00+00:00", check_windows=["30"]))
    assert rows == []
    rows, _, _ = graded(s3, sig(signal_id="t#ZZZ#x", measure_against="ZZZ", logged_at="2026-02-02T15:00:00+00:00", check_windows=["7", "180"]))
    assert [(r[GL.IDX["window_key"]], r[GL.IDX["reason"]]) for r in rows] == [("day_7", "no_price_history")]


def test_placeholder_measure_against_recovers_the_symbol_and_the_named_benchmark():
    s3 = world()
    rows, _, _ = graded(s3, sig(signal_id="momentum#CCC#2026-02-02", measure_against="ticker_vs_benchmark", benchmark="XLK",
                               predicted_direction="UP", check_windows=["day_21"]))
    r = rows[0]
    assert r[GL.IDX["symbol"]] == "CCC" and r[GL.IDX["direction"]] == "OUTPERFORM" and r[GL.IDX["bench"]] == "XLK", r
    assert r[GL.IDX["direction_basis"]] == "direction_vs_named_benchmark" and r[GL.IDX["correct"]] is False
    a, _ = verify(s3, r)
    assert a["verified"] and a["relative"], a["reasons"]
    rows, _, _ = graded(s3, {"signal_id": "smartmoney_CCC_1770044400", "ticker": "CCC", "direction": "UP",
                             "logged_at": 1770044400, "check_windows": [7], "source": "smart_money"})
    assert rows and rows[0][GL.IDX["signal_type"]] == "smart_money" and rows[0][GL.IDX["status"]] == "graded"


def test_crypto_relative_call_uses_utc_days_and_verifies():
    s3 = world()
    rows, mark, _ = graded(s3, sig(signal_id="crypto_conf#ETH#x", signal_type="crypto_confluence", measure_against="ticker_vs_btc",
                                   predicted_direction="UP", logged_at="2026-01-10T12:00:00+00:00", check_windows=["14"]))
    r = rows[0]
    assert r[GL.IDX["kind"]] == "crypto" and r[GL.IDX["symbol"]] == "ETH" and r[GL.IDX["bench"]] == "BTC", r
    assert PB.session_of(r[GL.IDX["entry_t"]], "crypto") == "2026-01-10" and PB.session_of(r[GL.IDX["exit_t"]], "crypto") == "2026-01-24"
    assert r[GL.IDX["correct"]] is True and mark["instrument_id"] == "crypto:ETH/USD"
    a, _ = verify(s3, r)
    assert a["verified"], a["reasons"]


def test_tampered_or_rewritten_bank_rows_fail_verification():
    s3 = world()
    rows, _, _ = graded(s3, sig())
    r = list(rows[0])
    r[GL.IDX["exit_raw"]] *= 1.01
    a, _ = verify(s3, r)
    assert not a["verified"] and any("price_bank" in x for x in a["reasons"]), a["reasons"]
    put_equity(s3, "AAA", [101.0] * len(DAYS))
    a, _ = verify(s3, rows[0])
    assert not a["verified"]


def test_neutral_and_no_direction_records():
    s3 = world()
    rows, _, _ = graded(s3, sig(signal_id="t#CCC#n", measure_against="CCC", predicted_direction="NEUTRAL"))
    assert rows[0][GL.IDX["correct"]] is True
    rows, _, _ = graded(s3, sig(predicted_direction=None, direction=None))
    assert rows[0][GL.IDX["reason"]] == "no_direction_recorded"


class FakeTable:
    def __init__(self, items, key):
        self.items, self.key = {i[key]: i for i in items}, key

    def scan(self, **kw):
        seg = kw.get("Segment", 0)
        items = [json.loads(json.dumps(v, default=float)) for k, v in sorted(self.items.items()) if hash(k) % kw.get("TotalSegments", 1) == seg]
        return {"Items": items}

    def put_item(self, Item, ConditionExpression=None):
        if ConditionExpression and Item[self.key] in self.items:
            raise CCF()
        self.items[Item[self.key]] = Item

    def update_item(self, Key, UpdateExpression, ExpressionAttributeValues, ConditionExpression=None, ExpressionAttributeNames=None):
        item = self.items[Key[self.key]]
        names = ExpressionAttributeNames or {}
        import re
        for part in re.split(r", (?=[\w#.]+ = )", UpdateExpression[4:]):
            lhs, rhs = part.split(" = ")
            lhs = ".".join(names.get(p, p) for p in lhs.split("."))
            if rhs.startswith("if_not_exists"):
                if lhs not in item:
                    item[lhs] = ExpressionAttributeValues[rhs.split(", ")[-1].rstrip(")")]
                continue
            val = ExpressionAttributeValues[rhs]
            if "." in lhs:
                a, b = lhs.split(".", 1)
                item.setdefault(a, {})[b] = val
            else:
                item[lhs] = val


class CCF(Exception):
    pass


def load_checker(s3, signals, outcomes=()):
    fake = types.ModuleType("boto3")
    stab, otab = FakeTable(signals, "signal_id"), FakeTable(list(outcomes), "outcome_id")
    fake.client = lambda svc, *a, **k: s3 if svc == "s3" else types.SimpleNamespace(exceptions=types.SimpleNamespace(ConditionalCheckFailedException=CCF))
    fake.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: stab if n == "justhodl-signals" else otab)
    sys.modules["boto3"] = fake
    bc = types.ModuleType("botocore.config"); bc.Config = lambda **k: None
    sys.modules["botocore"] = types.ModuleType("botocore"); sys.modules["botocore.config"] = bc
    sl = types.ModuleType("_sentry_lite"); sl.track_errors = lambda f: f; sys.modules["_sentry_lite"] = sl
    spec = importlib.util.spec_from_file_location("oc_under_test", SRC)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod, stab, otab


def test_checker_rebuilds_the_ledger_writes_open_signals_once_and_keeps_expired_rows():
    s3 = world()
    old_row = GL._row(GL.normalize(sig(signal_id="gone#XYZ#2025", measure_against="XYZ")), 30, status="graded", correct=True,
                      graded_at="2026-01-01")
    s3.put_object("b", GL.LEDGER_KEY, GL.encode({}, [old_row]))
    signals = [sig(), sig(signal_id="t#CCC#2", measure_against="CCC", check_windows=["7", "300"]),
               sig(signal_id="done#AAA#1", status="complete", outcomes={"day_30": {"correct": True}}),
               {"signal_id": "smartmoney_CCC_1770044400", "ticker": "CCC", "direction": "UP", "logged_at": 1770044400, "check_windows": [7]}]
    existing = [{"outcome_id": "t#CCC#2_day_7", "signal_id": "t#CCC#2", "correct": False, "legacy": True}]
    mod, stab, otab = load_checker(s3, signals, existing)
    summary = mod.run(budget_s=60, now=NOW)
    doc, rows = GL.load(s3, "b")
    ids = {r[0] for r in rows}
    assert "gone#XYZ#2025|day_30" in ids and "done#AAA#1|day_30" in ids and "smartmoney_CCC_1770044400|day_7" in ids, ids
    assert otab.items["t#CCC#2_day_7"].get("legacy") is True, "an existing outcome row is never overwritten"
    assert otab.items["t#AAA#2026-02-02_day_30"]["outcome"]["lineage_contract"] == "outcome-lineage.v1"
    assert "done#AAA#1_day_30" not in otab.items and "smartmoney_CCC_1770044400_day_7" not in otab.items, "only open signals are written back"
    a = stab.items["t#AAA#2026-02-02"]
    assert a["status"] == "complete" and a["outcomes"]["day_30"]["correct"] is True and a["entry_mark"]["as_of"] == "2026-02-02"
    c = stab.items["t#CCC#2"]
    assert c["status"] == "partial" and "day_7" in c["outcomes"] and "day_300" not in c["outcomes"]
    assert summary["write_back"]["errors"] == 0, summary["write_back"]
    assert summary["write_back"]["graded_windows"] == 2 and summary["write_back"]["outcome_rows_already_present"] == 1
    assert s3.objects[GL.SUMMARY_KEY] and any(k.startswith(GL.HISTORY_ROOT) for k in s3.objects)
    import by_ticker
    shards = [json.loads(gzip.decompress(v)) for k, v in s3.objects.items() if k.startswith(by_ticker.ROOT)]
    T = {t: (d, v) for d in shards for t, v in d["t"].items()}
    assert len(shards) == 64 and {"AAA", "CCC", "XYZ"} <= set(T), sorted(T)
    d, v = T["CCC"]
    assert [x[2] for x in v] == [1] * len(v) and v[0][0] >= v[-1][0] and d["types"][v[0][1]], v
    assert mod.lambda_handler({"only": "by_ticker"}, None)["statusCode"] == 200
    # a second run finds nothing new to write and the same grades
    mod2, stab2, otab2 = load_checker(s3, list(stab.items.values()), list(otab.items.values()))
    s2 = mod2.run(budget_s=60, now=NOW)
    assert s2["write_back"]["graded_windows"] == 0 and s2["write_back"]["outcome_rows_written"] == 0
    assert GL.load(s3, "b")[1] == rows or [r[:-1] for r in GL.load(s3, "b")[1]] == [r[:-1] for r in rows]
    assert mod.lambda_handler({"validation_only": True}, None)["ok"]


def test_calibration_rows_are_clean_explicit_directional_grades_only():
    s3 = world()
    r1, _, _ = graded(s3, sig())
    r2, _, _ = graded(s3, sig(signal_id="t#CCC#n", measure_against="CCC", predicted_direction="NEUTRAL"))
    r3, _, _ = graded(s3, sig(prediction_origin="rank_observation"))
    out = list(GL.calibration_rows(r1 + r2 + r3))
    assert len(out) == 1 and out[0]["predicted_dir"] == "UP" and out[0]["outcome"]["return_pct"] > 0


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for name, fn in tests:
        fn()
        print("ok", name)
    print("outcome-checker tests passed: %d" % len(tests))
