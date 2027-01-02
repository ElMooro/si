"""justhodl-bis-xru offline tests: the parser, the refusal rule and whole runs against a made-up answer.
No network, no AWS.  Every value here is made up.

Run: python3 aws/lambdas/justhodl-bis-xru/tests/run_tests.py
"""
import gzip
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.puts.append(Key)


FAKE = FakeS3()
boto3 = types.ModuleType("boto3")
boto3.client = lambda *a, **k: FAKE
sys.modules["boto3"] = boto3

import xru_bank as B            # noqa: E402
import lambda_function as L     # noqa: E402

HEAD = "FREQ,REF_AREA,CURRENCY,COLLECTION,UNIT_MULT,DECIMALS,AVAILABILITY,TITLE,TIME_PERIOD,OBS_VALUE,OBS_STATUS,OBS_PRE_BREAK,OBS_CONF"


def answer(n_areas=160, last=(2026, 10), months=220, skip=None):
    """A made-up answer: n economies, `months` months ending at `last`, both collections."""
    lines = [HEAD]
    for i in range(n_areas):
        area, ccy = "A%02X" % i if i else "XM", "C%02X" % i if i else "EUR"
        y, m = last
        periods = []
        for _ in range(months):
            periods.append("%04d-%02d" % (y, m))
            y, m = (y, m - 1) if m > 1 else (y - 1, 12)
        for k, period in enumerate(reversed(periods)):
            if skip and (area, period) in skip:
                continue
            for coll, bump in (("E", 0.0), ("A", 0.25)):
                lines.append('M,%s,%s,%s,0,6,A, Exchange rates against USD Land %d - Land %d money - Monthly - %s,%s,%s,A,,F' % (
                    area, ccy, coll, i, i, "End of period" if coll == "E" else "Average", period, 10.0 + i + k * 0.01 + bump))
    lines.append('D,XM,EUR,A,0,6,A, daily row,2026-10-30,0.9,A,,F')            # another frequency: not this bank's
    lines.append('M,XM,EUR,E,0,6,A, Exchange rates against USD Euro area - Euro - Monthly - End of period,2026-11,,M,,F')   # a blank value is no print
    return "\n".join(lines) + "\n"


def test_the_parser_keeps_monthly_values_in_order_and_nothing_else():
    areas = B.parse(answer(n_areas=3, months=4, skip={("A01", "2026-08")}))
    assert sorted(areas) == ["A01", "A02", "XM"] and areas["XM"]["ccy"] == "EUR" and areas["XM"]["name"] == "Land 0 - Land 0 money"
    assert areas["XM"]["E"]["d"] == ["2026-07", "2026-08", "2026-09", "2026-10"] and areas["XM"]["E"]["v"][-1] == 10.03 and areas["XM"]["A"]["v"][-1] == 10.28
    assert areas["A01"]["E"]["d"] == ["2026-07", "2026-09", "2026-10"], "a month the BIS has no value for is absent, not filled"
    assert B.newest(areas) == "2026-10" and B.months_between("2026-06", "2026-10") == 4 and B.months_between("2025-11", "2026-02") == 3
    assert B.name_of(" Exchange rates against USD Ghana - Ghana cedi - Monthly - End of period") == "Ghana - Ghana cedi"


def test_an_answer_that_is_not_the_whole_file_replaces_nothing():
    whole = B.parse(answer())
    values = sum(len(a[c]["d"]) for a in whole.values() for c in B.COLLECTIONS)
    assert B.check(whole, values, "2026-11") is None and B.check(whole, values, "2027-02") is None
    assert "older than 4 months" in B.check(whole, values, "2027-03")
    assert "not the whole file" in B.check(B.parse(answer(n_areas=40)), values, "2026-11")
    assert "monthly values" in B.check(whole, 100, "2026-11")
    assert "newest month" in B.check({}, 0, "2026-11") or "economies" in B.check({}, 0, "2026-11")


def test_the_document():
    areas = B.parse(answer())
    doc = B.document(areas, "2026-11-29T21:37:00+00:00", "src", "abc")
    assert doc["schema"] == "bis-xru-monthly.v1" and doc["newest"] == "2026-10" and doc["counts"]["areas"] == 160 and doc["counts"]["values"] == 160 * 220 * 2
    assert doc["counts"]["newest_month_of_each_area"] == {"2026-10": 160} and doc["areas"]["XM"]["E"]["d"][0] == "2008-07" and "per" not in doc["unit"]
    json.dumps(doc, allow_nan=False)


def test_whole_runs_write_only_what_changed():
    text = answer()
    L.ask = lambda *a, **k: text
    FAKE.store.clear()
    FAKE.puts.clear()
    dry = L.lambda_handler({"dry_run": True}, None)
    assert dry["dry_run"] and dry["areas"] == 160 and dry["changed"] and FAKE.puts == []
    out = L.lambda_handler({}, None)
    assert out["changed"] and FAKE.puts == [L.RAW_KEY, L.BANK_KEY, L.SUMMARY_KEY], "the summary is written last, after what it points at"
    bank = json.loads(gzip.decompress(FAKE.store[L.BANK_KEY]))
    assert bank["sha256"] == out["sha256"] and bank["areas"]["XM"]["E"]["v"][-1] == 12.19 and gzip.decompress(FAKE.store[L.RAW_KEY]).decode() == text
    FAKE.puts.clear()
    again = L.lambda_handler({}, None)                                       # the BIS changed nothing: only the small summary is written
    assert not again["changed"] and FAKE.puts == [L.SUMMARY_KEY] and again["changed_at"] == out["changed_at"]
    newer = answer(last=(2026, 11))
    L.ask = lambda *a, **k: newer
    FAKE.puts.clear()
    third = L.lambda_handler({}, None)
    assert third["changed"] and third["newest"] == "2026-11" and FAKE.puts == [L.RAW_KEY, L.BANK_KEY, L.SUMMARY_KEY]
    thin = answer(n_areas=12)
    L.ask = lambda *a, **k: thin
    FAKE.puts.clear()
    try:
        L.lambda_handler({}, None)
    except RuntimeError as exc:
        assert "replaces nothing" in str(exc) and FAKE.puts == []
    else:
        raise AssertionError("a thin answer was banked")
    assert json.loads(gzip.decompress(FAKE.store[L.BANK_KEY]))["newest"] == "2026-11", "what the bank held stands"


def test_one_request_one_door():
    src = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    assert src.count("urlopen(") == 1 and src.count("https://") == 1 and "stats.bis.org/api/v1/data/WS_XRU/M.../all?startPeriod=2000-01&format=csv" in src
    assert "delete_object" not in src and "\x40" not in src and "api_key" not in src.lower()


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
