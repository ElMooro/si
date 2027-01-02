"""A whole offline run on synthetic feeds: old series end early, stored ones run on, and a
deposit rate decided for the next day is already published. No network and no AWS."""
import io
import json
import sys
import types
import unittest
from datetime import date, timedelta
from pathlib import Path

ENGINE = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def months(first, last):
    y, m = map(int, first.split("-"))
    out = []
    while f"{y}-{m:02d}" <= last:
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def days(first, last):
    d, end, out = date.fromisoformat(first), date.fromisoformat(last), []
    while d <= end:
        out.append(d.isoformat())
        d += timedelta(days=1)
    return out


DFR = [(d, 2.75 if d >= "2026-12-23" else 2.5) for d in days("2026-01-01", "2026-12-23")]
ECB = {
    "EST/B.EU000A2X2A25.WT": [("2026-12-21", 2.445), ("2026-12-22", 2.446)],
    "FM/D.U2.EUR.4F.KR.DFR.LEV": DFR,
    "MIR/M.U2.B.A2A.A.R.A.2240.EUR.N": [(m, 3.7) for m in months("2025-05", "2026-09")] + [("2026-10", 3.81)],
    "STS/M.I9.Y.PROD.NS0010.4.000": [(m, 100.0) for m in months("2020-01", "2025-09")],
    "BSI/M.U2.Y.V.M10.X.I.U2.2300.Z01.A": [(m, 2.4) for m in months("2015-01", "2026-10")],
    "ICP/M.U2.N.000000.4.INX": [(m, 100 * 1.02 ** (i / 12)) for i, m in enumerate(months("2014-01", "2025-12"))],
    "EWT/Q.U2.N.WT.INWR._T.4F0.GY": [("2027-Q4", 2.55)],
}
for cc, v in {"DE": 3.29, "IT": 4.49, "FR": 4.81, "ES": 3.89, "PT": 3.7, "GR": 4.2}.items():
    ECB[f"IRS/M.{cc}.L.L40.CI.0000.EUR.N.Z"] = [("2026-11", v)]
HIST = {
    "hicp_headline": [(m, 3.7) for m in months("1997-01", "2026-11")],
    "hicp_core": [(m, 2.4) for m in months("1997-01", "2026-11")],
    "hicp_services": [(m, 3.1) for m in months("1997-01", "2026-11")],
    "hicp_energy": [(m, 17.9) for m in months("1997-01", "2026-11")],
    "hicp_food": [(m, 1.6) for m in months("1997-01", "2026-11")],
    "hicp_goods_ex_energy": [(m, 1.1) for m in months("1997-01", "2026-11")],
    "indprod_total": [(m, 99.0 if m >= "2026-01" else 100.0) for m in months("1997-01", "2026-10")],
    "conf_industrial": [(m, -5.1 if i % 2 else -4.1) for i, m in enumerate(months("1980-01", "2026-11"))],
    "conf_consumer": [(m, -16.9 if i % 2 else -15.9) for i, m in enumerate(months("1985-01", "2026-11"))],
    "wages_negotiated": [(m, 2.5) for m in months("1997-01", "2026-09")] + [("2026-10", 2.6)],
}


class Store:
    def __init__(self, hist):
        self.hist, self.doc = hist, None

    def get_object(self, Bucket, Key):
        hid = Key.split("/")[-1][:-5]
        if hid not in self.hist:
            raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps({"points": self.hist[hid], "first_date": self.hist[hid][0][0]}).encode())}

    def put_object(self, Bucket, Key, Body, **_):
        if Key == "data/ecb-derived.json":
            self.doc = json.loads(Body)


def run(ecb, hist):
    for name in ("anthropic_shim", "boto3", "managed_secret"):
        sys.modules[name] = types.ModuleType(name)
    sys.modules["boto3"].client = lambda *a, **k: None
    sys.modules["managed_secret"].managed_secret = lambda *a, **k: "x"
    try:
        m = types.ModuleType("ecb_derived_under_test")
        m.__dict__["__file__"] = str(ENGINE)
        exec(compile(ENGINE.read_text(encoding="utf-8"), str(ENGINE), "exec"), m.__dict__)
    finally:
        for name in ("anthropic_shim", "boto3", "managed_secret"):
            sys.modules.pop(name, None)

    def closed(*_a, **_k):
        raise OSError("offline")
    m.urllib = types.SimpleNamespace(request=types.SimpleNamespace(urlopen=closed, Request=lambda *a, **k: None))
    m.ecb_csv = lambda key, last_n=None, start=None: list(ecb.get(key, []))[-(last_n or 10 ** 6):]
    m.ecb_multi = lambda path, **_k: {"ICP.M.U2.N.000000.4.ANR": [("2025-11", 2.1), ("2025-12", 1.9)],
                                      "ICP.M.U2.N.GOODS0.4.ANR": [("2025-12", 0.7)]} if path.startswith("ICP") else {}
    m._ecb_prefetch = lambda: 0
    m.fred_series = lambda sid: []
    m.s3 = Store(hist)
    m.lambda_handler({}, None)
    return m.s3.doc


class CurrentInputs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc = run(ECB, HIST)
        cls.ind = cls.doc["indicators"]

    def test_overnight_rate_meets_the_deposit_rate_of_its_own_day(self):
        self.assertEqual(self.ind["estr_dfr_dislocation"]["spread_bp"], -5.4)
        self.assertEqual(self.doc["rates_curve"]["dfr_pct"], 2.5)
        self.assertEqual(self.doc["rates_curve"]["dfr_latest_pct"], 2.75)

    def test_lending_premium_uses_the_deposit_rate_of_the_lending_month(self):
        p = self.ind["bank_pass_through_premium"]
        self.assertEqual((p["dfr_pct"], p["premium_pct"], p["premium_3m_ago_pct"]), (2.5, 1.31, 1.2))

    def test_inflation_is_the_newest_month_and_an_old_part_is_empty(self):
        i = self.doc["inflation"]
        self.assertEqual((i["as_of"], i["headline_yoy"], i["core_yoy"], i["services_yoy"], i["energy_yoy"]),
                         ("2026-11", 3.7, 2.4, 3.1, 17.9))
        self.assertIsNone(i["goods_yoy"])

    def test_output_confidence_money_and_wages_are_current(self):
        self.assertEqual((self.ind["ea_industrial_production"]["as_of"], self.ind["ea_industrial_production"]["ip_yoy_pct"]), ("2026-10", -1.0))
        self.assertEqual(self.ind["ea_confidence"]["as_of"], "2026-11")
        self.assertEqual((self.ind["real_m1_growth"]["as_of"], self.ind["real_m1_growth"]["real_m1_growth_pct"], self.ind["real_m1_growth"]["signal"]), ("2026-10", -1.3, "WATCH"))
        w = self.ind["wage_persistence"]
        self.assertEqual((w["official_yoy"], w["as_of"], w["tracker_fwd_to"]), (2.6, "2026-10", "2027-Q4"))
        self.assertEqual(self.doc["wages"]["negotiated_1y_ago"], 2.5)

    def test_any_country_over_the_line_counts(self):
        f = self.ind["fragmentation_stress"]
        self.assertEqual((f["signal"], f["widest"], f["widest_bp"], f["it_de_bp"]), ("WATCH", "FR", 152, 120))

    def test_empty_feeds_give_no_score(self):
        doc = run({}, {})
        self.assertNotIn("score_0_100", doc["dump_score"])
        self.assertNotIn("inflation_headline", doc)


if __name__ == "__main__":
    unittest.main()
