"""free_lanes 2.8: OECD and BIS SDMX series by key, and the troy-ounce factor for gold reserves."""
import json
import time
import unittest
from unittest.mock import patch

import free_lanes
from test_library_rows import LibraryRows  # noqa: F401  (run with this module)
from test_free_lanes_fred import FakeS3

OECD_CSV = ("DATAFLOW,REF_AREA,FREQ,MEASURE,TIME_PERIOD,OBS_VALUE\n" +
            "".join("OECD.SDD.STES:DSD_STES@DF_BTS(4.0),DEU,M,BCICP,2026-%02d,%s\n" % (m, 95 + m / 10) for m in range(1, 11)))
BIS_CSV = "FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE\n" + "".join("M,US,2026-%02d,%s\n" % (m, 4.0 + m / 100) for m in range(1, 11))
GOLD = [("2026-%02d-01" % m, 261498000.0) for m in range(1, 11)]


class Sdmx(unittest.TestCase):
    def setUp(self):
        free_lanes._AM.update({"t": time.time(), "map": {
            "ECONOMICS:DEBCOI": {"kind": "oecdsdmx", "flow": "OECD.SDD.STES,DSD_STES@DF_BTS,4.0", "key": "DEU.M.BCICP.PB.C.N._Z._Z.N", "name": "Germany business confidence"},
            "ECONOMICS:USCBBS": {"kind": "bissdmx", "flow": "WS_CBTA", "key": "M.US.B.USD", "name": "US central bank assets"},
            "ECONOMICS:XXGRES": {"kind": "imfsdmx", "flow": "IRFCL", "ver": "11.0.0", "key": "USA.IRFCLDT1_IRFCL56_FTO.M", "scale": 3.11034768e-05, "name": "gold"},
            "ECONOMICS:BADKIND": {"kind": "oecdsdmx", "flow": "http://evil", "key": "A.B"}}})

    def test_entries_checked(self):
        self.assertIsNotNone(free_lanes._alias_entry("ECONOMICS:DEBCOI"))
        self.assertIsNotNone(free_lanes._alias_entry("ECONOMICS:USCBBS"))
        self.assertIsNotNone(free_lanes._alias_entry("ECONOMICS:XXGRES"))
        self.assertIsNone(free_lanes._alias_entry("ECONOMICS:BADKIND"))

    def test_oecd_csv(self):
        with patch.object(free_lanes, "_http_h", return_value=(200, OECD_CSV.encode())) as h:
            out = free_lanes.alias_lane(FakeS3(), "b", "ECONOMICS:DEBCOI")
        self.assertIn("sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_BTS,4.0/DEU.M.BCICP", h.call_args[0][0])
        self.assertEqual(len(out["ohlc"]), 10)
        self.assertEqual(out["ohlc"][-1][0], "2026-10-01")
        self.assertAlmostEqual(out["ohlc"][-1][4], 96.0)

    def test_bis_csv(self):
        with patch.object(free_lanes, "_http_h", return_value=(200, BIS_CSV.encode())) as h:
            out = free_lanes.alias_lane(FakeS3(), "b", "ECONOMICS:USCBBS")
        self.assertIn("stats.bis.org/api/v2/data/dataflow/BIS/WS_CBTA/1.0/M.US.B.USD?", h.call_args[0][0])
        self.assertAlmostEqual(out["ohlc"][-1][4], 4.10)

    def test_gold_at_sdr35_to_tonnes(self):
        free_lanes._AM["map"]["ECONOMICS:USGRES"] = {"kind": "imfsdmx", "flow": "IL", "ver": "13.0.1", "key": "USA.GOLD35P_REVS.XDR.M",
                                                    "scale": 8.886707657142857e-07, "name": "US gold"}
        with patch.object(free_lanes, "_kind2_points", return_value=[("2026-%02d-01" % m, 9152462418.4) for m in range(1, 11)]):
            out = free_lanes.alias_lane(FakeS3(), "b", "ECONOMICS:USGRES")
        self.assertAlmostEqual(out["ohlc"][-1][4], 8133.46, delta=0.1)
        self.assertIn("SDR 35 an ounce", str(out))

    def test_china_counts_in_hundred_millions(self):
        free_lanes._AM["map"]["ECONOMICS:CNM0"] = {"kind": "route", "target": "lib:china-money/PBoC-tables.money.m0", "scale": 100000000.0, "name": "China M0"}
        with patch.object(free_lanes, "_kind2_points", return_value=[("2026-%02d-01" % m, 151276.12) for m in range(1, 11)]):
            out = free_lanes.alias_lane(FakeS3(), "b", "ECONOMICS:CNM0")
        self.assertAlmostEqual(out["ohlc"][-1][4], 15127612000000.0, delta=1)

    def test_a_kept_copy_of_another_series_is_not_served(self):
        from datetime import datetime, timezone
        e = {"kind": "route", "target": "lib:ns-mongolia/B", "name": "Mongolia Manufacturing Production YoY"}
        rows = lambda v: [["2026-%02d-01" % m, v, v, v, v, 0] for m in range(1, 11)]
        free_lanes._AM["map"]["ECONOMICS:MNMPRYY"] = e
        for kept, want in ((dict(e, target="lib:ns-mongolia/A"), 9.8), (dict(e, name="the same series under an older name"), 1.0)):
            with patch.object(free_lanes, "_get", return_value=({"entry": kept, "ohlc": rows(1.0)}, datetime.now(timezone.utc))), \
                    patch.object(free_lanes, "_kind2_points", return_value=[("2026-%02d-01" % m, 9.8) for m in range(1, 11)]):
                out = free_lanes.alias_lane(FakeS3(), "b", "ECONOMICS:MNMPRYY")
            self.assertEqual(out["ohlc"][-1][4], want)

    def test_route_reads_observations(self):
        free_lanes._AM["map"]["ECONOMICS:USGDPMAN"] = {"kind": "route", "target": "fred:USMANRQGSP", "scale": 1000000, "name": "x"}
        body = json.dumps({"id": "fred:USMANRQGSP", "obs": [["2024-%02d-01" % m, 2400000.0 + m] for m in range(1, 13)]}).encode()
        with patch.object(free_lanes, "_http", return_value=(200, body)):
            out = free_lanes.alias_lane(FakeS3(), "b", "ECONOMICS:USGDPMAN")
        self.assertEqual(len(out["ohlc"]), 12)
        self.assertAlmostEqual(out["ohlc"][-1][4], 2400012.0e6)

    def test_gold_ounces_to_tonnes(self):
        with patch.object(free_lanes, "_kind2_points", return_value=GOLD):
            out = free_lanes.alias_lane(FakeS3(), "b", "ECONOMICS:XXGRES")
        self.assertAlmostEqual(out["ohlc"][-1][4], 8133.46, places=1)
        self.assertIn("troy ounces in tonnes", str(out))


if __name__ == "__main__":
    unittest.main()
