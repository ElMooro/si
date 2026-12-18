"""free_lanes 2.0 alias kinds: route (JustHodl's own series service), imfsdmx (any IMF statistics flow), dbnomics,
and the yoy / mom / qoq transform."""
import json
import time
import unittest
from unittest.mock import patch

import free_lanes
from test_free_lanes_fred import FakeS3


class Kinds2(unittest.TestCase):
    def setUp(self):
        free_lanes._AM.update({"t": time.time(), "map": {
            "ECONOMICS:BGCU": {"kind": "route", "target": "oecd:OECD.SDD.STES,DSD_STES@DF_BTS,4.0:BGR.Q.CURT.PB.C.Y._Z.C.N"},
            "ECONOMICS:XXM0": {"kind": "imfsdmx", "flow": "MFS_CBS", "ver": "1.0.0", "key": "XXX.MB_XDC.M", "name": "M0"},
            "ECONOMICS:YYRSY": {"kind": "dbnomics", "provider": "Eurostat", "dataset": "sts_trtu_m", "series": "M.TOVV.G47.CA.PCH_SM.YY",
                                "transform": "yoy"},
            "BAD:ROUTE1": {"kind": "route", "target": "NASDAQ:AAPL"},
            "BAD:ROUTE2": {"kind": "route", "target": "fred:X/../Y"},
            "BAD:IMF1": {"kind": "imfsdmx", "flow": "MFS_CBS", "ver": "1.0.0", "key": "XXX+YYY.MB.M"},
            "BAD:DBN": {"kind": "dbnomics", "provider": "p", "dataset": "d", "series": "a..b"},
            "BAD:TR": {"kind": "route", "target": "fred:UNRATE", "transform": "log"},
            "ECONOMICS:ZZUP": {"kind": "dbnomics", "provider": "OECD", "dataset": "DF_TEST_MEI", "series": "ZZZ.LFUN74TT.ST.Q",
                               "scale": 1000},
            "ECONOMICS:EULTUR": {"kind": "dbnomics", "provider": "OECD", "dataset": "DSD_REG_LABOUR@DF_LAB",
                                 "series": "A.CTRY.EA21._Z.UNE_LT_RATE.Y_GT15._T.PT_LF_SUB"},
            "BAD:SCALE": {"kind": "dbnomics", "provider": "OECD", "dataset": "D", "series": "S", "scale": 7},
            "ECONOMICS:CLUP": {"kind": "ilo", "indicator": "UNE_TUNE_SEX_AGE_NB_M", "ref_area": "CHL", "scale": 1000},
            "BAD:ILO1": {"kind": "ilo", "indicator": "UNE_TUNE_SEX_AGE_NB", "ref_area": "CHL"},
            "BAD:ILO2": {"kind": "ilo", "indicator": "UNE_TUNE_SEX_AGE_NB_M", "ref_area": "CL&X"}}})

    def test_validation(self):
        for good in ("ECONOMICS:BGCU", "ECONOMICS:XXM0", "ECONOMICS:YYRSY"):
            self.assertTrue(free_lanes.handles(good), good)
        self.assertTrue(free_lanes.handles("ECONOMICS:ZZUP"))
        self.assertTrue(free_lanes.handles("ECONOMICS:EULTUR"))
        self.assertTrue(free_lanes.handles("ECONOMICS:CLUP"))
        for bad in ("BAD:ROUTE1", "BAD:ROUTE2", "BAD:IMF1", "BAD:DBN", "BAD:TR", "BAD:SCALE", "BAD:ILO1", "BAD:ILO2"):
            self.assertFalse(free_lanes.handles(bad), bad)

    def test_route_reads_proxy_series(self):
        rows = [["2024-%02d-01" % m, 0, 0, 0, 70 + m, 0] for m in range(1, 13)]
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps({"ohlc": rows}).encode())) as h:
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:BGCU")
        self.assertIn("/series?id=oecd%3AOECD.SDD.STES", h.call_args[0][0])
        self.assertEqual(out["ohlc"][-1], ["2024-12-01", 82.0, 82.0, 82.0, 82.0, 0])
        self.assertEqual(out["provider"], "OECD")

    def test_imfsdmx_monthly(self):
        xml = "".join('<Obs TIME_PERIOD="2025-M%02d" OBS_VALUE="%d"/>' % (m, 100 + m) for m in range(1, 13)).encode()
        with patch.object(free_lanes, "_http_h", return_value=(200, b"<x>" + xml + b"</x>")) as h:
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:XXM0")
        self.assertIn("IMF.STA,MFS_CBS,1.0.0/XXX.MB_XDC.M", h.call_args[0][0])
        self.assertEqual(out["ohlc"][0][0], "2025-01-01")
        self.assertEqual(out["ohlc"][-1][4], 112.0)
        self.assertEqual(out["name"], "M0")

    def test_dbnomics_with_yoy(self):
        per = ["2024-%02d" % m for m in range(1, 13)] + ["2025-%02d" % m for m in range(1, 13)]
        val = [100.0] * 12 + [105.0] * 11 + ["NA"]
        body = {"series": {"docs": [{"period": per, "value": val}]}}
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps(body).encode())):
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:YYRSY")
        self.assertEqual(len(out["ohlc"]), 11)
        self.assertEqual(out["ohlc"][-1][4], 5.0)
        self.assertIn("% change on a year", out["source"])

    def test_dbnomics_scale_thousands(self):
        body = {"series": {"docs": [{"period": ["%d-Q%d" % (y, q) for y in (2022, 2023, 2024) for q in range(1, 5)], "value": [130.0 + i for i in range(11)] + [144.0]}]}}
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps(body).encode())):
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:ZZUP")
        self.assertEqual(out["ohlc"][-1][4], 144000.0)
        self.assertIn("x1,000", out["source"])

    def test_ilo_monthly_thousands(self):
        lines = ["ref_area,source,indicator,sex,classif1,time,obs_value,obs_status"]
        lines += ["CHL,BA:1,UNE_TUNE_SEX_AGE_NB_M,SEX_T,AGE_YTHADULT_YGE15,2025M%02d,%.3f," % (m, 990 + m) for m in range(1, 13)]
        lines += ["ARG,BA:1,UNE_TUNE_SEX_AGE_NB_M,SEX_T,AGE_YTHADULT_YGE15,2025M12,5.0,"]
        with patch.object(free_lanes, "_http", return_value=(200, ("\ufeff" + "\n".join(lines)).encode())) as h:
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:CLUP")
        self.assertIn("rplumber.ilo.org/data/indicator/?id=UNE_TUNE_SEX_AGE_NB_M&ref_area=CHL", h.call_args[0][0])
        self.assertEqual(len(out["ohlc"]), 12)
        self.assertEqual(out["ohlc"][-1][0], "2025-12-01")
        self.assertEqual(out["ohlc"][-1][4], 1002000.0)
        self.assertEqual(out["provider"], "ILO")

    def test_transform_daily_yoy_tolerates_gaps(self):
        pts = [("2024-12-16", 100.0), ("2025-12-16", 110.0), ("2025-12-17", 99.0)]
        out = free_lanes._transform(pts, "yoy")
        self.assertEqual(out, [("2025-12-16", 10.0), ("2025-12-17", -1.0)])


if __name__ == "__main__":
    unittest.main()
