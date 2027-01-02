"""free_lanes 1.2 alias lane: only mapped ids; Yahoo through the proxy, World Bank and IMF DataMapper yearly."""
import json
import time
import unittest
from unittest.mock import patch

import free_lanes
from test_free_lanes_fred import FakeS3


class AliasLane(unittest.TestCase):
    def setUp(self):
        free_lanes._AM.update({"t": time.time(), "map": {
            "EURONEXT:N100": {"kind": "yahoo", "symbol": "^N100", "name": "Euronext 100"},
            "ECONOMICS:AFUR": {"kind": "worldbank", "ind": "SL.UEM.TOTL.NE.ZS", "iso3": "AFG"},
            "ECONOMICS:AEGDG": {"kind": "imfdm", "ind": "GGXWDG_NGDP", "iso3": "ARE", "through": "2024"},
            "FTSE:TW50": {"kind": "fmp", "symbol": "^TSE50"},
            "ECONOMICS:ALINTR": {"kind": "imf", "key": "MFS_IR:ALB.MFS166_RT_PT_A_PT.M", "name": "Albania Interest Rate"},
            "BAD:IMF": {"kind": "imf", "key": "MFS_IR:ALB.NOT_A_REVIEWED_KEY.M"},
            "BAD:ONE": {"kind": "yahoo", "symbol": "x/../y"},
            "BAD:TWO": {"kind": "worldbank", "ind": "SL.UEM", "iso3": "AF"}}})

    def test_only_valid_mapped_ids(self):
        self.assertTrue(free_lanes.handles("euronext:n100"))
        self.assertFalse(free_lanes.handles("BAD:ONE"))
        self.assertFalse(free_lanes.handles("BAD:TWO"))
        self.assertFalse(free_lanes.handles("EURONEXT:AEX"))

    def test_yahoo_bars_banked(self):
        bars = [{"time": 1765756800 + 86400 * i, "open": 10 + i, "high": 11 + i, "low": 9 + i, "close": 10.5 + i, "value": 5}
                for i in range(40)]
        s3 = FakeS3()
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": bars}).encode())) as h:
            out = free_lanes.bars(s3, "b", "EURONEXT:N100")
            self.assertEqual(len(out["ohlc"]), 40)
            self.assertEqual(out["ohlc"][0], ["2025-12-15", 10.0, 11.0, 9.0, 10.5, 5.0])
            self.assertEqual(out["provider"], "Yahoo")
            self.assertEqual(out["name"], "Euronext 100")
            self.assertIn("symbol=%5EN100", h.call_args[0][0])
            free_lanes.bars(s3, "b", "EURONEXT:N100")
            self.assertEqual(h.call_count, 1)

    def test_yahoo_one_bar_max_falls_back_to_ten_years(self):
        one = [{"time": 1765756800, "open": 5, "high": 5, "low": 5, "close": 5, "value": 0}]
        many = [{"time": 1765756800 + 86400 * i, "open": 10 + i, "high": 11 + i, "low": 9 + i, "close": 10.5 + i, "value": 5}
                for i in range(60)]

        def fake(url, timeout=40):
            return 200, json.dumps({"bars": one if "range=max" in url else many}).encode()
        with patch.object(free_lanes, "_http", side_effect=fake) as h:
            out = free_lanes.bars(FakeS3(), "b", "EURONEXT:N100")
        self.assertEqual(len(out["ohlc"]), 60)
        self.assertIn("range=10y", h.call_args_list[-1][0][0])

    def test_worldbank_yearly(self):
        rows = [{"date": str(y), "value": 10.0 + y - 2010} for y in range(2010, 2024)] + [{"date": "2024", "value": None}]
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps([{"pages": 1}, rows]).encode())):
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:AFUR")
        self.assertEqual(out["ohlc"][-1], ["2023-01-01", 23.0, 23.0, 23.0, 23.0, 0])
        self.assertEqual(out["provider"], "World Bank")

    def test_imf_cut_at_last_actual_year(self):
        vals = {"values": {"GGXWDG_NGDP": {"ARE": {str(y): 30.0 + y - 2010 for y in range(2010, 2031)}}}}
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps(vals).encode())):
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:AEGDG")
        self.assertEqual(out["ohlc"][-1][0], "2024-01-01")

    def test_fmp_kind_reads_fmp_history(self):
        import fmp_lane
        rows = [["2026-12-%02d" % d, 1.0, 1.0, 1.0, 1.0, 0] for d in range(1, 11)]
        with patch.object(fmp_lane, "history", return_value=rows) as h:
            out = free_lanes.bars(FakeS3(), "b", "FTSE:TW50")
        h.assert_called_once_with("^TSE50")
        self.assertEqual(out["provider"], "FMP")
        self.assertEqual(len(out["ohlc"]), 10)

    def test_too_short_is_none(self):
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps({"bars": []}).encode())):
            self.assertIsNone(free_lanes.bars(FakeS3(), "b", "EURONEXT:N100"))


if __name__ == "__main__":
    unittest.main()


class AliasImf(AliasLane):
    def test_imf_kind_reviewed_keys_only(self):
        self.assertTrue(free_lanes.handles("ECONOMICS:ALINTR"))
        self.assertFalse(free_lanes.handles("BAD:IMF"))

    def test_imf_monthly_rows(self):
        import imf_series
        obs = [["2025-%02d-01" % m, 2.75 if m < 6 else 2.5] for m in range(1, 11)] + [["2025-11-01", None]]
        with patch.object(imf_series, "fetch", return_value={"obs": obs}) as f:
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:ALINTR")
        self.assertEqual(f.call_args[0][0], "imf:MFS_IR:ALB.MFS166_RT_PT_A_PT.M")
        self.assertEqual(len(out["ohlc"]), 10)
        self.assertEqual(out["ohlc"][-1][4], 2.5)
        self.assertEqual(out["provider"], "IMF")
        self.assertEqual(out["name"], "Albania Interest Rate")


class AliasOfficial(unittest.TestCase):
    """v1.4: CSI index closes by code, official 2-year yields, IMF WEO by vintage."""

    def setUp(self):
        free_lanes._AM.update({"t": time.time(), "map": {
            "SSE:000300": {"kind": "csi", "code": "000300", "name": "CSI 300"},
            "TVC:CA02Y": {"kind": "boc", "series": "BD.CDN.2YR.DQ.YLD"},
            "TVC:AU02Y": {"kind": "rba", "series": "FCMYGBAG2D"},
            "TVC:JP02Y": {"kind": "mof", "series": "2Y"},
            "ECONOMICS:NZGDG": {"kind": "weo", "flow": "IMF.RES,WEO_2026_APR_VINTAGE,1.0.0", "iso3": "NZL",
                                "ind": "GGXWDG_NGDP", "through": "2025"},
            "ECONOMICS:GHGDG": {"kind": "weo", "flow": "latest", "iso3": "GHA", "ind": "GGXWDG_NGDP", "through": "auto"},
            "MULTPL:SP500_PE_RATIO_MONTH": {"kind": "shiller", "field": "pe"},
            "MULTPL:SP500_EARNINGS_GROWTH_QUARTER": {"kind": "shiller", "field": "egrowth", "freq": "Q"},
            "BAD:SHILLER": {"kind": "shiller", "field": "psr"},
            "BAD:CSI": {"kind": "csi", "code": "../x"},
            "BAD:BOC": {"kind": "boc", "series": "SOMETHING.ELSE"},
            "BAD:WEO": {"kind": "weo", "flow": "OTHER,FLOW,1.0", "iso3": "NZL", "ind": "X"}}})

    def test_validation(self):
        for t in ("SSE:000300", "TVC:CA02Y", "TVC:AU02Y", "TVC:JP02Y", "ECONOMICS:NZGDG", "ECONOMICS:GHGDG", "MULTPL:SP500_PE_RATIO_MONTH"):
            self.assertTrue(free_lanes.handles(t), t)
        for t in ("BAD:CSI", "BAD:BOC", "BAD:WEO", "BAD:SHILLER"):
            self.assertFalse(free_lanes.handles(t), t)

    def test_csi_rows(self):
        data = {"data": [{"tradeDate": "202612%02d" % d, "open": 3900 + d, "high": 3950 + d, "low": 3890 + d,
                          "close": 3920.5 + d, "tradingVol": 100} for d in range(1, 11)]}
        with patch.object(free_lanes, "_http_h", return_value=(200, json.dumps(data).encode())) as h:
            out = free_lanes.bars(FakeS3(), "b", "SSE:000300")
        self.assertIn("indexCode=000300", h.call_args[0][0])
        self.assertEqual(out["ohlc"][0], ["2026-12-01", 3901.0, 3951.0, 3891.0, 3921.5, 100.0])
        self.assertEqual(out["provider"], "CSI")
        self.assertEqual(out["name"], "CSI 300")

    def test_boc_rows(self):
        obs = {"observations": [{"d": "2026-11-%02d" % d, "BD.CDN.2YR.DQ.YLD": {"v": "3.%02d" % d}} for d in range(1, 11)]}
        with patch.object(free_lanes, "_http", return_value=(200, json.dumps(obs).encode())):
            out = free_lanes.bars(FakeS3(), "b", "TVC:CA02Y")
        self.assertEqual(out["ohlc"][-1][4], 3.10)
        self.assertEqual(out["provider"], "Bank of Canada")

    def test_rba_rows(self):
        lines = ["F2 CAPITAL MARKET YIELDS", "Series ID,FCMYGBAG2D,FCMYGBAG3D"] + \
                ["%02d-Dec-2026,4.5%d,4.4" % (d, d) for d in range(1, 10)] + ["10-Dec-2026,,4.4"]
        with patch.object(free_lanes, "_http", return_value=(200, "\n".join(lines).encode())):
            out = free_lanes.bars(FakeS3(), "b", "TVC:AU02Y")
        self.assertEqual(len(out["ohlc"]), 9)
        self.assertEqual(out["ohlc"][-1][:2], ["2026-12-09", 4.59])
        self.assertEqual(out["provider"], "RBA")

    def test_mof_rows(self):
        lines = ["Interest Rate", "Date,1Y,2Y,3Y"] + ["2026/12/%d,1.1,1.8%d,1.9" % (d, d) for d in range(1, 11)] + ["2026/12/11,1.1,-,1.9"]
        with patch.object(free_lanes, "_http", return_value=(200, "\n".join(lines).encode())):
            out = free_lanes.bars(FakeS3(), "b", "TVC:JP02Y")
        self.assertEqual(out["ohlc"][0][:2], ["2026-12-01", 1.81])
        self.assertEqual(len(out["ohlc"]), 10)
        self.assertEqual(out["provider"], "Japan MOF")

    def test_weo_cut_at_through(self):
        xml = "".join('<Obs TIME_PERIOD="%d" OBS_VALUE="%s"/>' % (y, 40 + y - 2010) for y in range(2010, 2031))
        with patch.object(free_lanes, "_http", return_value=(200, xml.encode())) as h:
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:NZGDG")
        self.assertIn("WEO_2026_APR_VINTAGE", h.call_args[0][0])
        self.assertEqual(out["ohlc"][-1][:2], ["2025-01-01", 55.0])
        self.assertEqual(out["provider"], "IMF")
        self.assertIn("2026_APR", out["source"])

    def test_weo_latest_follows_newest_vintage(self):
        free_lanes._WEO.update({"t": 0.0, "flow": None})
        flows = b'<str:Dataflow id="WEO_2025_OCT_VINTAGE"/><str:Dataflow id="WEO_2026_APR_VINTAGE"/><str:Dataflow id="WEO"/>'
        xml = "".join('<Obs TIME_PERIOD="%d" OBS_VALUE="%s"/>' % (y, 40 + y - 2010) for y in range(2010, 2031)).encode()
        with patch.object(free_lanes, "_http", side_effect=[(200, flows), (200, xml)]) as h:
            out = free_lanes.bars(FakeS3(), "b", "ECONOMICS:GHGDG")
        self.assertIn("dataflow", h.call_args_list[0][0][0])
        self.assertIn("WEO_2026_APR_VINTAGE,1.0.0/GHA.GGXWDG_NGDP.A", h.call_args_list[1][0][0])
        self.assertEqual(out["ohlc"][-1][:2], ["2025-01-01", 55.0])
        self.assertIn("newest edition", out["source"])

    def test_shiller_pe_and_quarter_growth(self):
        rows = ["Date,SP500,Dividend,Earnings,Consumer Price Index,Long Interest Rate,Real Price,Real Dividend,Real Earnings,PE10"]
        for y in (2023, 2024, 2025, 2026):
            for m in range(1, 13):
                e = "" if (y, m) > (2026, 9) else "%.2f" % (100 + (y - 2023) * 12 + m)
                rows.append("%d-%02d-01,%.1f,1,%s,300,4,1,1,%s,%.2f" % (y, m, 4000 + m, e, e, 30 + m / 10))
        csv = "\n".join(rows).encode()
        with patch.object(free_lanes, "_http", return_value=(200, csv)):
            pe = free_lanes.bars(FakeS3(), "b", "MULTPL:SP500_PE_RATIO_MONTH")
        self.assertEqual(pe["ohlc"][-1][0], "2026-09-01")
        self.assertAlmostEqual(pe["ohlc"][-1][4], 4009 / 145, places=4)
        self.assertIn("Shiller", pe["source"])
        with patch.object(free_lanes, "_http", return_value=(200, csv)):
            g = free_lanes.bars(FakeS3(), "b", "MULTPL:SP500_EARNINGS_GROWTH_QUARTER")
        self.assertEqual([r[0] for r in g["ohlc"]][-3:], ["2026-03-01", "2026-06-01", "2026-09-01"])
        self.assertAlmostEqual(g["ohlc"][-1][4], (145 / 133 - 1) * 100, places=4)


class AliasOfficialFiles(unittest.TestCase):
    """free_lanes 1.9: VSTOXX from STOXX's own file, VIX futures front month from Cboe's per-contract files."""

    def setUp(self):
        free_lanes._AM.update({"t": time.time(), "map": {"CBOE:VX1!": {"kind": "yahoo", "symbol": "VX=F"}}})

    def test_builtins_win_over_s3_map(self):
        self.assertTrue(free_lanes.handles("stoxx:v2tx"))
        self.assertEqual(free_lanes._alias_entry("CBOE:VX1!")["kind"], "cboe_vx")

    def test_stoxx_rows(self):
        txt = "\n".join(["Date;Symbol;Indexvalue"] + ["%02d.12.2026;V2TX;%.4f" % (d, 18 + d / 10) for d in range(1, 11)] +
                        ["11.12.2026;V2TX;0", "12.12.2026;OTHER;5"]).encode()
        with patch.object(free_lanes, "_http", return_value=(200, txt)) as h:
            out = free_lanes.bars(FakeS3(), "b", "STOXX:V2TX")
        self.assertIn("h_v2tx.txt", h.call_args[0][0])
        self.assertEqual(len(out["ohlc"]), 10)
        self.assertEqual(out["ohlc"][-1][0], "2026-12-10")
        self.assertAlmostEqual(out["ohlc"][-1][4], 19.0)
        self.assertEqual(out["provider"], "STOXX")
        self.assertEqual(out["name"], "Euro Stoxx 50 volatility (VSTOXX)")

    def test_cboe_front_month_rolls_after_expiry(self):
        lst = {"2026": [
            {"futures_root": "VX", "duration_type": "M", "expire_date": "2026-11-18",
             "path": "data/us/futures/market_statistics/historical_data/VX/VX_2026-11-18.csv"},
            {"futures_root": "VX", "duration_type": "W", "expire_date": "2026-11-25",
             "path": "data/us/futures/market_statistics/historical_data/VX/VX_2026-11-25.csv"},
            {"futures_root": "VX", "duration_type": "M", "expire_date": "2026-12-16",
             "path": "data/us/futures/market_statistics/historical_data/VX/VX_2026-12-16.csv"},
            {"futures_root": "VX", "duration_type": "M", "expire_date": "2027-01-20",
             "path": "../../evil.csv"}],
            "2027": [{"futures_root": "VX", "duration_type": "M", "expire_date": "2027-01-20",
                      "path": "data/us/futures/market_statistics/historical_data/VX/VX_2027-01-20.csv"}]}
        hdr = "Trade Date,Futures,Open,High,Low,Close,Settle,Change,Total Volume,EFP,Open Interest\n"

        def csv_for(base, days):
            return (hdr + "".join("2026-%s,F,0,0,0,0,%.2f,0,%d,0,0\n" % (d, base + i, 100 + i) for i, d in enumerate(days))).encode()
        nov = ["11-%02d" % d for d in range(10, 19)]
        dec = ["11-%02d" % d for d in range(10, 20)] + ["12-%02d" % d for d in range(1, 17)]
        jan = ["12-%02d" % d for d in range(10, 18)]
        files = {"VX_2026-11-18": csv_for(20, nov), "VX_2026-12-16": csv_for(30, dec), "VX_2027-01-20": csv_for(40, jan)}

        def fake(url, timeout=40):
            if url == free_lanes.CBOE_VX_LIST:
                return 200, json.dumps(lst).encode()
            self.assertTrue(url.startswith("https://cdn.cboe.com/data/us/futures/"), url)
            return 200, files[url.rsplit("/", 1)[1][:-4]]
        with patch.object(free_lanes, "_http", side_effect=fake):
            rows = free_lanes._cboe_vx_front(months=3, today="2026-12-18")
        by = {r[0]: r for r in rows}
        self.assertEqual(by["2026-11-17"][4], 27.0)     # November contract (20 + 7) before its expiry
        self.assertEqual(by["2026-11-18"][4], 38.0)     # expiry day: already December (30 + 8)
        self.assertEqual(by["2026-12-16"][4], 46.0)     # December expiry day: January row (40 + 6)
        self.assertEqual(by["2026-12-17"][4], 47.0)
        self.assertEqual(by["2026-12-17"][1:4], [47.0, 47.0, 47.0])   # zero open/high/low fall back to the settle
        self.assertEqual(rows[-1][0], "2026-12-17")
        self.assertEqual([r[0] for r in rows], sorted(r[0] for r in rows))
