"""justhodl-national-stats: reading rules, selections and merging, on small invented tables (no network)."""
import json
import os
import sys
import unittest
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import ns_build as B  # noqa: E402
import ns_core as N  # noqa: E402
import ns_read as R  # noqa: E402


class Periods(unittest.TestCase):
    def test_codes(self):
        for code, want in {"2026M11": ("2026-11-01", "M"), "2026K3": ("2026-07-01", "Q"), "2026-Q3": ("2026-07-01", "Q"), "2026Q1": ("2026-01-01", "Q"), "1996": ("1996-01-01", "A"), "2026-11": ("2026-11-01", "M"),
                           "202611": ("2026-11-01", "M"), "2026H2": ("2026-07-01", "S"), "2026 Nov": ("2026-11-01", "M"), "November 2026": ("2026-11-01", "M"), "2026-12-21": ("2026-12-21", "D"), "2026 3Q": ("2026-07-01", "Q")}.items():
            self.assertEqual(N.period(code), want, code)
        self.assertIsNone(N.period("Total"))

    def test_numbers(self):
        self.assertEqual(N.num("1,234.5"), 1234.5)
        self.assertEqual(N.num("3,5"), 3.5)
        self.assertIsNone(N.num(".."))


class Choose(unittest.TestCase):
    def test_total_for_who_and_whole_for_short(self):
        got = N.choose([("sex", "Sex", ["1", "2", "T"], ["Men", "Women", "Total"]), ("m", "Measure", ["a", "b"], ["Index", "Change"]),
                        ("g", "Group", ["00"] + ["%02d.%d" % (i, i) for i in range(1, 50)], ["All items"] + ["x%d" % i for i in range(1, 50)])], 20)
        self.assertEqual(got["sex"], ["T"])
        self.assertEqual(got["m"], ["a", "b"])
        self.assertEqual(len(got["g"]), 10)
        self.assertIn("00", got["g"])

    def test_home_country_counts_as_the_total(self):
        self.assertEqual(N.choose([("REGION", "Region", ["1", "50"], ["Sydney", "Australia"])], 5, "Australia")["REGION"], ["50"])


class Read(unittest.TestCase):
    def test_jsonstat(self):
        doc = {"class": "dataset", "id": ["g", "Tid"], "size": [2, 3], "role": {"time": ["Tid"]}, "label": "CPI", "dimension": {
            "g": {"label": "Group", "category": {"index": ["a", "b"], "label": {"a": "All", "b": "Food"}}}, "Tid": {"category": {"index": {"2026M01": 0, "2026M02": 1, "2026M03": 2}}}},
            "value": [1, 2, 3, None, 5, 6]}
        s = N.jsonstat(doc, cat="prices", min_obs=1)
        self.assertEqual([x["id"] for x in s], ["a", "b"])
        self.assertEqual(s[1]["obs"], [["2026-02-01", 5.0], ["2026-03-01", 6.0]])

    def test_records_find_their_own_measures(self):
        rows = [{"date": "2026-0%d-01" % m, "division": d, "index": 100.0 + m} for m in range(1, 9) for d in ("overall", "01")]
        s = R._records(rows, {"t": "cpi", "c": "prices", "n": "Consumer price index"}, "date")
        self.assertEqual(sorted(x["id"] for x in s), ["cpi.index.01", "cpi.index.overall"])
        self.assertEqual(s[0]["freq"], "M")


DAY = date(2025, 4, 1)


class Sdmx(unittest.TestCase):
    CSV = "DATAFLOW,FREQ: Frequency,AREA_REF: ,M: Measure,TIME_PERIOD: Time,OBS_VALUE\nX,M: Monthly,CL: ,1: Index,2025-01,1\nX,M: Monthly,CL: ,1: Index,2025-02,2\nX,M: Monthly,CL: ,2: Change,2025-02,3\n"

    def test_dims_and_series_that_exist(self):
        dims, keys = N.csv_dims(self.CSV)
        self.assertEqual([d[0] for d in dims], ["FREQ", "AREA_REF", "M"])
        pick, live = N.choose_series(dims, keys, 1, "Chile")
        self.assertEqual((len(live), pick[2]), (1, ["1"]))
        s = N.sdmx_csv(self.CSV, "Wages", "pay", min_obs=1, only=(3, set(live)))
        self.assertEqual([(x["id"], len(x["obs"])) for x in s], [("M.CL.1", 2)])

    def test_roman_months_and_quarters(self):
        rom = "I II III IV V VI VII VIII IX X XI XII".split()
        self.assertEqual(N.splits_year(rom), "M")
        self.assertEqual(N.year_parts(rom)[8], ("M", 9))
        self.assertEqual(N.splits_year(["Total", "I", "II", "III", "IV"]), "Q")
        self.assertEqual(N.year_parts(["March", "June", "September", "December"])[3], ("Q", 4))
        self.assertEqual(N.splits_year(["QM1", "QM2", "QM3", "QM4"]), "Q")
        self.assertEqual(N.splits_year(["Total"] + ["%02d" % n for n in range(1, 13)]), "M")
        self.assertIsNone(N.splits_year(["I", "II", "III"]))
        self.assertIsNone(N.splits_year(rom[:8]))                    # eight numbered groups are no months

    def test_quarter_marked_as_time_and_rows_answer(self):
        meta = {"title": "GDP", "variables": [{"code": "I", "text": "Industry", "values": ["0"], "valueTexts": ["GDP"]},
                                              {"code": "Y", "text": "Year", "values": ["0", "1"], "valueTexts": ["2024", "2025"]},
                                              {"code": "P", "text": "Period", "time": True, "values": ["0", "1", "2", "3"], "valueTexts": ["Q1", "Q2", "Q3", "Q4"]}]}
        self.assertEqual(N.px_time(meta), "Y")
        q, n = N.px_select(meta)
        self.assertEqual(n, 8)
        rows = {"columns": [{"code": "I", "type": "d"}, {"code": "Y", "type": "t"}, {"code": "P", "type": "t"}, {"code": "v", "type": "c"}],
                "data": [{"key": ["0", y, p], "values": [str(int(y) * 4 + int(p))]} for y in "01" for p in "0123"] }
        s = N.jsonstat(dict(N.px_rows(meta, q, rows), role={"time": ["P"]}), min_obs=2)
        self.assertEqual([(x["freq"], x["obs"][0], x["obs"][-1]) for x in s], [("Q", ["2024-01-01", 0.0], ["2025-10-01", 7.0])])

    def test_roman_quarters_with_a_year(self):
        self.assertEqual([N.period(x) for x in ("2026-II", "II 2026", "2026 III", "II 26*", "I  10")],
                         [("2026-04-01", "Q"), ("2026-04-01", "Q"), ("2026-07-01", "Q"), ("2026-04-01", "Q"), ("2010-01-01", "Q")])
        m = N.px_growth_years({"variables": [{"code": "Y", "text": "Year", "values": ["0", "1"], "valueTexts": ["2023-2024", "2024-2025"]},
                                             {"code": "P", "text": "Period", "values": ["0", "1", "2", "3"], "valueTexts": ["Q1", "Q2", "Q3", "Q4"]}]})
        self.assertEqual((m["variables"][0]["valueTexts"], N.px_time(m)), (["2024", "2025"], "Y"))

    def test_zero_fillers_at_the_end_go(self):
        o = [["2025-%02d-01" % m, 100.0 + m] for m in range(1, 13)]
        self.assertEqual(len(N.no_filler(o + [["2026-01-01", 0.0], ["2026-02-01", 0.0]])), 12)
        r = [["2025-%02d-01" % m, 13.0 - m] for m in range(1, 13)]
        self.assertEqual(len(N.no_filler(r + [["2026-01-01", 0.0]])), 13)        # a policy rate that reaches zero

    def test_error_measures_are_left_out(self):
        self.assertEqual(N.choose([("m", "measure", ["1", "2"], ["Job vacancies", "Standard Error of Job Vacancies"])], 10)["m"], ["1"])
        self.assertEqual(N.choose([("m", "measure", ["2"], ["Standard error"])], 10)["m"], ["2"])

    def test_a_table_renamed_with_the_quarter_is_found_again(self):
        class Fake:
            def json(self, u, **k):
                if u.endswith("r_II__2026.px"):
                    raise RuntimeError("HTTP 404")
                if u.endswith("/LFS"):
                    return [{"id": "other.px", "type": "t"}, {"id": "LFS_by_sex__Quarter_III__2026.px", "type": "t"}]
                return {"title": "t", "variables": [{"code": "Y", "text": "Year", "values": [str(y) for y in range(2015, 2026)], "valueTexts": [str(y) for y in range(2015, 2026)]}]}

            def get(self, u, **k):
                self.asked = u
                return json.dumps({"id": ["Y"], "size": [11], "value": list(range(1, 12)), "dimension": {"Y": {"label": "Year", "category": {"index": [str(y) for y in range(2015, 2026)]}}}}).encode()
        net = Fake()
        got = R.px(net, {"base": "https://x/", "t": "LFS/LFS_by_sex__Quarter_II__2026.px", "c": "jobs", "n": "n"})
        self.assertTrue(net.asked.endswith("Quarter_III__2026.px"))
        self.assertTrue(got[0]["id"].startswith("LFS_by_sex__Quarter_II__2026"))   # the series keeps its id

    def test_english_names(self):
        import ns_words as W
        self.assertEqual(W.spanish("Balanza comercial - valores FOB (millones US$) - Exportaciones"), "Trade balance - FOB values (US$ millions) - Exports")
        self.assertEqual(W.spanish("Producto bruto interno y demanda interna (índice 2007 = 100) - Pesca"), "GDP and domestic demand (index, 2007 = 100) - Fishing")
        self.assertEqual(W.portuguese("IPCA - Variação acumulada em 12 meses, 2.Habitação"), "IPCA - % change over 12 months, 2.Housing")

    def test_semicolons(self):
        raw = "FREQ;Frequency;TENOR;Tenor;TIME_PERIOD;OBS_VALUE\nB;Business;3M;3 months;2025-01-02;4.5\n"
        self.assertEqual(N.semicolons(raw).splitlines()[1], "B: Business,3M: 3 months,2025-01-02,4.5")


class Bank(unittest.TestCase):
    PUB = {"slug": "x", "name": "Office", "country": "Norway", "link": "l", "terms": "t", "reads": []}

    def test_merge_keeps_what_did_not_come_and_older_dates(self):
        a, _ = B.merge({}, [{"id": "1", "name": "cpi", "unit": None, "freq": "M", "cat": "prices", "obs": [["2025-01-01", 1.0], ["2025-02-01", 2.0]]},
                            {"id": "2", "name": "ppi", "unit": None, "freq": "M", "cat": "ppi", "obs": [["2025-01-01", 9.0]]}], self.PUB, DAY)
        b, st = B.merge(a, [{"id": "1", "name": "cpi", "unit": None, "freq": "M", "cat": "prices", "obs": [["2025-02-01", 2.5], ["2025-03-01", 3.0]]}], self.PUB, DAY)
        self.assertEqual(b["series"][0]["obs"], [["2025-01-01", 1.0], ["2025-02-01", 2.5], ["2025-03-01", 3.0]])
        self.assertEqual((st["series"], st["fresh"]), (2, 1))
        self.assertEqual(b["series"][0]["name"], "Norway: Cpi")

    def test_same_answer_same_content(self):
        g = [{"id": "1", "name": "cpi", "unit": None, "freq": "M", "cat": "prices", "obs": [["2025-01-01", 1.0]]}]
        a, _ = B.merge({}, g, self.PUB, DAY)
        self.assertEqual(B.content(a), B.content(B.merge(a, g, self.PUB, DAY)[0]))

    def test_ended_series_and_forecasts_stay_out(self):
        g = [{"id": "old", "name": "a", "unit": None, "freq": "M", "cat": "prices", "obs": [["2015-01-01", 1.0]]}, {"id": "new", "name": "b", "unit": None, "freq": "Q", "cat": "gdp", "obs": [["2025-01-01", 1.0], ["2027-01-01", 5.0]]}]
        doc, _ = B.merge({}, g, self.PUB, DAY)
        self.assertEqual([(x["id"], x["obs"]) for x in doc["series"]], [("new", [["2025-01-01", 1.0]])])


class SecondRound(unittest.TestCase):
    """Ukraine, Russia and Taiwan: dates, chosen columns, English names."""

    def net(self, doc):
        class Net:
            asked = []

            def json(self, u, **k):
                self.asked.append(u)
                return doc(u) if callable(doc) else doc

            def get(self, u, **k):
                return json.dumps(doc).encode("utf-8")
        return Net()

    def test_bank_of_russia_dates_go_back_one_period_and_running_totals_stay_out(self):
        rows = [{"element_id": 36, "unit_id": 1, "obs_val": 9.0 + i, "dt": "\u042f\u043d\u0432\u0430\u0440\u044c 2026", "periodicity": "month", "date": "2026-%02d-01T00:00:00" % (i + 2)} for i in range(7)]
        rows += [{"element_id": 36, "unit_id": 1, "obs_val": 99.0, "dt": "\u042f\u043d\u0432 - \u0424\u0435\u0432 2026", "periodicity": "month", "date": "2026-03-01T00:00:00"}, {"element_id": 555, "unit_id": 1, "obs_val": 1.0, "dt": "01.02.2026  ", "periodicity": "month", "date": "2026-02-01T00:00:00"}]
        out = R.cbr(self.net({"RawData": rows}), {"t": "29", "p": 14, "n": "Mortgage rate", "c": "rates"})
        self.assertEqual([(s["id"], s["name"], s["unit"], s["freq"]) for s in out], [("29.36", "Mortgage rate, in roubles", "Percent a year", "M")])
        self.assertEqual(out[0]["obs"][:2], [["2026-01-01", 9.0], ["2026-02-01", 10.0]])
        q = [{"element_id": None, "unit_id": 4, "obs_val": float(i), "dt": "I \u043a\u0432\u0430\u0440\u0442\u0430\u043b %d" % (2019 + i), "periodicity": "quarter", "date": "%d-04-01T00:00:00" % (2019 + i)} for i in range(1, 8)]
        out = R.cbr(self.net({"RawData": q}), {"t": "9", "p": 8, "n": "Current account balance", "c": "trade"})
        self.assertEqual((out[0]["id"], out[0]["freq"], out[0]["obs"][0]), ("9", "Q", ["2020-01-01", 1.0]))

    def test_ukraine_reads_everything_once_then_the_last_months(self):
        row = {"txten": "Official reserve assets", "id_api": "RES_OffReserveAssets", "tzep": "T071USD_7", "value": 26505.11}
        n = self.net(lambda u: [row])
        n.asked.clear()
        out = R.nbu(n, {"t": "res", "c": "reserves"}, today=DAY)
        self.assertEqual(out[0]["obs"][0], ["2002-12-01", 26505.11])           # a stock on Jan 1 is the end of December
        full = len(n.asked)
        n.asked.clear()
        R.nbu(n, {"t": "res", "c": "reserves", "have": True}, today=DAY)
        self.assertEqual(len(n.asked), 15)
        self.assertGreater(full, 250)

    def test_ukraine_keeps_the_whole_country_only(self):
        a = {"txten": "Consumer price indices ", "id_api": "prices_price_cpi_", "mcrd081": "Total", "ku": None, "tzep": "PCCM_", "value": 10}
        self.assertEqual(R.nbu_rows("inflation", [a, dict(a, ku="5"), dict(a, tzep="DTPY_"), dict(a, id_api="prices_price_ci_", value=-99)]), [("CPI.YOY", "Consumer prices, change on a year earlier", "Percent", 10.0)])
        b = {"txten": "Retail turnover of enterprises", "id_api": "ea_trade_rte_", "mcr210i": "TOTAL", "mcrk110": "TOTAL", "tzep": "PCCM_", "value": 102.3}
        self.assertEqual(R.nbu_rows("activity", [b])[0][3], 2.3)

    def test_taiwan_columns_follow_all_their_heads(self):
        doc = {"data": {"structure": {"Table1": [{"data": "\u6e96\u5099\u8ca8\u5e63"}, {"data": "?"}], "Table2": [{"data": "\u65e5\u5e73\u5747"}, {"data": "\u671f\u5e95"}], "Table3": [{"data": "\u91d1\u984d"}, {"data": "\u5e74\u589e\u7387"}]},
                        "dataSets": [["2025M%02d" % m, "1", "-100.00" if m == 1 else "2", "3", "4", "5", "6", "7", "8"] for m in range(1, 9)]}}
        out = R.tw_cbc(self.net(doc), {"t": "EF01M01"})
        self.assertEqual([(s["id"], s["name"], s["obs"][0]) for s in out], [("EF01M01.1", "Reserve money, daily average", ["2025-01-01", 1.0]), ("EF01M01.2", "Reserve money, daily average, change on a year earlier", ["2025-02-01", 2.0]),
                         ("EF01M01.3", "Reserve money, end of month", ["2025-01-01", 3.0]), ("EF01M01.4", "Reserve money, end of month, change on a year earlier", ["2025-01-01", 4.0])])
        doc["data"]["dataSets"][-1] = ["2025M08", "1"]
        with self.assertRaises(RuntimeError):
            R.tw_cbc(self.net(doc), {"t": "EF01M01"})

    def test_singapore_table_found_by_its_title(self):
        y = date.today().year

        def row(no, name, y0):
            return {"seriesNo": no, "rowText": name, "uoM": "Index", "columns": [{"key": "%d %dQ" % (y0 + k // 4, k % 4 + 1), "value": str(int(no) * 100 + k)} for k in range(8)]}

        class Net:
            def json(self, url, **k):
                if "resourceid" in url:
                    return {"Data": {"records": [{"id": "M1", "title": "Composite Leading Index (2015 = 100), Quarterly"}, {"id": "M3", "title": "Leading Shops"},
                                                 {"id": "M2", "title": "Composite Coincident And Leading Indices, Quarterly"}]}}
                return {"Data": {"title": "x", "row": [row("1", "Composite Coincident Index", y - 1), row("2", "Composite Leading Index", y - 1)] if "/M2?" in url else [row("3", "Total", 2019)]}}
        e = {"t": "CLI", "find": ["leading", "composite"], "re": "leading ind", "row": "leading", "c": "output", "n": "Composite leading index"}
        out = R.singstat(Net(), e)
        self.assertEqual([(s["id"], s["name"], s["obs"][-1][1], s["obs"][-1][0][:4]) for s in out], [("CLI.1", "Composite leading index", 207.0, str(y))])
        with self.assertRaises(RuntimeError):
            R.singstat(Net(), dict(e, re="nothing like it"))

    def test_taiwan_auctions_by_maturity(self):
        head = "期別,發行日期,年期,公告發行額,票面利率,最低得標利率,最高得標利率,得標高低利差,加權平均利率"
        row = lambda n, d, y, lo, hi, v: ",".join((n, d, str(y), "300", "1", str(lo), str(hi), "0.1", str(v)))
        q = [row("%d甲1" % (94 + i), "%d.01.07" % (94 + i), 2, 1.2, 1.4, 1.3) for i in range(6)] + [
            row("111乙1", "110.01.10", 2, 0.7, 0.79, 0.761), row("111甲7", "111.06.30", 2, 1.03, 1.29, 1.181), row("※111甲7", "111.06.30", 2, 1, 1.192, 1.152),
            row("112甲1", "112.02.02", 2, 1, 1.1, 9.9), row("112甲2", "112.02.29", 30, 1, 1.1, 1.05)]
        class Net:
            def get(self, *a, **k):
                return ("\ufeff" + "\r\n".join([head] + q)).encode("utf-8")
        out = R.tw_auctions(Net(), {"c": "rates"})
        self.assertEqual([s["id"] for s in out], ["AUCTION.2"])                 # a single auction is no series
        self.assertEqual(out[0]["obs"][0], ["2005-01-07", 1.3])
        self.assertEqual(out[0]["obs"][-2:], [["2022-01-10", 0.761], ["2022-06-30", 1.181]])   # the mistyped year, the reopening, the impossible average


class RoundThree(unittest.TestCase):
    """The every-country files and the record services added on December 23, 2026."""

    def test_imf_stream_reads_only_what_is_asked_and_keeps_the_finest(self):
        import zlib
        import ns_world as W
        def ser(key, fr, obs, c="USA"):
            return '<Series COUNTRY="%s" INDEX_TYPE="%s" TYPE="IX" FREQUENCY="%s" SCALE="0">%s</Series>' % (c, key, fr, "".join('<Obs TIME_PERIOD="%s" OBS_VALUE="%s"/>' % o for o in obs))
        months = [("2025-M%02d" % m, m) for m in range(1, 13)]
        x = "<Data>" + ser("CPI", "M", months) + ser("CPI", "A", [(str(y), y) for y in range(1990, 2026)]) + ser("CPI", "Q", [("2025-Q%d" % q, q) for q in range(1, 5)]) + ser("PPI", "M", months) + ser("CPI", "M", months, "ZZZ") + "</Data>"
        z = zlib.compressobj(9, zlib.DEFLATED, 31)
        raw = z.compress(x.encode()) + z.flush()
        got = list(W.imf_stream([raw[i:i + 37] for i in range(0, len(raw), 37)], {"CPI.IX"}))
        self.assertEqual([(g[0], g[1], g[2], len(g[4])) for g in got], [("USA", "CPI.IX", "M", 12), ("USA", "CPI.IX", "A", 36), ("USA", "CPI.IX", "Q", 4), ("ZZZ", "CPI.IX", "M", 12)])
        rows = W.imf_rows(got, {"m": [["CPI.IX", "Consumer price index", "index", "prices"]]}, date(2026, 2, 1))
        self.assertEqual([(s["id"], s["name"], s["freq"], s["obs"][0][0]) for s in rows], [("USA.CPI_IX.M", "United States: Consumer price index", "M", "2025-01-01"), ("USA.CPI_IX.A", "United States: Consumer price index", "A", "1990-01-01")])
        out = W.imf_rows(got, {"actual": 1, "m": [["CPI.IX", "x", "index", "prices"]]}, date(2025, 2, 1))
        self.assertEqual(max(o[0] for s in out for o in s["obs"]), "2024-01-01")

    def test_records_with_year_and_month_columns(self):
        import ns_more as M
        rows = [{"y": 2026, "m": m, "k": k, "v": 10 * m + i} for m in range(1, 8) for i, k in enumerate(("Total", "Food"))]
        out = M.recs_rows(rows, {"t": "CPI", "y": "y", "p": "m", "by": ["k"], "m": {"v": ""}, "n": "Prices", "c": "prices", "un": "index"})
        self.assertEqual(sorted((s["id"], s["name"], s["freq"], len(s["obs"])) for s in out), [("CPI.Food", "Prices, Food", "M", 7), ("CPI.Total", "Prices, Total", "M", 7)])

    def test_a_grid_down_and_a_grid_across(self):
        import ns_more as M
        down = [["", "Enero", 1], ["", "Febrero", 2], ["", "Diciembre", 3], ["Promedio 2007", "", 2], ["", "Enero", 4], ["", "Febrero", "5*"], ["", "Marzo", 6]]
        s = M.grid_down(down, {"t": "X", "f": "M", "y0": 2007, "p": 1, "cols": [[2, "V", "Activity", "index", "output", 10]]})[0]
        self.assertEqual((s["obs"][0], s["obs"][3], s["obs"][-1]), (["2007-01-01", 10.0], ["2008-01-01", 40.0], ["2008-03-01", 60.0]))
        across = [["Table", None], ["", 2025] + [None] * 11 + [2026]] + [[""] + ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec", "Jan*"]] + [["Narrow money"] + list(range(1, 14))]
        s = M.grid_across(across, {"t": "X", "n": "Money", "c": "money", "f": "M", "h": 1, "h2": 2, "lab": 0})[0]
        self.assertEqual((s["name"], s["obs"][-1]), ("Money, Narrow money", ["2026-01-01", 13.0]))

    def test_uzbek_files_keep_the_republic(self):
        import ns_more as M
        rows = [{"Code": c, "Klassifikator_en": n, **{"2026-\u041c%02d" % m: m + i for m in range(1, 8)}} for i, (c, n) in enumerate((("1700", "Republic of Uzbekistan"), ("1703", "Andijan region")))]
        out = M.uz_rows([{"data": rows}], {"t": "556", "n": "Industrial output", "c": "output", "f": "M", "un": "soums"})
        self.assertEqual([(s["id"], s["name"], s["obs"][-1]) for s in out], [("556.T", "Industrial output", ["2026-07-01", 7.0])])
        out = M.uz_rows([{"data": rows}], {"t": "556", "n": "Industrial output", "c": "output", "f": "M", "un": "soums", "cum": 1})
        self.assertEqual([o[1] for o in out[0]["obs"]], [1.0] * 7)

    def test_bundesbank_values_carry_their_power_of_ten(self):
        import ns_more as M
        x = '<generic:Value id="BBK_UNIT_MULT" value="3"></generic:Value>' + "".join('<generic:Obs><generic:ObsDimension value="2026-0%d"></generic:ObsDimension><generic:ObsValue value="%s"></generic:ObsValue></generic:Obs>' % (m, m / 2) for m in (1, 2))
        self.assertEqual(M.buba_obs(x), [("2026-01-01", 500.0), ("2026-02-01", 1000.0)])

    def test_bundesbank_keeps_the_best_series_whatever_the_order(self):
        import ns_more as M
        obs = "".join('<generic:Obs><generic:ObsDimension value="2025-%02d"/><generic:ObsValue value="%d"/></generic:Obs>' % (m, m) for m in range(1, 13))
        one = '<generic:Series><generic:SeriesKey><generic:Value id="BBK_ID" value="BBK1.%s.X%d"/><generic:Value id="BBK_TITLE_ENG" value="Loans \u20ac / Germany / kind %d"/></generic:SeriesKey>%s</generic:Series>'
        x = "".join(one % ("A" if i < 250 else "M", i, i, obs) for i in range(260))
        out = M.buba_rows(x.encode("utf-8"), {"t": "BBK1", "c": "money", "max": 12})
        self.assertEqual([s["id"] for s in out], ["BBK1.M.X%d" % i for i in range(250, 260)] + ["BBK1.A.X0", "BBK1.A.X1"])
        self.assertEqual(out[0]["name"], "Loans \u20ac, kind 250")

    def test_new_zealand_files_are_read_line_by_line(self):
        import io
        import ns_more as M
        text = "\ufeffSeries_reference,Period,Data_value,Suppressed,STATUS,UNITS,Magnitude,Group,Series_title_1\n" + "".join("A1,2025.%s,%d,,F,Dollars,6,Sales,Total\n" % (str(m).zfill(2), m) for m in range(1, 13))
        e = {"t": "X", "n": "Retail", "c": "retail"}
        self.assertEqual(M.nz_rows(io.TextIOWrapper(io.BytesIO(text.encode("utf-8")), "utf-8-sig", newline=""), e), M.nz_rows(text, e))
        self.assertEqual(M.nz_rows(text, e)[0]["obs"][-1], ["2025-12-01", 12.0])

    def test_un_accounts_name_places_plainly(self):
        import ns_world as W
        rows = [["note"], ["CountryID", "Country", "IndicatorName"] + [str(y) for y in range(1985, 1995)], [704, "Viet Nam", "Gross Domestic Product (GDP)"] + list(range(10)), [230, "Ethiopia (Former)", "Gross Domestic Product (GDP)"] + list(range(10))]
        out = W.unna_rows(rows, {"s": "USD", "n": "US dollars", "u": "US dollars"})
        self.assertEqual([(s["id"], s["name"], s["obs"][-1]) for s in out], [("VNM.GDP.USD", "Vietnam: GDP, US dollars", ["1994-01-01", 9.0])])

    def test_cepal_years_and_places(self):
        import ns_world as W
        dim = {"body": {"dimensions": [{"id": 208, "name": "Country__ESTANDAR", "members": [{"id": 1, "name": "Cuba", "iso3": "CUB"}]}, {"id": 29117, "name": "Years__ESTANDAR", "members": [{"id": y, "name": str(2000 + y)} for y in range(20, 27)]}]}}
        dat = {"body": {"metadata": {"unit": "Percentage"}, "data": [{"value": str(y), "iso3": "CUB", "dim_208": 1, "dim_29117": y} for y in range(20, 27)]}}
        out = W.cepal_rows(dim, dat, {"t": "12", "n": "Growth", "c": "gdp"})
        self.assertEqual([(s["id"], s["name"], s["unit"], s["obs"][0]) for s in out], [("CUB.12.A", "Cuba: Growth", "Percentage", ["2020-01-01", 20.0])])

    def test_cepal_member_without_an_english_name_gets_the_spanish_one(self):
        import ns_world as W
        mk = lambda n: {"body": {"dimensions": [{"id": 9, "name": "Kind", "members": [{"id": 1, "name": n}, {"id": 2, "name": "Mortgage"}]}]}}
        d = W.cepal_names(mk("descripcion_ingles"), mk("Tasa preferencial"))
        self.assertEqual([m["name"] for m in d["body"]["dimensions"][0]["members"]], ["Tasa preferencial", "Mortgage"])

    def test_cepal_quarters_beside_the_years_make_one_series(self):
        import ns_world as W
        dim = {"body": {"dimensions": [{"id": 208, "name": "Country", "members": [{"id": 1, "name": "Cuba", "iso3": "CUB"}]}, {"id": 5, "name": "Quarters", "members": [{"id": 510 + q, "name": "Quarterly %d" % q} for q in range(1, 5)]},
                                       {"id": 29117, "name": "Years", "members": [{"id": y, "name": str(2000 + y)} for y in range(20, 27)]}]}}
        dat = {"body": {"metadata": {"unit": "in National Currencies"}, "data": [{"value": str(y * 10 + q), "iso3": "CUB", "dim_208": 1, "dim_5": 510 + q, "dim_29117": y} for y in range(20, 26) for q in range(1, 5)]}}
        out = W.cepal_rows(dim, dat, {"t": "12", "n": "GDP", "c": "gdp"})
        self.assertEqual([(s["id"], s["name"], len(s["obs"]), s["obs"][-1]) for s in out], [("CUB.12.Q", "Cuba: GDP", 24, ["2025-10-01", 254.0])])

    def test_a_share_is_told_as_percent_and_a_quarter_by_its_last_month(self):
        import ns_more as M
        rows = [{"q": "%d-%02d" % (y, m), "g": 0.05} for y in (2024, 2025) for m in (3, 6, 9, 12)]
        s = M.recs_rows(rows, {"t": "GDP", "y": "q", "f": "Q", "m": {"g": ["change on a year earlier", "percent", 100]}, "n": "GDP", "c": "gdp"})[0]
        self.assertEqual((s["unit"], s["freq"], s["obs"][0], s["obs"][-1]), ("percent", "Q", ["2024-01-01", 5.0], ["2025-10-01", 5.0]))

    def test_french_labels_are_said_in_english(self):
        import ns_french as F
        self.assertEqual([F.french(x) for x in ("Produit int\u00e9rieur brut", "Importations de biens et services", "(06) SANT\u00c9", "45 et plus", "Exportation des biens, (reel)", "Zzz")],
                         ["GDP", "Imports of goods and services", "Health", "45 and over", "Exports of goods, constant prices", "Zzz"])

    def test_kazakh_rows_and_bundesbank_titles(self):
        import ns_more as M
        self.assertEqual(M.kz_obs({"id": "1", "y032026": "4.5", "032026": "1099", "y062026": "4,6"}, "Q"), [("2026-01-01", 4.5), ("2026-04-01", 4.6)])
        self.assertEqual(M.buba_name("Employed persons / Germany / Total / Absolute value / Calendar and seasonally adjusted"), "Employed persons, seasonally adjusted")

    def test_series_the_office_calls_alike_are_told_apart(self):
        pub = {"slug": "ns-t", "name": "T", "country": "Chad", "link": "l", "terms": "t"}
        got = [{"id": "x." + k, "name": "Prices", "unit": "index", "freq": "A", "cat": "prices", "obs": [["%d-01-01" % y, 1.0] for y in range(date.today().year - 9, date.today().year)]} for k in ("a", "b")]
        doc, _ = B.merge({}, got, pub)
        self.assertEqual(sorted(s["name"] for s in doc["series"]), ["Chad: Prices [a]", "Chad: Prices [b]"])

    def test_an_unchanged_bank_file_is_not_read_twice(self):
        sys.modules.setdefault("boto3", type(sys)("boto3"))
        sys.modules["boto3"].client = lambda *a, **k: None
        sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "shared"))
        import lambda_function as L
        keep = (L.get_json, L.put_json, R.stamp, R.READ.get("imf"))
        read, bank = [], {}
        try:
            L.get_json = lambda k: bank.get(k)
            L.put_json = lambda k, d, gz=False: bank.__setitem__(k, d)
            R.stamp = lambda e: "v1"
            R.READ["imf"] = lambda net, e: (read.append(e["t"]), [{"id": "USA.X.A", "name": "x", "unit": "", "freq": "A", "cat": "gdp", "obs": [["%d-01-01" % y, 1.0 * y] for y in range(2000, date.today().year)]}])[1]
            pub = {"slug": "ns-t", "name": "T", "country": "World", "link": "https://x", "terms": "t", "gap": 0, "group": "international", "reads": [{"k": "imf", "t": "WEO", "c": "gdp"}]}
            first = L.one(pub, 9e12)
            second = L.one(pub, 9e12, first)
            self.assertEqual((read, second["tables_unchanged"], second["series"]), (["WEO"], 1, first["series"]))
            L.get_json = lambda k: self.fail("the bank of an unchanged publisher was opened")
            self.assertEqual(L.one(pub, 9e12, second)["tables_unchanged"], 1)
            self.assertFalse(L.unchanged(dict(pub, reads=pub["reads"] + [{"k": "imf", "t": "CPI", "c": "prices"}]), second))
        finally:
            L.get_json, L.put_json, R.stamp, R.READ["imf"] = keep


class Plans(unittest.TestCase):
    def test_every_read_has_a_reader_and_a_category(self):
        slugs = set()
        for p in B.plans():
            self.assertRegex(p["slug"], r"^ns-[a-z0-9-]+$")
            self.assertNotIn(p["slug"], slugs)
            slugs.add(p["slug"])
            self.assertTrue(p["reads"] and p["link"].startswith("https://") and p["terms"])
            for e in p["reads"]:
                self.assertIn(e["k"], R.READ)
                self.assertIn(e["c"], B.CATS, e)
                self.assertTrue(e["t"])



class NewReaders(unittest.TestCase):
    def test_nbp_carries_each_rate_to_month_end(self):
        import ns_more as M
        arch = '<pozycje obowiazuje_od="2025-12-04"><pozycja id="dep" oprocentowanie="3,50" /></pozycje><pozycje obowiazuje_od="2026-03-05"><pozycja id="dep" oprocentowanie="3,25" /></pozycje>'
        rows = M.nbp_rows([arch, ""], date(2026, 6, 10))
        obs = dict(map(tuple, rows[0]["obs"]))
        self.assertEqual((obs["2026-02-01"], obs["2026-03-01"], obs["2026-06-01"]), (3.5, 3.25, 3.25))

    def test_boe_csv(self):
        import ns_more as M
        t = "DATE,LPMVTVJ\n" + "".join("28 %s 2026,%d\n" % (m, 4000 + i) for i, m in enumerate("Jan Feb Mar Apr May Jun Jul".split()))
        rows = M.boe_rows(t, {"LPMVTVJ": ("Net secured lending", "GBP millions")})
        self.assertEqual(rows[0]["obs"][-1], ["2026-07-01", 4006.0])

    def test_csd_picks_the_total_net_balance(self):
        import ns_more as M
        ds = [{"IND": "", "CCBS": 4, "sv": "HC_PERCENT", "period": "2025%02d" % m, "freq": "Q", "figure": m} for m in (3, 6, 9, 12)]
        ds += [{"IND": "", "CCBS": 4, "sv": "HC_PERCENT", "period": "2026%02d" % m, "freq": "Q", "figure": 5} for m in (3, 6, 9, 12)]
        ds.append({"IND": "x", "CCBS": 4, "sv": "HC_PERCENT", "period": "202612", "freq": "Q", "figure": 99})
        rows = M.csd_rows({"dataSet": ds}, {"series": [["q", "n", "P", {"IND": "", "CCBS": 4, "sv": "HC_PERCENT"}]]})
        self.assertEqual(rows[0]["obs"][-1], ["2026-10-01", 5.0])

    def test_bceao_table(self):
        import ns_more as M
        t = "x\nBénin Burkina Côte d'Ivoire Guinée-Bissau Mali Niger Sénégal Togo Union\n2025 T3 66,4 65,6 74,7 67,9 79,6 84,8 89,1 90,3 76,2\nT4 64,5 66,3 73,7 67,9 80,0 86,9 90,0 92,4 76,1\n2026 T1 62,6 67,0 72,6 67,9 80,3 89,1 90,9 94,5 76,0\nT2 60,8 67,8 71,5 67,9 80,7 91,4 91,9 96,7 75,9\nVariation\n2026 T2 1,0 1,0 1,0 1,0 1,0 1,0 1,0 1,0 1,0\nTableau 7.3 Taux d'utilisation de la capacité"
        rows = {r["id"]: r["obs"] for r in M.bceao_cu_rows(t)}
        self.assertEqual(rows["cu.BF"][-1], ["2026-04-01", 67.8])
        self.assertEqual(rows["cu.TG"][0], ["2025-07-01", 90.3])
        self.assertEqual(len(rows["cu.SN"]), 4)

if __name__ == "__main__":
    unittest.main(verbosity=1)
