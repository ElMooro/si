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


if __name__ == "__main__":
    unittest.main(verbosity=1)
