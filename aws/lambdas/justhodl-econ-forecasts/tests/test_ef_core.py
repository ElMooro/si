import io
import zipfile

import ef_core as C


def make_xlsx(sheets):
    """a minimal workbook: {name: [[cells]]}; strings go to the shared table"""
    shared, idx = [], {}

    def sid(s):
        if s not in idx:
            idx[s] = len(shared)
            shared.append(s)
        return idx[s]
    b = io.BytesIO()
    z = zipfile.ZipFile(b, "w")
    wb = ['<workbook xmlns:r="x"><sheets>']
    rels = ['<Relationships>']
    for i, (name, rows) in enumerate(sheets.items(), 1):
        wb.append('<sheet name="%s" sheetId="%d" r:id="rId%d"/>' % (name, i, i))
        rels.append('<Relationship Id="rId%d" Type="ws" Target="worksheets/sheet%d.xml"/>' % (i, i))
        xml = ["<worksheet><sheetData>"]
        for rn, row in enumerate(rows, 1):
            xml.append('<row r="%d">' % rn)
            for cn, v in enumerate(row):
                ref = "%s%d" % (chr(65 + cn), rn)
                if v is None:
                    continue
                if isinstance(v, str):
                    xml.append('<c r="%s" t="s"><v>%d</v></c>' % (ref, sid(v)))
                else:
                    xml.append('<c r="%s"><v>%s</v></c>' % (ref, v))
            xml.append("</row>")
        xml.append("</sheetData></worksheet>")
        z.writestr("xl/worksheets/sheet%d.xml" % i, "".join(xml))
    wb.append("</sheets></workbook>")
    rels.append("</Relationships>")
    z.writestr("xl/workbook.xml", "".join(wb))
    z.writestr("xl/_rels/workbook.xml.rels", "".join(rels))
    z.writestr("xl/sharedStrings.xml", "<sst>" + "".join("<si><t>%s</t></si>" % s for s in shared) + "</sst>")
    z.close()
    return b.getvalue()


def test_read_xlsx_and_table():
    raw = make_xlsx({"UNEMP": [["YEAR", "QUARTER", "UNEMPA", "UNEMPB"], [1999, 1, 4.3, "#N/A"], [1999, 2, 4.2, 4.4], [2000, 1, 4.1, 4.2]],
                     "OTHER": [["A"], [1]]})
    book = C.read_xlsx(raw, want={"UNEMP"})
    assert list(book) == ["UNEMP"]
    t = C.sheet_table(book["UNEMP"])
    assert len(t) == 3 and t[0]["UNEMPB"] is None and t[1]["UNEMPB"] == 4.4
    assert C.survey_quarters(t, "UNEMPA") == [("1999-Q1", 4.3), ("1999-Q2", 4.2), ("2000-Q1", 4.1)]


def test_forecast_vs_actual():
    t = [{"YEAR": 1999.0, "QUARTER": 1.0, "A": 4.3, "B": 4.6}, {"YEAR": 2000.0, "QUARTER": 1.0, "A": 4.1, "B": 4.3}, {"YEAR": 2000.0, "QUARTER": 2.0, "A": 9.0, "B": 9.0}]
    out = C.forecast_vs_actual(t, "A", "B", {1999: 4.2, 2000: 4.0}, first=1999)
    assert out[0] == {"year": 1999, "q1": 4.3, "year_ahead": None, "actual": 4.2, "miss": -0.1}
    assert out[1]["year_ahead"] == 4.6 and out[1]["q1"] == 4.1 and out[1]["miss"] == -0.1


def test_order_areas_us_first_then_groups_then_size():
    vals = {"NGDP_RPCH": {"USA": {"2026": 2}, "CHN": {"2026": 4}, "IND": {"2026": 6}, "WEOWORLD": {"2026": 3}, "ADVEC": {"2026": 1.5}, "ZZZ": {"2026": 1}}}
    labels = {"USA": "United States", "CHN": "China", "IND": "India", "WEOWORLD": "World", "ADVEC": "Advanced economies", "ZZZ": "Odd group"}
    groups = {"WEOWORLD", "ADVEC", "ZZZ"}
    size = {"CHN": {"2026": 40000}, "IND": {"2026": 20000}, "USA": {"2026": 32000}}
    order, rest = C.order_areas(vals, labels, groups, size, 2026)
    assert order == ["USA", "WEOWORLD", "ADVEC", "CHN", "IND"] and rest == ["ZZZ"]
    rows = C.imf_rows(vals, labels, groups, size, 2026)
    assert rows[0]["id"] == "USA" and rows[0]["v"]["NGDP_RPCH"]["now"] == 2.0
    assert [x["shown"] for x in rows][-1] is False


def test_revisions_and_change_share():
    vals = {"NGDP_RPCH": {"USA": {"2026": 2.3, "2027": 2.0}}}
    labels = {"USA": "United States"}
    prior = {"USA": {"NGDP_RPCH": {"2026": 2.0, "2027": 2.1}}}
    rows = C.imf_rows(vals, labels, set(), {}, 2026, prior=prior)
    c = rows[0]["v"]["NGDP_RPCH"]
    assert c["rev_now"] == 0.3 and c["rev_next"] == -0.1
    snap = C.snapshot(rows, 2026)
    assert C.changed_share(prior, snap) == 1.0 and C.changed_share(snap, snap) == 0.0
    # a new calendar year with the same outlook: only the overlapping year is compared, so nothing changed
    rolled = {"USA": {"NGDP_RPCH": {"2027": 2.0, "2028": 1.9}}}
    assert C.changed_share(snap, rolled) == 0.0
    r27 = C.imf_rows({"NGDP_RPCH": {"USA": {"2027": 2.4, "2028": 2.0}}}, labels, set(), {}, 2027, prior=snap)[0]["v"]["NGDP_RPCH"]
    assert r27["rev_now"] == 0.4 and r27["rev_next"] is None


def test_sep_paths_group_by_release():
    obs = [{"date": "2025-01-01", "value": "4.4", "realtime_start": "2024-09-18", "realtime_end": "9999-12-31"},
           {"date": "2026-01-01", "value": "3.9", "realtime_start": "2025-12-10", "realtime_end": "2026-03-17"},
           {"date": "2027-01-01", "value": "3.4", "realtime_start": "2025-12-10", "realtime_end": "9999-12-31"},
           {"date": "2026-01-01", "value": "4.1", "realtime_start": "2026-03-18", "realtime_end": "9999-12-31"},
           {"date": "2028-01-01", "value": ".", "realtime_start": "2026-03-18", "realtime_end": "9999-12-31"}]
    # an unchanged figure stays in later projections of that year or before it; a past year (2025 in 2026) drops out
    assert C.sep_paths(obs) == [("2024-09-18", {"2025": 4.4}), ("2025-12-10", {"2025": 4.4, "2026": 3.9, "2027": 3.4}),
                                ("2026-03-18", {"2026": 4.1, "2027": 3.4})]


def test_history_series_compact():
    h = C.history_series({"LUR": {"USA": {"1979": 5, "1980": 7.1, "1981": 7.6, "1982": None}}}, first=1980)
    assert h["USA"]["LUR"] == [1980, [7.1, 7.6]]


def test_short_names():
    assert C.short_name("CHN", "China, People's Republic of") == "China"
    assert C.short_name("TWN", "Taiwan Province of China") == "Taiwan"
    assert C.short_name("SSQ", "Sub-Saharan Africa (Region) ") == "Sub-Saharan Africa"
    assert C.short_name("XYZ", "Somewhere, Islamic Republic of") == "Somewhere"
    assert C.short_name("USA", "United States") == "United States"
