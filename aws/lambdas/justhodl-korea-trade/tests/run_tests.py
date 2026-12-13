"""justhodl-korea-trade: the document readers, the release reader, the reading and the bank's run.

The owner, 2026-12-07: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no stage. I
have not looked into why. Do this". The release fixtures are the bodies of real monthly releases of Korea's Ministry
of Trade, Industry and Resources as ops 7326 read them on 2026-12-07 (a page, a .hwpx and a .hwp of the new layout;
two pages of the older one) and ops 7344 on 2026-12-10 (four attachments of the layout whose tables run by columns). The compound-file and .hwpx containers are built here, byte by byte, around those lines.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import struct
import sys
import unittest
import zipfile
import zlib

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import hangul_docs as H  # noqa: E402
import korea_release as K  # noqa: E402
import korea_trade as T  # noqa: E402
import lambda_function as E  # noqa: E402

LINES = json.loads(gzip.decompress((HERE / "fixtures" / "release-lines.json.gz").read_bytes()))["lines"]
NOW = datetime(2026, 12, 7, 16, 0, tzinfo=timezone.utc)
END, FREE, FATSECT = 0xFFFFFFFE, 0xFFFFFFFF, 0xFFFFFFFD


def hwpx(lines, cells=()):
    """A .hwpx holding one paragraph a line; `cells` go into a table inside the last paragraph."""
    ns = 'xmlns:hp="http://www.hancom.co.kr/hwpml/2011/paragraph" xmlns:hs="http://www.hancom.co.kr/hwpml/2011/section"'
    esc = lambda s: s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    body = "".join("<hp:p><hp:run><hp:t>%s</hp:t></hp:run></hp:p>" % esc(x) for x in lines)
    if cells:
        body += "<hp:p><hp:run><hp:tbl><hp:tr>%s</hp:tr></hp:tbl></hp:run></hp:p>" % "".join(
            "<hp:tc><hp:subList><hp:p><hp:run><hp:t>%s</hp:t></hp:run></hp:p></hp:subList></hp:tc>" % esc(c) for c in cells)
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("mimetype", "application/hwp+zip")
        z.writestr("Contents/header.xml", "<x/>")
        z.writestr("Contents/section0.xml", "<hs:sec %s>%s</hs:sec>" % (ns, body))
    return out.getvalue()


def record(tag, payload, level=0):
    if len(payload) < 0xFFF:
        return struct.pack("<I", tag | (level << 10) | (len(payload) << 20)) + payload
    return struct.pack("<II", tag | (level << 10) | (0xFFF << 20), len(payload)) + payload


def section(lines):
    """A body-text section: a paragraph header and a text record a line, each text ending in the paragraph mark."""
    out = b""
    for line in lines:
        out += record(66, b"\0" * 22) + record(67, line.encode("utf-16-le") + struct.pack("<H", 13), 1)
    return out


def cfb(section0, flags=1, storage="BodyText"):
    """A compound file with FileHeader (in the mini stream) and <storage>/Section0, 512-byte sectors."""
    size, sectors, fat = 512, [], {}

    def put(data):
        start = len(sectors)
        n = max(1, (len(data) + size - 1) // size)
        for i in range(n):
            sectors.append(data[i * size:(i + 1) * size].ljust(size, b"\0"))
            fat[start + i] = start + i + 1 if i < n - 1 else END
        return start

    sectors.append(b"")                       # sector 0: the FAT itself, written last
    fat[0] = FATSECT
    header = (b"HWP Document File".ljust(32, b"\0") + struct.pack("<II", 0x05010000, flags)).ljust(256, b"\0")
    minis, minifat = [header], [1, 2, 3, END]            # the header's four 64-byte mini sectors
    small = len(section0) < 4096
    if small:
        first_mini = 4
        n = max(1, (len(section0) + 63) // 64)
        minis.append(section0.ljust(n * 64, b"\0"))
        minifat += [first_mini + i + 1 for i in range(n - 1)] + [END]
    mini_start = put(b"".join(minis))
    minifat_start = put(struct.pack("<%dI" % len(minifat), *minifat).ljust(size, b"\xff"))
    body_start = (4 if small else put(section0))

    def entry(name, typ, left=FREE, right=FREE, child=FREE, start=END, length=0):
        raw = name.encode("utf-16-le")
        return raw.ljust(64, b"\0") + struct.pack("<HBBIII", len(raw) + 2, typ, 1, left, right, child) + b"\0" * 36 + struct.pack("<IQ", start, length)

    directory = (entry("Root Entry", 5, child=1, start=mini_start, length=len(b"".join(minis)))
                 + entry(storage, 1, right=2, child=3) + entry("FileHeader", 2, start=0, length=256)
                 + entry("Section0", 2, start=body_start, length=len(section0)))
    dir_start = put(directory)
    table = [fat.get(i, FREE) for i in range(128)]
    sectors[0] = struct.pack("<128I", *table)
    head = (H.OLE + b"\0" * 16 + struct.pack("<HHHHH", 0x3E, 3, 0xFFFE, 9, 6) + b"\0" * 6
            + struct.pack("<IIIIIIIII", 0, 1, dir_start, 0, 4096, minifat_start, 1, END, 0) + struct.pack("<109I", 0, *([FREE] * 108)))
    return head.ljust(512, b"\0") + b"".join(sectors)


def hwp(lines, **kw):
    packer = zlib.compressobj(9, zlib.DEFLATED, -15)
    return cfb(packer.compress(section(lines)) + packer.flush(), **kw)


class Memory:
    def __init__(self):
        self.data, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.data:
            exc = Exception("NoSuchKey")
            exc.response = {"Error": {"Code": "NoSuchKey"}}
            raise exc
        return {"Body": io.BytesIO(self.data[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.data[Key] = Body
        self.puts.append(Key)


class Site:
    """The ministry's board as a function: a listing of months, each a page that carries its body or only attachments."""
    def __init__(self, pages, per_page=2):
        self.pages, self.per_page, self.asked, self.fail = pages, per_page, [], {}

    def __call__(self, url, most):
        self.asked.append(url)
        for word, left in list(self.fail.items()):
            if word in url and left:
                self.fail[word] = left - 1
                raise E.Refused("RemoteDisconnected" if left < 90 else "status 403")
        if "pageIndex=" in url and "/view" not in url:
            index = int(url.split("pageIndex=")[1].split("&")[0])
            months = sorted(self.pages, reverse=True)[(index - 1) * self.per_page:index * self.per_page]
            rows = "".join('<tr><td><a href="/kor/article/ATCL3f49a5a8c/%s/view?pageIndex=%d"><span>%s</span></a></td></tr>' % (
                self.pages[m]["article"], index, self.pages[m]["title"]) for m in months)
            return ("<html><table>%s<tr><td><a href='/kor/article/ATCL3f49a5a8c/999/view'>2026년 10월 정보통신산업(ICT) 수출입 동향</a></td></tr></table></html>" % rows).encode()
        for m, page in self.pages.items():
            if "/%s/view" % page["article"] in url:
                files = "".join('<a href="/attach/down/%s/%s" title="%s">%s</a>' % ("a" * 32, name, name, name) for name in page.get("files", {}))
                body = "".join("<p>%s</p>" % x for x in page.get("body", []))
                return ("<html><div><p>등록일</p><p>%s</p></div><div>%s</div><div>%s</div></html>" % (page.get("registered", "2026-12-01"), body, files)).encode()
            for name, blob in page.get("files", {}).items():
                if url.endswith("/" + name):
                    return blob
        raise E.Refused("status 404")


def site():
    return Site({
        "2026-11": {"article": "172476", "title": "2026년 11월 수출입 동향", "body": LINES["2026-11 page"], "files": {"nov.hwpx": hwpx(LINES["2026-11 hwpx"]), "nov.pdf": b"%PDF-1.7 x"}},
        "2026-09": {"article": "172254", "title": "2026년 9월 수출입 동향", "registered": "2026-10-01", "files": {"sep.pdf": b"%PDF-1.7 x", "sep.hwp": hwp(LINES["2026-09 hwp"])}},
        "2025-11": {"article": "171276", "title": "2025년 11월 수출입 동향", "registered": "2025-12-01", "body": LINES["2025-11 page"]},
        "2025-08": {"article": "170869", "title": "2025년 8월 수출입 동향", "registered": "2025-09-01", "files": {"aug.hwpx": hwpx(LINES["2025-08 page"])}},
        "2025-05": {"article": "170581", "title": "2025년 5월 수출입 동향", "files": {"may.pdf": b"%PDF-1.7 only"}},
    })


class Documents(unittest.TestCase):
    def test_a_hwpx_gives_its_paragraphs_then_a_tables_cells_in_order(self):
        raw = hwpx(["first", "second line"], cells=["반도체", "630 (+265)"])
        self.assertEqual(H.kind(raw), "hwpx")
        self.assertEqual(H.hwpx_lines(raw), ["first", "second line", "반도체", "630 (+265)"])
        self.assertEqual(H.lines(raw), H.hwpx_lines(raw))

    def test_a_binary_hwp_is_read_through_its_container_packed_or_not_large_or_small(self):
        lines = ["【총괄】 수출은 1,216.4억 달러", "반도체", "630", "(+265)"]
        for blob in (hwp(lines), cfb(section(lines), flags=0), hwp(LINES["2026-09 hwp"]), cfb(section(LINES["2026-09 hwp"]), flags=0)):
            self.assertEqual(H.kind(blob), "hwp")
        self.assertEqual(H.hwp_lines(hwp(lines)), lines)                                 # a section small enough for the mini stream
        self.assertEqual(H.hwp_lines(cfb(section(lines), flags=0)), lines)                # not packed
        self.assertEqual(H.hwp_lines(cfb(section(LINES["2026-09 hwp"]), flags=0)), LINES["2026-09 hwp"])   # a section in ordinary sectors
        self.assertEqual(H.hwp_lines(hwp(LINES["2026-09 hwp"])), LINES["2026-09 hwp"])

    def test_control_characters_and_long_records_do_not_spill_into_the_text(self):
        text = struct.pack("<8H", 11, 0, 0, 0, 0, 0, 0, 11) + "반도체".encode("utf-16-le") + struct.pack("<8H", 9, 0, 0, 0, 0, 0, 0, 9) + "630".encode("utf-16-le") + struct.pack("<H", 13)
        long = ("가" * 3000).encode("utf-16-le")
        got = [H._paragraph(p) for tag, p in H._records(record(66, b"\0" * 22) + record(67, text) + record(67, long)) if tag == 67]
        self.assertEqual(got, ["반도체 630", "가" * 3000])

    def test_what_is_not_a_readable_document_is_refused_by_name(self):
        for blob in (b"not a document", H.OLE + b"\0" * 20, b"PK\x03\x04broken"):
            self.assertIsNone(H.lines(blob) if H.kind(blob) is None else None)
        with self.assertRaises(H.Unreadable):
            H.hwp_lines(H.OLE + b"\0" * 600)
        with self.assertRaises(H.Unreadable):
            H.hwp_lines(hwp(["a"], flags=3))                                              # locked with a password
        with self.assertRaises(H.Unreadable):
            H.hwp_lines(hwp(["a"], storage="ViewText"))                                   # a sealed distribution copy has no body text
        with self.assertRaises(H.Unreadable):
            H.hwpx_lines(b"PK\x03\x04broken")
        self.assertEqual(H.kind(b"%PDF-1.7"), "pdf")
        self.assertIsNone(H.lines(b"%PDF-1.7"))

    def test_a_page_becomes_lines_by_cell_and_its_attachments_are_listed(self):
        page = '<html><script>var x="<td>no</td>"</script><table><tr><td><p>반도체</p></td><td><p>630 <b>(+265)</b></p></td></tr></table><a class="f" href="/attach/down/aa/bb" title="11월.hwpx">11월.hwpx [1 KB]</a><a href="/attach/down/aa/cc"><img alt=""></a><a href="/x">no</a></html>'
        self.assertEqual(H.page_lines(page.encode()), ["반도체", "630 (+265)", "11월.hwpx [1 KB] no"])
        self.assertEqual(H.attachments(page), [("11월.hwpx [1 KB]", "/attach/down/aa/bb"), ("", "/attach/down/aa/cc")])
        self.assertEqual(E.order([("a.pdf", "1"), ("b.hwp", "2"), ("", "3"), ("c.hwpx [1 KB]", "4"), ("d.xlsx", "5")]), [("c.hwpx [1 KB]", "4"), ("b.hwp", "2"), ("", "3")])


class Release(unittest.TestCase):
    def test_only_the_monthly_release_is_taken_by_its_title(self):
        self.assertEqual([K.month_of(t) for t in ("2026년 11월 수출입 동향", "2026년 6월 및 상반기 수출입 동향", "2025년 연간 및 12월 수출입 동향", "2024년 상반기 및 6월 수출입동향")],
                         ["2026-11", "2026-06", "2025-12", "2024-06"])
        for title in ("2026년 10월 정보통신산업(ICT) 수출입 동향", "수출입 동향 점검회의 개최", "2026년 13월 수출입 동향", "11월 수출입 동향", None):
            self.assertIsNone(K.month_of(title), title)

    def test_the_new_layout_reads_the_same_from_a_page_a_hwpx_and_a_hwp(self):
        page, doc = K.read(LINES["2026-11 page"], "2026-11"), K.read(LINES["2026-11 hwpx"], "2026-11")
        self.assertEqual(page, doc)
        self.assertEqual((page["exports_usd_bn"], page["exports_yoy_pct"], page["imports_usd_bn"], page["imports_yoy_pct"], page["balance_usd_bn"]), (121.64, 100.2, 73.03, 42.4, 48.61))
        self.assertEqual(page["chips"], {"usd_bn": 62.98, "yoy_pct": 264.9, "rounded": False, "share_pct": 51.78})
        self.assertEqual(len(page["items"]), 20)
        by = {r["key"]: r for r in page["items"]}
        self.assertEqual((by["computers"]["usd_bn"], by["computers"]["yoy_pct"], by["computers"]["rounded"]), (7.13, 410.3, False))     # a sentence gives the decimal
        self.assertEqual((by["auto_parts"]["usd_bn"], by["auto_parts"]["yoy_pct"], by["auto_parts"]["rounded"]), (1.7, 9.0, True))      # the table alone: whole 억 달러
        self.assertEqual((by["autos"]["yoy_pct"], by["household"]["yoy_pct"]), (-2.8, -13.0))                                           # △ is a fall
        self.assertEqual([(r["key"], r["usd_bn"], r["yoy_pct"]) for r in page["regions"]][:3], [("china", 30.6, 154.0), ("us", 26.2, 153.0), ("japan", 3.1, 33.0)])
        self.assertEqual(len(page["regions"]), 9)
        self.assertEqual(page["memory"]["dram"], {"label": "DDR5 16Gb", "months": ["2026-07", "2026-08", "2026-09", "2026-10", "2026-11"], "usd": [45.0, 46.5, 48.0, 50.0, 51.0]})
        self.assertEqual(page["memory"]["nand"]["usd"][-1], 28.2)
        sep = K.read(LINES["2026-09 hwp"], "2026-09")
        self.assertEqual((sep["exports_usd_bn"], sep["chips"]["usd_bn"], sep["chips"]["yoy_pct"], len(sep["items"]), len(sep["regions"])), (120.94, 60.3, 262.8, 20, 9))

    def test_the_older_layout_gives_the_totals_semiconductors_and_the_years_lines(self):
        nov = K.read(LINES["2025-11 page"], "2025-11")
        self.assertEqual((nov["exports_usd_bn"], nov["exports_yoy_pct"], nov["balance_usd_bn"]), (61.04, 8.4, 9.73))
        self.assertEqual(nov["chips"], {"usd_bn": 17.26, "yoy_pct": 38.6, "rounded": False, "share_pct": 28.28})        # the sentence's decimal over the list's whole number
        self.assertTrue(nov["items_listed_only"] and nov["regions"] == [] and nov["memory"] == {})
        self.assertEqual((len(nov["year_lines"]["exports"]), nov["year_lines"]["exports"]["2025-09"]), (11, (65.9, 13.0)))
        aug = K.read(LINES["2025-08 page"], "2025-08")
        self.assertEqual((aug["chips"]["usd_bn"], aug["chips"]["yoy_pct"], aug["imports_yoy_pct"]), (15.1, 27.1, -4.0))
        self.assertEqual(aug["year_lines"]["chips"], {"2025-01": (10.1, 8.0), "2025-02": (9.6, -3.0), "2025-03": (13.1, 12.0), "2025-04": (11.7, 17.0),
                                                      "2025-05": (13.8, 21.0), "2025-06": (15.0, 12.0), "2025-07": (14.7, 32.0), "2025-08": (15.1, 27.0)})

    def test_the_layout_that_states_each_product_in_a_sentence_is_read_and_a_part_is_not_the_product(self):
        may = K.read(LINES["2026-05 hwp sentences"], "2026-05")
        self.assertEqual((may["exports_usd_bn"], may["exports_yoy_pct"], may["imports_usd_bn"], may["balance_usd_bn"]), (87.75, 53.2, 60.8, 26.95))
        self.assertEqual(may["chips"], {"usd_bn": 37.16, "yoy_pct": 169.4, "rounded": False, "share_pct": 42.35})
        self.assertTrue(may["items_listed_only"])
        self.assertEqual([(r["key"], r["usd_bn"], r["yoy_pct"]) for r in may["items"]][:4], [("semiconductors", 37.16, 169.4), ("autos", 5.83, -5.9), ("computers", 4.18, 290.7), ("machinery", 3.82, -6.3)])
        self.assertEqual(len({r["key"] for r in may["items"]}), len(may["items"]))           # 자동차 is not read out of 자동차부품, nor twice
        june = K.read(LINES["2026-06 hwp sentences"], "2026-06")
        self.assertEqual((june["chips"]["usd_bn"], june["chips"]["yoy_pct"], june["exports_usd_bn"]), (44.82, 199.5, 102.25))
        by = {r["key"]: r for r in june["items"]}
        self.assertEqual((by["autos"]["usd_bn"], by["auto_parts"]["usd_bn"], by["auto_parts"]["yoy_pct"]), (6.71, 1.74, -2.4))
        text = "【총괄】‘25.7월 수출은 전년 동월 대비 5.9% 증가한 608.2억 달러, 수입은 0.7% 증가한 542.1억 달러, 무역수지는 66.1억 달러 흑자를 기록하였다."
        self.assertIsNone(K.stated("반도체 수출은 메모리 반도체 (94.7 억 달러 , +39.3%) 를 중심으로", "반도체"))
        self.assertEqual(K.stated("(IT) 반도체 수출(448.2억 달러, +199.5%)은", "반도체"), (44.82, 199.5))
        self.assertIsNone(K.stated("자동차부품(17.4억 달러, △2.4%) 수출은", "자동차"))
        part = K.read([text, "반도체 수출은 메모리 반도체 (94.7 억 달러 , +39.3%) 를 중심으로 역대 7 월 중 최대실적인 147.1 억 달러 (+31.6%) 를 기록하였다 ."], "2025-07")
        self.assertEqual((part["chips"]["usd_bn"], part["chips"]["yoy_pct"]), (14.71, 31.6))

    def test_the_layouts_whose_tables_run_by_columns_are_read_and_an_annual_release_gives_the_month(self):
        dec = K.read(LINES["2025-12 hwp older"], "2025-12")                                     # 2025's annual release: the year's figures come first
        self.assertEqual((dec["exports_usd_bn"], dec["exports_yoy_pct"], dec["imports_usd_bn"], dec["imports_yoy_pct"], dec["balance_usd_bn"]), (69.57, 13.4, 57.4, 4.6, 12.18))
        self.assertEqual(dec["chips"], {"usd_bn": 20.77, "yoy_pct": 43.2, "rounded": False, "share_pct": 29.85})
        self.assertEqual((len(dec["items"]), len(dec["regions"])), (15, 9))
        prev = K.read(LINES["2024-12 hwp older"], "2024-12")
        self.assertEqual((prev["exports_usd_bn"], prev["balance_usd_bn"], prev["chips"]["usd_bn"], prev["chips"]["yoy_pct"]), (61.38, 6.49, 14.51, 31.5))
        may = K.read(LINES["2025-05 hwpx older"], "2025-05")                                    # △ before a percent, + before a balance
        self.assertEqual((may["exports_usd_bn"], may["exports_yoy_pct"], may["imports_usd_bn"], may["imports_yoy_pct"], may["balance_usd_bn"]), (57.27, -1.3, 50.33, -5.3, 6.94))
        self.assertEqual((may["chips"]["usd_bn"], may["chips"]["yoy_pct"]), (13.79, 21.2))       # the 2025-08 release's year line: 138 (+21)
        by = {r["key"]: r for r in may["items"]}
        self.assertEqual((by["petroleum"]["usd_bn"], by["petroleum"]["yoy_pct"], by["batteries"]["usd_bn"]), (3.58, -20.9, 0.52))
        self.assertEqual([(r["key"], r["usd_bn"], r["yoy_pct"]) for r in may["regions"]][:2], [("us", 10.05, -8.1), ("china", 10.42, -8.4)])
        jul = K.read(LINES["2023-07 hwpx older"], "2023-07")                                    # names written with spaces ('철 강', '중 국')
        self.assertEqual((jul["exports_usd_bn"], jul["chips"]["usd_bn"], jul["chips"]["yoy_pct"], jul["imports_usd_bn"], jul["balance_usd_bn"]), (50.33, 7.44, -33.6, 48.71, 1.63))
        self.assertEqual(([r["key"] for r in jul["regions"]], {r["key"] for r in jul["items"]} >= {"steel", "textiles", "ships", "appliances", "auto_parts"}),
                         (["china", "asean", "us", "eu", "latin_america", "middle_east", "india", "japan"], True))   # Japan and India from the footnote beside the six-region table
        self.assertEqual([(r["key"], r["usd_bn"], r["yoy_pct"]) for r in jul["regions"][6:]], [("india", 1.43, -39.5), ("japan", 2.35, -5.9)])
        head = ["【총괄】’23.7월 수출은 전년 대비 16.5% 감소한 503.3억 달러, 수입은 25.4% 감소한 487.1억 달러, 무역수지는 16.3억 달러 흑자를 기록하였다."]
        table = ["구 분", "반도체", "전 체", "수출액", "74.4", "503.3", "증감률", "△33.6", "△16.5"]
        self.assertEqual(K.columns(head + ["【 6월 15대 주요 품목별 수출액(억달러) 및 증감률(%) 】"] + table, "2023-07", "품목"), ([], None))    # another month's table
        self.assertEqual(K.columns(head + ["【 7월 15대 주요 품목별 수출액(억달러) 및 증감률(%) 】"] + table[:-1], "2023-07", "품목"), ([], None))  # a change missing
        self.assertEqual(K.totals(K.squeeze(["’24년 수입은 1.6% 감소한 6,320억 달러, 무역수지는 +518억 달러 흑자"]), "2024-12"), {})                # the year's, not the month's

    def test_the_older_releases_give_japan_india_and_the_cis_from_their_annex_and_never_vietnam_twice(self):
        whole = K.read(LINES["2023-07 hwpx older"] + LINES["2023-07 annex"], "2023-07")
        by = {r["key"]: (r["usd_bn"], r["yoy_pct"]) for r in whole["regions"]}
        self.assertEqual(sorted(by), sorted(["china", "asean", "us", "eu", "latin_america", "middle_east", "japan", "india", "cis"]))
        self.assertEqual((by["japan"], by["cis"], by["india"], by["china"]), ((2.348, -5.9), (0.974, -0.8), (1.43, -39.5), (9.9, -25.1)))   # the annex in millions; the table's own six kept
        self.assertEqual(K.annex(LINES["2023-07 annex"], "2023-08"), {})                     # the table's last column is July: not August's
        self.assertEqual(K.annex(LINES["2023-07 annex"], "2023-07")["베트남"], (4.395, -15.9))  # read, but Vietnam is part of ASEAN and is not added
        self.assertEqual(K.others(["* 기타지역 ‘23.8월 수출액 : (일본)23.7억달러(△6.9%)"], K.squeeze(["* 기타지역 ‘23.8월 수출액 : (일본)23.7억달러(△6.9%)"]), "2023-07", []), [])  # another month's footnote

    def test_a_total_written_without_brackets_still_pairs_and_a_broken_table_is_refused(self):
        head = ["【총괄】‘26.10월 수출은 전년 동월 대비 93.7% 증가한 1,152.8억 달러, 수입은 36.0% 증가한 727.8억 달러, 무역수지는 425.0억 달러 흑자", "【 10월 20대 주요품목별 수출액(억 달러) 및 증감률(%) 】"]
        ok = K.read(head + ["반도체 자동차 총 수출액", "564 (+259) 65 (+18) 1,153 +94"], "2026-10")
        self.assertEqual([(r["key"], r["usd_bn"], r["yoy_pct"]) for r in ok["items"]], [("semiconductors", 56.4, 259.0), ("autos", 6.5, 18.0)])
        with self.assertRaises(K.Shape):
            K.read(head + ["반도체 자동차 총 수출액", "564 (+259) 65 (+18)"], "2026-10")                 # three names, two figures
        with self.assertRaises(K.Shape):
            K.read(head + ["반도체 총 수출액", "564 (+259) 900 (+94)"], "2026-10")                       # a total that is not the month's exports
        with self.assertRaises(K.Shape):
            K.read(head[:1], "2026-10")                                                                  # no semiconductor figure at all

    def test_a_part_of_semiconductors_is_never_taken_for_the_whole(self):
        lines = ["【총괄】‘26.6월 수출은 전년 동월 대비 70.9% 증가한 1,022.5억 달러, 수입은 30.3% 증가한 661.0억 달러, 무역수지는 361.5억 달러 흑자",
                 "반도체 수출은 시스템반도체가 45.4억 달러(+59.5%)를 기록한 가운데 호조세를 이어갔다."]
        with self.assertRaises(K.Shape) as caught:
            K.read(lines, "2026-06")
        self.assertIn("not the product's total", str(caught.exception))
        across = [lines[0], "반도체 수출은 265%, 반도체 외 품목 수출은 35% 증가했다. 일평균 수출은 96% 증가한 152.9억 달러로 최대였다."]
        with self.assertRaises(K.Shape) as caught:
            K.read(across, "2026-06")                                                        # a figure of the next sentence is not the product's
        self.assertIn("no exports total or no semiconductor figure", str(caught.exception))

    def test_a_regions_table_of_another_layout_is_left_out_not_fatal(self):
        lines = LINES["2026-11 hwpx"] + ["【 11월 9대 주요지역별 수출액(억 달러) 및 증감률(%) 】", "구 분 중국 미국 일본", "수출액 306 262", "증감률"]
        got = K.read(lines, "2026-11")
        self.assertEqual(len(got["regions"]), 9)
        cut = [x for x in LINES["2025-11 page"]] + ["【 11월 9대 주요지역별 수출액(억 달러) 및 증감률(%) 】", "구 분 중국 미국", "수출액 306"]
        self.assertEqual(K.read(cut, "2025-11")["regions"], [])


class Reading(unittest.TestCase):
    def releases(self):
        out = {"2026-11": K.read(LINES["2026-11 page"], "2026-11"), "2026-09": K.read(LINES["2026-09 hwp"], "2026-09"),
               "2025-11": K.read(LINES["2025-11 page"], "2025-11"), "2025-08": K.read(LINES["2025-08 page"], "2025-08")}
        return json.loads(json.dumps(out))                                                   # as the bank keeps them: through JSON

    def test_the_reading_names_the_month_its_age_the_figures_and_where_they_came_from(self):
        rel = self.releases()
        rel["2026-11"].update(article="172476", title="2026년 11월 수출입 동향", registered="2026-12-01", read_from="the release's page")
        doc = T.build(rel, NOW.date(), "2026-12-07T16:00:00Z", ["2025-05: not read (page: nothing)"], {"2026-11": {}, "2025-05": {}})
        self.assertEqual((doc["ok"], doc["month"], doc["months_behind"], doc["stale"]), (True, "2026-11", 1, False))
        self.assertEqual(doc["headline"], "Korea exported $121.6bn in 2026-11, +100.2% on the year; semiconductors $63.0bn, +264.9%, 51.8% of the total")
        self.assertEqual((doc["chips"]["usd_bn_year_ago"], doc["chips"]["share_year_ago_pct"], doc["chips"]["less_chips_yoy_pct"]), (17.26, 28.41, 34.85))
        self.assertEqual((doc["chips"]["yoy_3m_ago_pct"], doc["chips"]["trend"]), (None, None))          # August 2026 was not read: no trend is made up
        self.assertEqual(doc["release"]["link"], "https://www.motir.go.kr/kor/article/ATCL3f49a5a8c/172476/view")
        self.assertEqual((doc["months_read"], doc["months_listed_not_read"]), (["2025-08", "2025-11", "2026-09", "2026-11"], ["2025-05"]))
        self.assertEqual(doc["problems"], ["2025-05: not read (page: nothing)"])
        self.assertIn("공공누리 1유형", doc["publisher"]["licence"])

    def test_the_record_takes_a_months_own_release_over_a_later_releases_line_and_marks_the_rest(self):
        rows = {r["m"]: r for r in T.record(self.releases())}
        self.assertEqual((rows["2025-08"]["chips"], rows["2025-08"]["chips_yoy"], rows["2025-08"]["exact"], rows["2025-08"]["from"]), (15.1, 27.1, True, "its own release"))
        self.assertEqual((rows["2025-03"]["chips"], rows["2025-03"]["exact"], rows["2025-03"]["exports"]), (13.1, False, 58.1))       # chips from August's line, exports from November's
        self.assertIn("release for 2025-", rows["2025-03"]["from"])
        self.assertEqual((rows["2025-09"]["exports"], rows["2025-09"].get("chips")), (65.9, None))                                    # only what a line gives
        self.assertEqual(rows["2026-11"]["share"], 51.78)
        self.assertEqual(sorted(rows)[0], "2025-01")

    def test_an_old_newest_month_is_stale_and_no_release_is_no_reading(self):
        self.assertTrue(T.build(self.releases(), datetime(2027, 3, 2).date(), "2027-03-02T03:20:00Z")["stale"])
        self.assertFalse(T.build(self.releases(), datetime(2027, 1, 20).date(), "2027-01-20T03:20:00Z")["stale"])                    # two months behind is still taken
        empty = T.build({}, NOW.date(), "x")
        self.assertEqual((empty["ok"], empty["why"]), (False, "no monthly release has been read"))
        self.assertEqual(T.build({"2026-11": {"chips": None}}, NOW.date(), "x")["ok"], False)


class Run(unittest.TestCase):
    def go(self, s3, web, now=NOW, **kw):
        logs = []
        out, doc, releases = E.run(s3, web, now, log=logs.append, sleep=lambda s: None, **kw)
        return out, doc, releases, logs

    def test_the_first_run_fills_the_record_from_pages_and_attachments_and_keeps_originals_closed(self):
        s3, web = Memory(), site()
        out, doc, releases, logs = self.go(s3, web)
        self.assertEqual(out["read_this_run"], ["2026-11", "2026-09", "2025-11", "2025-08"])
        self.assertEqual([releases[m]["read_from"] for m in out["read_this_run"]],
                         ["the release's page", "the release's .hwp attachment", "the release's page", "the release's .hwpx attachment"])
        self.assertEqual((releases["2026-09"]["registered"], releases["2026-09"]["article"]), ("2026-10-01", "172254"))
        self.assertEqual(sorted(s3.puts), ["data/korea-trade.json", "data/warm/korea-trade/_state.json", "data/warm/korea-trade/releases.json.gz",
                                           "korea-trade-bank/original/2025-08.hwpx.gz", "korea-trade-bank/original/2025-11.page.gz",
                                           "korea-trade-bank/original/2026-09.hwp.gz", "korea-trade-bank/original/2026-11.page.gz"])
        self.assertFalse(any(k.startswith("data/") and "original" in k for k in s3.puts))        # what the ministry served is never under the published folder
        published = json.loads(s3.data["data/korea-trade.json"])
        self.assertEqual((published["month"], published["chips"]["usd_bn"], published["asked"]["months_read_this_run"]), ("2026-11", 62.98, out["read_this_run"]))
        self.assertEqual(published["months_listed_not_read"], ["2025-05"])
        self.assertTrue(any(p.startswith("2025-05: not read") and "pdf" in p for p in published["problems"]))
        self.assertFalse(any(".pdf" in u for u in web.asked if "/attach/" in u and "may" not in u))   # a PDF is never fetched when its name says so
        self.assertTrue(all("ICT" not in (r.get("title") or "") for r in releases.values()))
        self.assertTrue(all("[korea-trade]" in line for line in logs))

    def test_a_later_run_asks_the_board_once_and_reads_only_a_new_month(self):
        s3, web = Memory(), site()
        self.go(s3, web)
        web.asked.clear()
        s3.puts.clear()
        out, doc, releases, logs = self.go(s3, web)
        self.assertEqual((out["read_this_run"], len([u for u in web.asked if "/view" not in u and "/attach/" not in u])), ([], 1))
        self.assertEqual(s3.puts, ["data/korea-trade.json", "data/warm/korea-trade/_state.json"])        # the reading is restamped; nothing else is rewritten
        web.pages["2026-12"] = {"article": "172600", "title": "2026년 연간 및 12월 수출입 동향", "registered": "2027-01-01",
                                "body": [x.replace("11 월", "12 월").replace("11월", "12월").replace("‘26.11", "‘26.12") for x in LINES["2026-11 page"]]}
        out, doc, releases, logs = self.go(s3, web, now=datetime(2027, 1, 2, 3, 20, tzinfo=timezone.utc))
        self.assertEqual((out["read_this_run"], doc["month"], doc["months_behind"]), (["2026-12"], "2026-12", 1))

    def test_the_record_is_filled_a_few_releases_a_run_from_the_list_the_bank_kept(self):
        s3, web = Memory(), site()
        out, doc, releases, logs = self.go(s3, web, most=2)
        self.assertEqual((out["read_this_run"], doc["months_listed_not_read"]), (["2026-11", "2026-09"], ["2025-05", "2025-08", "2025-11"]))
        web.asked.clear()
        out, doc, releases, logs = self.go(s3, web, most=2)                                  # the board's first page only; the older months come from the kept list
        self.assertEqual(out["read_this_run"], ["2025-11", "2025-08"])
        self.assertEqual(len([u for u in web.asked if "pageIndex=" in u and "/view" not in u]), 1)
        self.assertEqual(sorted(json.loads(gzip.decompress(s3.data["data/warm/korea-trade/releases.json.gz"]))["listing"]), ["2025-05", "2025-08", "2025-11", "2026-09", "2026-11"])

    def test_a_month_that_cannot_be_read_is_tried_a_few_runs_then_left_and_never_blocks_the_reading(self):
        s3, web = Memory(), site()
        for n in range(1, E.TRIES + 2):
            web.asked.clear()
            out, doc, releases, logs = self.go(s3, web, pages=3)
            tried = json.loads(s3.data["data/warm/korea-trade/_state.json"])["tried"]["2025-05"]
            self.assertEqual(tried["n"], min(n, E.TRIES))
            self.assertEqual(any("/170581/view" in u for u in web.asked), n <= E.TRIES)
            self.assertTrue(doc["ok"] and any(p.startswith("2025-05: not read") for p in doc["problems"]))

    def test_a_month_left_by_an_earlier_reader_is_tried_again_by_a_mended_one(self):
        s3, web = Memory(), site()
        for _ in range(E.TRIES):
            self.go(s3, web, pages=3)
        state = json.loads(s3.data["data/warm/korea-trade/_state.json"])
        self.assertEqual((state["tried"]["2025-05"]["n"], state["tried"]["2025-05"]["reader"]), (E.TRIES, K.READER))
        state["tried"]["2025-05"].pop("reader")                                                  # a note kept before the reader had an edition
        s3.data["data/warm/korea-trade/_state.json"] = json.dumps(state).encode("utf-8")
        web.asked.clear()
        self.go(s3, web, pages=3)
        self.assertTrue(any("/170581/view" in u for u in web.asked))                             # edition 1 gave up; edition 2 tries again
        self.assertEqual(json.loads(s3.data["data/warm/korea-trade/_state.json"])["tried"]["2025-05"]["n"], 1)
        web.asked.clear()
        for _ in range(E.TRIES):
            self.go(s3, web, pages=3)
        web.asked.clear()
        self.go(s3, web, pages=3)
        self.assertFalse(any("/170581/view" in u for u in web.asked))                            # and gives up again after its own tries

    def test_a_month_an_older_reader_read_is_read_again_from_its_kept_original_without_asking_the_ministry(self):
        s3, web = Memory(), site()
        self.go(s3, web)
        held = json.loads(gzip.decompress(s3.data["data/warm/korea-trade/releases.json.gz"]))
        self.assertTrue(all(r["reader"] == K.READER for r in held["releases"].values()))
        full = held["releases"]["2026-11"]["regions"]
        for month, rel in held["releases"].items():                                        # as an older reader left them
            rel.pop("reader")
        held["releases"]["2026-11"]["regions"] = full[:5]
        s3.data["data/warm/korea-trade/releases.json.gz"] = gzip.compress(json.dumps(held).encode("utf-8"))
        del s3.data["korea-trade-bank/original/2025-08.hwpx.gz"]                              # an original that is not there
        web.asked.clear()
        out, doc, releases, logs = self.go(s3, web)
        self.assertFalse(any("/%s/view" % r["article"] in u for r in held["releases"].values() for u in web.asked))   # read from the bank's own copy, not the ministry
        self.assertEqual((releases["2026-11"]["regions"], doc["asked"]["months_read_again"]), (full, ["2026-11"]))
        self.assertEqual((releases["2026-11"]["article"], releases["2026-11"]["read_from"]), ("172476", "the release's page"))
        self.assertEqual(releases["2025-08"]["regions"], held["releases"]["2025-08"]["regions"])  # left as it was read
        self.assertTrue(all(r["reader"] == K.READER for r in releases.values()))
        self.assertTrue(any("2025-08 not read again" in line for line in logs))
        s3.puts.clear()
        out, doc, releases, logs = self.go(s3, web)
        self.assertEqual((doc["asked"]["months_read_again"], s3.puts), ([], ["data/korea-trade.json", "data/warm/korea-trade/_state.json"]))   # once only

    def test_a_dropped_connection_is_asked_once_more_and_four_refusals_stop_the_run(self):
        s3, web = Memory(), site()
        web.fail = {"/172254/view": 1}                                                       # the September page drops once
        out, doc, releases, logs = self.go(s3, web)
        self.assertIn("2026-09", out["read_this_run"])
        self.assertEqual(len([u for u in web.asked if "/172254/view" in u]), 2)
        s3, web = Memory(), site()
        web.fail = {"/view": 99}                                                             # every release page is refused outright
        out, doc, releases, logs = self.go(s3, web)
        self.assertEqual((out["ok"], out["read_this_run"]), (False, []))
        self.assertEqual(len([u for u in web.asked if "/view" in u]), E.REFUSALS)
        self.assertTrue(any("stopped after 4 refusals" in p for p in doc["problems"]))
        self.assertEqual(json.loads(s3.data["data/korea-trade.json"])["ok"], False)             # a first run with nothing says so

    def test_a_silent_board_keeps_the_last_good_reading_and_a_dry_run_writes_nothing(self):
        s3, web = Memory(), site()
        self.go(s3, web)
        good = s3.data["data/korea-trade.json"]
        web.fail = {"pageIndex=": 99}
        out, doc, releases, logs = self.go(s3, web, now=datetime(2026, 12, 8, 3, 20, tzinfo=timezone.utc))
        self.assertTrue(out["ok"] and any("the board's page 1 did not answer" in p for p in doc["problems"]))
        self.assertEqual(json.loads(s3.data["data/korea-trade.json"])["generated_at"], "2026-12-08T03:20:00Z")     # rebuilt from what is held, and it says the board was silent
        self.assertEqual(json.loads(s3.data["data/korea-trade.json"])["chips"], json.loads(good)["chips"])
        s3, web = Memory(), site()
        out, doc, releases, logs = self.go(s3, web, dry=True)
        self.assertEqual((s3.puts, out["written"], out["dry_run"], out["month"]), ([], 0, True, "2026-11"))

    def test_the_bank_asks_only_the_ministry_with_an_honest_name(self):
        text = (HERE.parent / "source" / "lambda_function.py").read_text(encoding="utf-8")
        self.assertIn('CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"', text)
        hosts = set(__import__("re").findall(r"https?://([a-z0-9.-]+)", text))
        self.assertEqual(hosts - {"justhodl.ai"}, {"www.motir.go.kr"})
        self.assertNotIn("Mozilla", text)
        self.assertEqual((E.PACE, E.REFUSALS, E.MOST_NEW, E.ORIGINAL.startswith("data/")), (2.0, 4, 10, False))


if __name__ == "__main__":
    unittest.main(verbosity=1)
