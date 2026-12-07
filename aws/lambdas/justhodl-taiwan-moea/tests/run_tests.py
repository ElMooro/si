"""Tests for justhodl-taiwan-moea 1.1.0 (2026-12-07): two doors to each of the ministry's two files.

The ministry's host answered this engine with a block page on every run since at least 2026-11-25 (ops 7298); the
open-data platform's own copy of the same files answers (ops 7299). No network: a fake opener plays both hosts, a fake
bucket holds the document. Run: python run_tests.py"""
from datetime import datetime, timezone
import io
import json
import os
import sys
import types
import unittest
import urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))


class Bucket:
    def __init__(self, objects=None):
        self.objects, self.writes = dict(objects or {}), []

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.objects[Key] = Body
        self.writes.append(Key)


def engine(db):
    fake = types.ModuleType("boto3")
    fake.client = lambda *a, **k: db
    saved = {k: sys.modules.get(k) for k in ("boto3", "lambda_function")}
    sys.modules["boto3"] = fake
    sys.modules.pop("lambda_function", None)
    try:
        import lambda_function as L
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    return L


NOW = datetime.now(timezone.utc)


def roc(months_back):
    """The ministry's period cell (ROC year + month) for the month `months_back` months before this one."""
    y, m = NOW.year, NOW.month - months_back
    while m <= 0:
        y, m = y - 1, m + 12
    return "%03d%02d" % (y - 1911, m), "%04d-%02d" % (y, m)


def orders(last_back=1, n=40):
    rows = ["統計項目,地區代碼,地區別,資料期(民國年),統計值(金額),計量單位"]
    for i in range(n, 0, -1):
        cell, _ = roc(last_back + i - 1)
        rows.append("外銷訂單金額_美元,00,地區別總計,%s,%d,百萬美元" % (cell, 50000 + 100 * (n - i)))
        rows.append("外銷訂單金額_美元,01,美國,%s,%d,百萬美元" % (cell, 9))          # a region: not the total
        rows.append("外銷訂單金額_新臺幣,00,地區別總計,%s,%d,百萬元" % (cell, 7))       # the NT$ leg: not the US$ one
    return ("﻿" + "\n".join(rows) + "\n").encode("utf-8")


def production(last_back=1, n=40):
    rows = ["統計項目,行業別,資料期(民國年),統計值(金額),計量單位"]
    for i in range(n, 0, -1):
        cell, _ = roc(last_back + i - 1)
        rows.append("生產價值,電子零組件製造業,%s,%d,千元" % (cell, 400000000 + 1000000 * (n - i)))
        rows.append("存貨價值,電子零組件製造業,%s,%d,千元" % (cell, 90000000 + 100000 * (n - i)))
    return "\n".join(rows).encode("utf-8")


BLOCK_PAGE = b"<!DOCTYPE html>\n<html><head><title>Attention Required!</title></head><body>blocked</body></html>\n" + b"\n" * 30


class Web:
    """Plays the two hosts. `ministry` / `platform`: bytes to hand over, an int status to refuse with, or None for a timeout."""

    def __init__(self, ministry, platform):
        self.ministry, self.platform, self.asked = ministry, platform, []

    def __call__(self, req, timeout=None):
        url = req.full_url
        self.asked.append((url, req.get_header("User-agent")))
        side = self.ministry if "service.moea.gov.tw" in url else self.platform
        answer = side(url) if callable(side) else side
        if answer is None:
            raise TimeoutError("timed out")
        if isinstance(answer, int):
            raise urllib.error.HTTPError(url, answer, "Forbidden", {}, None)
        return io.BytesIO(answer)


def by_file(orders_bytes, production_bytes):
    return lambda url: production_bytes if ("146531" in url or "%E5%B7%A5%E6%A5%AD" in url) else orders_bytes


class Doors(unittest.TestCase):
    def setUp(self):
        self.db = Bucket()
        self.L = engine(self.db)

    def run_with(self, web, event=None):
        real = self.L.urllib.request.urlopen
        self.L.urllib.request.urlopen = web
        try:
            return self.L.lambda_handler(event or {}, None)
        finally:
            self.L.urllib.request.urlopen = real

    def doc(self):
        return json.loads(self.db.objects["data/taiwan-moea.json"])

    def test_the_two_doors_of_each_file_are_the_ministry_then_the_platforms_copy_of_that_file(self):
        L = self.L
        (d1, u1), (d2, u2) = L.doors(L.F_EXPORT_ORDERS)
        self.assertEqual((d1, d2), ("ministry", "open-data platform copy"))
        self.assertTrue(u1.startswith("https://service.moea.gov.tw/EE520/opendata/%E7%B6%93"))
        self.assertEqual(u2, "https://quality.data.gov.tw/dq_download_csv.php?nid=101580&md5_url=95052f17753e1881ef6239868d6bd097")     # as the platform answered, ops 7299
        self.assertEqual(L.doors(L.F_IP_ELECTRONICS)[1][1], "https://quality.data.gov.tw/dq_download_csv.php?nid=146531&md5_url=a3913390763e3f605f4004328d304e7f")
        self.assertNotIn("Mozilla", L.CLIENT)                 # the engine says what it is; it does not pose as a browser
        self.assertIn("justhodl.ai", L.CLIENT)

    def test_when_the_ministry_answers_its_file_is_used_and_the_platform_is_not_asked(self):
        web = Web(by_file(orders(), production()), 500)
        out = self.run_with(web)
        self.assertEqual(out["doors"]["export_orders"], "ministry")
        self.assertEqual(out["doors"]["semiconductor"], "ministry")
        self.assertTrue(all("service.moea.gov.tw" in u for u, _ in web.asked) and len(web.asked) == 2)
        self.assertTrue(all(agent == self.L.CLIENT for _, agent in web.asked))
        d = self.doc()
        self.assertEqual((d["version"], d["stale"], d["_errors"]), ("1.1.0", False, None))
        eo = d["export_orders"]
        self.assertEqual((eo["latest_period"], eo["latest_value"], eo["n"], eo["months_behind"], eo["stale"], eo["door"]), (roc(1)[1], 53900.0, 40, 1, False, "ministry"))
        self.assertNotIn("doors_refused", eo)
        self.assertEqual(d["semiconductor"]["production"]["door"], "ministry")
        self.assertEqual(d["semiconductor"]["inventory"]["latest_period"], roc(1)[1])

    def test_a_refusal_or_a_block_page_from_the_ministry_sends_the_engine_to_the_platforms_copy(self):
        for refusal in (403, BLOCK_PAGE, None):
            self.db = Bucket()
            self.L = engine(self.db)
            web = Web(refusal, by_file(orders(), production()))
            out = self.run_with(web)
            self.assertEqual((out["doors"]["export_orders"], out["doors"]["semiconductor"], out["errors"]), ("open-data platform copy",) * 2 + ([],))
            self.assertEqual(len(web.asked), 4)
            eo = self.doc()["export_orders"]
            self.assertEqual(eo["door"], "open-data platform copy")
            self.assertEqual(len(eo["doors_refused"]), 1)
            self.assertTrue(eo["doors_refused"][0].startswith("ministry: "))
            self.assertEqual(eo["yoy_pct"], round((53900 / 52700 - 1) * 100, 2))
            self.assertEqual((eo["yoy_3mma_pct"], eo["read"]), (2.28, "FLAT"))          # the engine's own rule: within three points either way

    def test_a_copy_that_trails_by_months_is_published_and_marked_stale(self):
        web = Web(403, by_file(orders(last_back=5), production(last_back=5)))
        out = self.run_with(web)
        d = self.doc()
        self.assertTrue(out["stale"] and d["stale"])
        self.assertEqual((d["export_orders"]["months_behind"], d["export_orders"]["stale"]), (5, True))
        self.assertEqual((d["semiconductor"]["production"]["months_behind"], d["semiconductor"]["production"]["stale"]), (5, True))
        self.assertIn("STALE: the newest month is 5 months old (%s)" % roc(5)[1], d["headline"])
        self.assertEqual(len(d["export_orders"]["history"]), 40)      # the history the canaries read is there, with its own dates
        self.assertEqual(d["doors"]["stale_after_months"], 3)
        self.assertEqual(self.L.months_behind(roc(3)[1]), 3)
        self.assertFalse(self.L.provenance({"latest_period": roc(3)[1]}, self.L.F_EXPORT_ORDERS)["stale"])
        self.assertIsNone(self.L.months_behind("not a month"))

    def test_when_both_doors_refuse_the_last_good_figures_are_carried_and_say_so(self):
        self.run_with(Web(by_file(orders(), production()), 500))
        good = self.doc()
        out = self.run_with(Web(403, 403))
        d = self.doc()
        self.assertEqual(len(out["errors"]), 2)
        self.assertIn("ministry: HTTP Error 403", d["_errors"][0])
        self.assertIn("open-data platform copy: HTTP Error 403", d["_errors"][0])
        eo = d["export_orders"]
        self.assertEqual((eo["carried"], eo["carried_from"], eo["latest_period"], eo["yoy_pct"]), (True, good["generated_at"], good["export_orders"]["latest_period"], good["export_orders"]["yoy_pct"]))
        self.assertTrue(eo["error_now"])
        self.assertEqual(d["semiconductor"]["production"]["latest_value"], good["semiconductor"]["production"]["latest_value"])
        self.assertTrue(d["semiconductor"]["carried"])
        self.run_with(Web(403, 403))                                   # a second failing run still names the run that made the figures
        self.assertEqual(self.doc()["export_orders"]["carried_from"], good["generated_at"])

    def test_with_nothing_good_to_carry_a_block_is_an_error_and_no_figure_is_made(self):
        self.db.objects["data/taiwan-moea.json"] = json.dumps({"generated_at": "2026-12-06T06:03:00+00:00", "export_orders": {"error": "HTTP Error 403: Forbidden"},
                                                              "semiconductor": {"error": "HTTP Error 403: Forbidden"}}).encode()
        out = self.run_with(Web(403, BLOCK_PAGE))
        d = self.doc()
        self.assertEqual(set(d["export_orders"]), {"error"})
        self.assertEqual(set(d["semiconductor"]), {"error"})
        self.assertNotIn("headline", d)
        self.assertEqual((out["export_orders_yoy"], out["semiconductor_yoy"]), (None, None))
        self.assertIn("a page, not the file", d["_errors"][0])

    def test_a_file_too_short_for_a_year_makes_no_figure_and_a_dry_run_writes_nothing(self):
        web = Web(by_file(orders(n=6), production(n=6)), 500)
        out = self.run_with(web, {"dry_run": True})
        self.assertEqual(self.db.writes, [])
        self.assertTrue(out["dry_run"])
        eo = out["document"]["export_orders"]
        self.assertEqual((eo["error"], eo["n"], eo.get("yoy_pct")), ("insufficient history", 6, None))      # six months cannot give a year-on-year figure
        self.assertEqual(out["document"]["semiconductor"]["production"]["error"], "insufficient history")
        self.assertNotIn("headline", out["document"])
        out = self.run_with(Web(403, by_file(orders(), production())), {"dry_run": True})
        self.assertEqual((self.db.writes, out["errors"]), ([], []))
        self.assertEqual(out["document"]["export_orders"]["door"], "open-data platform copy")


if __name__ == "__main__":
    unittest.main(verbosity=1)
