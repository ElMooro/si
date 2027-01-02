"""The newest survey is found by its month, whatever the file is called; an empty page changes nothing."""
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
with patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: None)}):
    spec = importlib.util.spec_from_file_location("dealer_survey", SRC)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
BASE = "/medialibrary/media/markets/survey/"


class T(unittest.TestCase):
    def test_newest_by_month(self):
        names = ["2020/december-2020-survey-of-primary-dealers.pdf", "2026/oct-2026-sme-results.pdf", "2026/dec-2026-sme-questions.pdf", "2026/dec-2026-sme-results.pdf", "2025/march-2025-sme-results.pdf"]
        html = "".join('<a href="%s%s">x</a>' % (BASE, n) for n in names)
        url = m._find_latest_survey_pdf(html)
        self.assertEqual(url, "https://www.newyorkfed.org" + BASE + "2026/dec-2026-sme-results.pdf")
        self.assertEqual(m._extract_fomc_date(url), "2026-12")

    def test_old_page(self):
        html = '<a href="%s2020/december-2020-survey-of-primary-dealers.pdf">' % BASE
        self.assertTrue(m._find_latest_survey_pdf(html).endswith("december-2020-survey-of-primary-dealers.pdf"))
        self.assertIsNone(m._find_latest_survey_pdf("<p>moved</p>"))


if __name__ == "__main__":
    unittest.main()
