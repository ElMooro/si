"""ops 10755 (watchlist task, read only): BCEAO's newest quarterly statistics bulletin (PDF) read with the pypdf copy already in the
system (justhodl-executive-intel), printing the text around its capacity utilisation table, so a reader can be written for the eight
West African rows only if the figures equal TradingView's; plus one read of the Bank of Russia's enterprise monitoring data. Nothing is written."""
import io
import json
import pathlib
import re
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-executive-intel" / "source"))
from ops_report import report  # noqa: E402
UA = {"User-Agent": "Mozilla/5.0 (JustHodl data reader)"}


def get(u):
    return urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=120).read()


def main():
    import pypdf
    with report("ops_10755_pdf_probe") as r:
        page = get("https://www.bceao.int/fr/publications/bulletin-trimestriel-des-statistiques-septembre-2026").decode("utf-8", "replace")
        links = sorted(set(re.findall(r'href="([^"]*Bulletin[^"]*Trimestriel[^"]*\.pdf)"', page)))
        r.log("links %s" % links[:5])
        u = links[-1] if links[-1].startswith("http") else "https://www.bceao.int" + links[-1]
        raw = get(u)
        pdf = pypdf.PdfReader(io.BytesIO(raw))
        r.log("pdf bytes %d pages %d" % (len(raw), len(pdf.pages)))
        hits = 0
        for i, p in enumerate(pdf.pages):
            t = p.extract_text() or ""
            if re.search(r"utilisation\s+des?\s+capacit", t, re.I):
                hits += 1
                r.log("PAGE %d: %s" % (i, t[:3500].replace("\n", " | ")))
                if hits >= 3:
                    break
        try:
            d = get("https://www.cbr.ru/dataservice/data?y1=2025&y2=2026&publicationId=25&datasetId=58&measureId=118").decode("utf-8", "replace")
            r.log("CBR %s" % d[:2500])
        except Exception as e:  # noqa: BLE001
            r.log("CBR err %r" % e)
        r.ok("done")


if __name__ == "__main__":
    main()
