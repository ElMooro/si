"""Read only: does the BIS offer its central bankers' speeches as a download, and how is it laid out. Nothing is written."""
from pathlib import Path
import io
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (research)"}


def get(u, n=None):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=60) as r:
        return r.read(n) if n else r.read(), r.headers.get("Content-Type"), r.headers.get("Content-Length")


with report("ops_15114_bis_speeches_probe") as r:
    for u in ("https://www.bis.org/cbspeeches/download.htm", "https://www.bis.org/cbspeeches/index.htm", "https://www.bis.org/doclist/cbspeeches.rss"):
        try:
            b, ct, cl = get(u)
            t = b.decode("utf-8", "replace")
            r.log("%s: %d bytes %s" % (u, len(b), ct))
            for m in re.finditer(r'href="([^"]+\.(?:zip|csv|xlsx|parquet|json)[^"]*)"', t):
                r.log("   file link %s" % m.group(1))
            txt = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", t))
            for w in ("download", "dataset", "terms", "zip", "speeches since"):
                for m in list(re.finditer(w, txt, re.I))[:2]:
                    r.log("   [%s] %s" % (w, txt[max(0, m.start() - 200): m.start() + 250]))
            if u.endswith(".rss"):
                for m in re.finditer(r"<item[^>]*>.*?</item>", t, re.S):
                    r.log("   item %s" % re.sub(r"\s+", " ", m.group(0))[:400])
                    break
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (u, type(e).__name__, str(e)[:120]))
    for u in ("https://www.bis.org/speeches/speeches.zip", "https://www.bis.org/cbspeeches/speeches.zip"):
        try:
            b, ct, cl = get(u, 4096)
            r.log("%s: first bytes ok %s, length %s, starts %r" % (u, ct, cl, b[:4]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (u, type(e).__name__, str(e)[:120]))
    r.ok("probe done")
