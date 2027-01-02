"""Read only: can USDA NASS's keyless bulk files (Quick Stats datasets) give weekly crop progress and condition (corn, soybeans,
wheat good/excellent, planted, harvested) since the 1980s? Lists the datasets page, the size of the crops file, and its terms page."""
from pathlib import Path
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (research)"}

with report("ops_15104_nass_probe") as r:
    for url in ("https://www.nass.usda.gov/datasets/", "https://www.nass.usda.gov/Quick_Stats/", "https://quickstats.nass.usda.gov/api"):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as x:
                b = x.read(400000).decode("utf-8", "replace")
            files = sorted(set(re.findall(r'href="([^"]*qs\.[a-z_]+_\d{8}\.txt\.gz)"', b)))
            r.log("%s HTTP %s, files %s" % (url, x.status, files[:20]))
            t = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", b))
            for w in ("public domain", "copyright", "terms", "API key", "bulk"):
                for m in list(re.finditer(re.escape(w), t, re.I))[:1]:
                    r.log("  [%s] ...%s..." % (w, t[max(0, m.start() - 160): m.end() + 200]))
            for f in files:
                if "crops" in f:
                    u = f if f.startswith("http") else "https://www.nass.usda.gov" + (f if f.startswith("/") else "/datasets/" + f)
                    req = urllib.request.Request(u, headers=UA, method="HEAD")
                    with urllib.request.urlopen(req, timeout=40) as h:
                        r.log("  crops file %s: %s bytes, %s" % (u, h.headers.get("Content-Length"), h.headers.get("Last-Modified")))
                    req = urllib.request.Request(u, headers=dict(UA, Range="bytes=0-200000"))
                    import gzip, zlib
                    with urllib.request.urlopen(req, timeout=40) as h:
                        part = h.read()
                    d = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(part)
                    lines = d.decode("utf-8", "replace").split("\n")
                    r.log("  header: %s" % lines[0][:900])
                    r.log("  row: %s" % lines[1][:600])
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (url, type(e).__name__, str(e)[:150]))
    r.ok("nass probe read")
