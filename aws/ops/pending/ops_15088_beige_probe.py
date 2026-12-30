"""Read only: the Minneapolis Fed Beige Book archive's page shape (where the report text sits), which months exist in 1970, 1985, 2008
and 2026, and which district codes answer."""
from pathlib import Path
import re
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)"}
BASE = "https://www.minneapolisfed.org/beige-book-reports/%d/%d-%02d-%s"


def status(url):
    try:
        req = urllib.request.Request(url, headers=UA)
        with urllib.request.urlopen(req, timeout=40) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, b""


with report("ops_15088_beige_probe") as r:
    st, b = status(BASE % (1985, 1985, 1, "ny"))
    t = b.decode("utf-8", "replace")
    r.log("page %s bytes %d; tags: main %d, article %d, id=main %d" % (st, len(b), t.count("<main"), t.count("<article"), t.count('id="main"')))
    for m in re.finditer(r"<(main|article|section|div)[^>]*(class|id)=\"([^\"]*)\"", t):
        if re.search(r"content|body|rich|text|article|main|report", m.group(3), re.I):
            r.log("  container <%s %s=%s> at %d" % (m.group(1), m.group(2), m.group(3)[:80], m.start()))
    i = t.find("<p")
    r.log("first <p at %d: %s" % (i, re.sub(r"\s+", " ", t[i:i + 700])))
    ps = re.findall(r"<p[^>]*>(.*?)</p>", t, re.S)
    r.log("%d <p> blocks; lengths %s" % (len(ps), [len(re.sub(r"<[^>]+>", "", p)) for p in ps][:40]))
    h = re.findall(r"<h[1-4][^>]*>(.*?)</h[1-4]>", t, re.S)
    r.log("headings %s" % [re.sub(r"<[^>]+>|\s+", " ", x).strip()[:60] for x in h][:20])
    found = {}
    jobs = [(y, m) for y in (1970, 1985, 2008, 2025, 2026) for m in range(1, 13)]
    with ThreadPoolExecutor(4) as ex:
        for (y, m), (s, _) in zip(jobs, ex.map(lambda ym: status(BASE % (ym[0], ym[0], ym[1], "su")), jobs)):
            if s == 200:
                found.setdefault(y, []).append(m)
    r.log("summary months found %s" % found)
    codes = ["bo", "ny", "ph", "cl", "ri", "at", "ch", "sl", "mi", "kc", "da", "sf", "su", "nat"]
    for y, m in ((1970, (found.get(1970) or [5])[0]), (2025, (found.get(2025) or [10])[-1])):
        res = {c: status(BASE % (y, y, m, c))[0] for c in codes}
        r.log("%d-%02d codes %s" % (y, m, res))
    st, b = status("https://www.federalreserve.gov/monetarypolicy/beigebook202611-new-york.htm")
    t = b.decode("utf-8", "replace")
    ps = re.findall(r"<p[^>]*>(.*?)</p>", t, re.S)
    r.log("fed board 2026-11 new york %s, %d <p>, lengths %s" % (st, len(ps), [len(re.sub(r"<[^>]+>", "", p)) for p in ps][:30]))
    if not found:
        sys.exit(1)
