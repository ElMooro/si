"""Read only: lda.gov (the Senate's lobbying disclosure system, public, no key): how fast it lets an anonymous reader go, how many
filings a large company has a year, whether in-house expenses and outside firms' income both show, and whether bulk files exist."""
from pathlib import Path
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
A = "https://lda.gov/api/v1/"


def get(url):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()[:500]
    except Exception as e:  # noqa: BLE001
        return None, {}, str(e).encode()


with report("ops_15079_lobbying_limits") as r:
    st, h, b = get("https://lda.gov/")
    links = sorted(set(re.findall(r'href="([^"]+)"', b.decode("utf-8", "replace"))))
    r.log("home links: %s" % [l for l in links if not l.startswith("#")][:60])
    for p in ("https://lda.gov/api/", "https://lda.gov/api/redoc/", "https://lda.gov/api/v1/"):
        st, h, b = get(p)
        t = b.decode("utf-8", "replace")
        r.log("%s -> %s %d bytes; throttle words: %s" % (p, st, len(b), re.findall(r"[^.<>]{0,80}(?:throttl|rate limit|requests per|per minute|per hour)[^.<>]{0,80}", t, re.I)[:6]))
    # exxon: both kinds of filing, per year
    for y in (2005, 2015, 2025):
        st, h, b = get(A + "filings/?client_name=exxon&filing_year=%d&page_size=25" % y)
        d = json.loads(b) if st == 200 else {}
        res = d.get("results") or []
        r.log("exxon %d: %s filings; first page: %s" % (y, d.get("count"), [(x.get("filing_type"), (x.get("registrant") or {}).get("name", "")[:28], x.get("income"), x.get("expenses"), (x.get("client") or {}).get("name", "")[:30]) for x in res[:25]]))
        time.sleep(2)
    # ordering + posted filter
    st, h, b = get(A + "filings/?filing_dt_posted_after=2026-12-20&page_size=25&ordering=-dt_posted")
    d = json.loads(b) if st == 200 else {}
    r.log("posted since Dec 20: %s %s, first %s" % (st, d.get("count"), [(x.get("dt_posted"), x.get("filing_type")) for x in (d.get("results") or [])[:3]]))
    st, h, b = get(A + "filings/?filing_year=2025&filing_type=Q3&page_size=25")
    d = json.loads(b) if st == 200 else {}
    r.log("2025 Q3 reports only: %s" % d.get("count"))
    st, h, b = get(A + "filings/?filing_year=2025&filing_type=Q3&page_size=25&income_gte=1&page=2")
    r.log("filter income_gte: %s %s" % (st, (json.loads(b).get("count") if st == 200 else b[:200])))
    # burst: how many before a refusal
    t0 = time.time()
    codes = []
    for i in range(40):
        st, h, b = get(A + "filings/?filing_year=2025&filing_type=Q3&page_size=25&page=%d" % (i + 3))
        codes.append(st)
        if st != 200:
            r.log("refused at request %d after %.1f s: %s headers %s body %s" % (i + 1, time.time() - t0, st, {k: v for k, v in h.items() if k.lower() in ("retry-after", "x-ratelimit-limit", "x-ratelimit-remaining")}, b[:200]))
            break
    r.log("burst: %d requests in %.1f s, codes %s" % (len(codes), time.time() - t0, sorted(set(codes), key=str)))
    r.ok("limits read")
    if False:
        sys.exit(1)
