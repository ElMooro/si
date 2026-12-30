"""Read only: Japan's Ministry of Finance publishes every foreign exchange intervention since 1991. Where are the files, what layout,
and the site's terms of use (Japanese government sites mostly use the Public Data License, like CC BY 4.0)."""
from pathlib import Path
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (research)"}
BASE = "https://www.mof.go.jp"


def get(url, n=600000):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as x:
        return x.status, x.read(n)


with report("ops_15105_mof_intervention_probe") as r:
    for url in (BASE + "/english/policy/international_policy/reference/feio/index.html", BASE + "/english/policy/international_policy/reference/feio/index.htm",
                BASE + "/policy/international_policy/reference/feio/index.html", BASE + "/english/aboutus/website/copyright.html", BASE + "/english/website/copyright.html",
                BASE + "/aboutus/website/copyright.html"):
        try:
            st, b = get(url)
            t = b.decode("utf-8", "replace")
            links = sorted(set(re.findall(r'href="([^"]+\.(?:csv|xls|xlsx|pdf|zip|html?))"', t, re.I)))
            r.log("%s HTTP %s %d bytes; links with data: %s" % (url, st, len(b), [l for l in links if re.search(r"csv|xls|data|feio", l, re.I)][:40]))
            tt = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", t))
            for w in ("Public Data License", "Creative Commons", "CC BY", "copyright", "terms of use", "reprint", "freely"):
                for m in list(re.finditer(re.escape(w), tt, re.I))[:1]:
                    r.log("  [%s] ...%s..." % (w, tt[max(0, m.start() - 200): m.end() + 300]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (url, type(e).__name__, str(e)[:150]))
    r.ok("mof probe read")
