"""Read only: can the IMF's reserves data (IRFCL) give every central bank's gold holdings month by month (a central bank gold book)?
Asks all countries' gold in fine troy ounces, one country's long history, total reserves, and reads the IMF's copyright and use terms."""
from pathlib import Path
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

API = "https://api.imf.org/external/sdmx/2.1/data/IRFCL/"


def get(url, timeout=40, budget=75):
    """reads in pieces and gives up after `budget` seconds in all (15098 hung on a slow answer)"""
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (research)"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        parts = []
        while True:
            c = r.read(65536)
            if not c:
                break
            parts.append(c)
            if time.time() - t0 > budget:
                raise TimeoutError("still reading after %d s, %d bytes" % (budget, sum(map(len, parts))))
        b = b"".join(parts)
    return r.status, b, time.time() - t0


with report("ops_15101_cb_gold_probe") as r:
    for name, path in (("gold ounces, every country, last 2", ".IRFCLDT1_IRFCL56_FTO.M?lastNObservations=2"),
                       ("gold ounces, US whole", "USA.IRFCLDT1_IRFCL56_FTO.M"),
                       ("gold ounces, China whole", "CHN.IRFCLDT1_IRFCL56_FTO.M"),
                       ("gold value USD, every country, latest", ".IRFCLDT1_IRFCL56.M?lastNObservations=1"),
                       ("total reserves old key", "M..RAF_USD?lastNObservations=1"),
                       ("total reserves new key US", "USA.IRFCLDT1_IRFCL65_USD.M?lastNObservations=2")):
        try:
            st, b, dt = get(API + path)
            x = b.decode("utf-8", "replace")
            series = re.findall(r'<(?:\w+:)?Series ([^>]+)>', x)
            obs = re.findall(r'TIME_PERIOD="([^"]+)"[^>]*OBS_VALUE="([^"]+)"', x) or re.findall(r'OBS_VALUE="([^"]+)"[^>]*TIME_PERIOD="([^"]+)"', x)
            r.log("%s: HTTP %s %d bytes %.1f s, series %d, observations %d" % (name, st, len(b), dt, len(series), len(obs)))
            for s in series[:4]:
                r.log("  series %s" % s[:300])
            if obs:
                r.log("  first %s last %s" % (obs[:2], obs[-2:]))
            if not series:
                r.log("  body %s" % x[:500].replace("\n", " "))
            areas = sorted(set(re.findall(r'COUNTRY="([A-Z0-9_]+)"', x)) | set(re.findall(r'REF_AREA="([A-Z0-9_]+)"', x)))
            r.log("  areas %d: %s" % (len(areas), areas[:60]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (name, type(e).__name__, str(e)[:200]))
    for url in ("https://www.imf.org/en/About/copyright-and-terms", "https://data.imf.org/en/Resource-Pages/IMF-Data-Terms-of-Use"):
        try:
            st, b, _ = get(url, 60)
            t = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", re.sub(r"<script.*?</script>|<style.*?</style>", " ", b.decode("utf-8", "replace"), flags=re.S | re.I)))
            r.log("%s HTTP %s %d chars" % (url, st, len(t)))
            for w in ("data", "commercial", "attribution", "redistribut", "free of charge", "permission", "Datasets"):
                for m in list(re.finditer(re.escape(w), t, re.I))[:2]:
                    r.log("  [%s] ...%s..." % (w, t[max(0, m.start() - 200): m.end() + 260]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (url, type(e).__name__, str(e)[:150]))
    r.ok("central bank gold probe read")
