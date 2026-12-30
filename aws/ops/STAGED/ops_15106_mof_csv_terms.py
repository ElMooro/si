"""Read only: Japan MOF intervention CSV (head and size) and the site's Notice / copyright page wording."""
from pathlib import Path
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (research)"}
BASE = "https://www.mof.go.jp"


def get(url, n=2000000):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as x:
        return x.status, x.read(n)


with report("ops_15106_mof_csv_terms") as r:
    st, b = get(BASE + "/english/policy/international_policy/reference/feio/foreign_exchange_intervention_operations.csv")
    for enc in ("utf-8", "shift_jis", "cp932"):
        try:
            t = b.decode(enc)
            break
        except Exception:  # noqa: BLE001
            continue
    lines = t.splitlines()
    r.log("csv HTTP %s %d bytes, %d lines (%s)" % (st, len(b), len(lines), enc))
    for ln in lines[:14] + ["..."] + lines[-6:]:
        r.log("  " + ln[:300])
    st, b = get(BASE + "/english/policy/international_policy/reference/feio/index.html")
    t = b.decode("utf-8", "replace")
    for m in re.finditer(r'<a [^>]*href="([^"]+)"[^>]*>\s*([^<]{2,40})\s*</a>', t):
        if re.search(r"notice|copyright|terms|link", m.group(2), re.I):
            r.log("link %s -> %s" % (m.group(2).strip(), m.group(1)))
            u = m.group(1) if m.group(1).startswith("http") else BASE + m.group(1)
            try:
                st2, b2 = get(u, 400000)
                tt = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", re.sub(r"<script.*?</script>", " ", b2.decode("utf-8", "replace"), flags=re.S)))
                for w in ("Public Data License", "Creative Commons", "copyright", "use", "reproduc", "commercial", "source"):
                    for mm in list(re.finditer(re.escape(w), tt, re.I))[:2]:
                        r.log("  [%s] ...%s..." % (w, tt[max(0, mm.start() - 220): mm.end() + 320]))
            except Exception as e:  # noqa: BLE001
                r.log("  %s: %s" % (u, type(e).__name__))
    r.ok("mof csv and terms read")
