"""Read only: can the Senate's lobbying disclosure API (lda.senate.gov, public, no key) and the House Clerk's bulk lobbying files give
lobbying spend by S&P 500 company each quarter? Status, counts, rate headers and field names only."""
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def get(url, n=4000):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl research (personal use)", "Accept": "application/json"})
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            body = resp.read()
            return resp.status, {k.lower(): v for k, v in resp.headers.items() if "rate" in k.lower() or k.lower() in ("content-type", "content-length", "retry-after")}, body, time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items() if "rate" in k.lower() or k.lower() in ("retry-after",)}, e.read()[:n], time.time() - t0
    except Exception as e:  # noqa: BLE001
        return None, {}, str(e).encode(), time.time() - t0


with report("ops_15078_lobbying_probe_lda_gov") as r:
    A = "https://lda.gov/api/v1/"
    for u in (A + "filings/?client_name=exxon%20mobil&filing_year=2025&page_size=25",
              A + "filings/?filing_year=2025&filing_period=third_quarter&page_size=25",
              A + "filings/?filing_year=2025&filing_period=third_quarter&page_size=100",
              A + "filings/?filing_year=1999&page_size=1",
              A + "clients/?client_name=exxon&page_size=5",
              A + "constants/filing/filingtypes/"):
        st, h, b, dt = get(u)
        r.log("%s -> %s in %.1fs %s" % (u.replace(A, ""), st, dt, h))
        try:
            d = json.loads(b)
        except Exception:  # noqa: BLE001
            r.log("  body %s" % b[:200])
            continue
        if isinstance(d, dict) and "results" in d:
            res = d["results"]
            r.log("  count %s, results %d, next %s" % (d.get("count"), len(res), bool(d.get("next"))))
            if res:
                x = res[0]
                r.log("  fields %s" % sorted(x.keys()))
                r.log("  sample: type %s period %s year %s income %s expenses %s client %s registrant %s" % (x.get("filing_type"), x.get("filing_period"), x.get("filing_year"),
                      x.get("income"), x.get("expenses"), (x.get("client") or {}).get("name"), (x.get("registrant") or {}).get("name")))
                if "client_name=exxon" in u:
                    for y in res[:25]:
                        r.log("   %s %s %s inc %s exp %s reg %s" % (y.get("filing_year"), y.get("filing_period"), y.get("filing_type"), y.get("income"), y.get("expenses"), (y.get("registrant") or {}).get("name")))
        else:
            r.log("  %s" % json.dumps(d)[:600])
        time.sleep(4)
    for u in ("https://disclosurespreview.house.gov/ld/ldxmlrelease/2025/3Q/",
              "https://disclosurespreview.house.gov/?index=%22lobbying-disclosures%22",
              "https://lda.gov/", "https://www.senate.gov/legislative/Public_Disclosure/LDA_reports.htm"):
        st, h, b, dt = get(u, 600)
        r.log("%s -> %s %s %s" % (u, st, h, b[:300]))
    import socket
    for host in ("lda.senate.gov", "lda.gov", "www.lda.gov"):
        try:
            r.log("dns %s -> %s" % (host, socket.gethostbyname(host)))
        except Exception as e:  # noqa: BLE001
            r.log("dns %s -> %s" % (host, e))
    r.ok("probe done")
    if False:
        sys.exit(1)
