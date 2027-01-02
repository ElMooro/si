#!/usr/bin/env python3
"""ops 7548 - read only: can the official Senate Lobbying Disclosure (LDA) API replace the expired Quiver lobbying feed?

justhodl-lobbying-intel has served a Quiver cache 183 days old (Quiver key 401).  This probe asks the official LDA REST API
anonymously for a few filings, records the shape, paging and rate headers, and how client names look (for ticker matching).
Nothing is written to S3 or changed.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7548_lobbying_official_probe"
UA = "JustHodl research (personal, non-commercial) python-urllib"


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=40) as resp:
        return resp.status, dict(resp.headers), json.loads(resp.read().decode("utf-8", "replace"))


def main():
    from ops_report import report
    out = {}
    with report(NAME) as r:
        r.heading("ops 7548 - official lobbying source probe (read only)")
        for host in ("https://lda.senate.gov", "https://lda.gov"):
            r.section(host)
            for path in ("/api/v1/filings/?filing_year=2026&filing_period=third_quarter&page_size=3",
                         "/api/v1/filings/?filing_dt_posted_after=2026-11-01&page_size=3&ordering=-dt_posted"):
                try:
                    st, hd, d = get(host + path)
                    keep = {k: v for k, v in hd.items() if k.lower().startswith(("x-rate", "ratelimit", "retry", "content-type", "location"))}
                    r.log("%s -> %s, count %s, next %s, headers %s" % (path, st, d.get("count"), bool(d.get("next")), keep))
                    res = d.get("results") or []
                    if res:
                        f = res[0]
                        r.log("  filing keys %s" % sorted(f.keys()))
                        r.log("  client %s" % json.dumps(f.get("client"))[:400])
                        r.log("  registrant %s" % json.dumps((f.get("registrant") or {}).get("name")))
                        r.log("  income %s expenses %s period %s posted %s" % (f.get("income"), f.get("expenses"), f.get("filing_period"), f.get("dt_posted")))
                        acts = f.get("lobbying_activities") or []
                        if acts:
                            r.log("  activity keys %s" % sorted(acts[0].keys()))
                            r.log("  activity %s" % json.dumps({k: acts[0].get(k) for k in ("general_issue_code", "general_issue_code_display", "description")})[:500])
                        out.setdefault(host, []).append({"path": path, "status": st, "count": d.get("count"), "sample": f})
                    r.ok("%s answers" % host)
                except Exception as e:  # noqa: BLE001
                    r.log("%s -> %s" % (path, str(e)[:300]))
                time.sleep(4)
        (ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + ".json")).write_text(json.dumps(out, indent=1, default=str)[:400000])


if __name__ == "__main__":
    main()
