#!/usr/bin/env python3
"""ops 7451 - READ-ONLY: confirm the retired industry-case page is off the live site (commit f8e31930).

Fetches the page, the sidebar, the site menu and why.html from justhodl.ai and reports the status code and
whether each still names industry-case.html. Nothing is changed. Findings are recorded and the run ends green;
it exits 1 only when it cannot run at all.
"""
from pathlib import Path
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7451_industry_case_page_gone"
STAMP = str(int(time.time()))
URLS = ["https://justhodl.ai/industry-case.html?v=" + STAMP,
        "https://justhodl.ai/docs/retired-pages/industry-case.html",
        "https://justhodl.ai/sidebar.js?v=" + STAMP,
        "https://justhodl.ai/nav-manifest.json?v=" + STAMP,
        "https://justhodl.ai/why.html?v=" + STAMP]


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl-ops-check"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, ""


def main():
    from ops_report import report
    try:
        fetch("https://justhodl.ai/")
    except Exception as e:                          # noqa: BLE001
        print("cannot reach the site: %s" % e)
        return 1
    with report(NAME) as r:
        r.heading("7451 - industry-case page gone from the live site (read-only)")
        for url in URLS:
            try:
                code, body = fetch(url)
                r.log("%s -> HTTP %s, names industry-case.html %d times" % (url.split("?")[0], code, body.count("industry-case.html")))
            except Exception as e:              # noqa: BLE001
                r.warn("%s -> %s" % (url.split("?")[0], type(e).__name__))
        r.ok("read-only check finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
