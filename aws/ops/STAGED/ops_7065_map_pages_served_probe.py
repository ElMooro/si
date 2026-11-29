#!/usr/bin/env python3
"""ops 7065 - which copy of each map page the site is serving, and from where (READ-ONLY).

ops 7054 waited 13 minutes each for global-cycle.html and global-recession.html to carry the map scripts' new tag and they
never did.  This op asks the site for each of the twelve pages that carry a map and says, for each: the tags of the map
scripts in the page as served, the response headers that tell where it came from and how old it is, and whether the
repo's own file has the same tag.  It also asks for the two scripts under the repo's tag.
Nothing is deployed, invoked or written.  Re-runnable.
"""
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7065_map_pages_served_probe"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PAGES = ("global-cycle.html", "global-recession.html", "global-flow-desk.html", "capital-inflows.html", "port-cargo.html", "physical-trade.html", "data.html", "geo-risk.html", "bis-crossborder.html",
         "eurodollar.html", "global-macro.html", "dollar-indexes.html")
HEADS = ("age", "cf-cache-status", "cache-control", "last-modified", "etag", "server", "x-served-by", "x-cache", "x-github-request-id", "x-amz-request-id", "x-jh-source", "via")
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def ask(path, bust=True):
    url = BASE + "/" + path + ("?t=%d" % (time.time() * 1000) if bust else "")
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache", "Pragma": "no-cache"})
    with urllib.request.urlopen(req, timeout=40) as resp:
        body = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.headers.items()}, body


def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=1500):
            r.log(clean(text)[:limit])

        r.heading("7065 - the map pages as served, %s (read-only)" % now.isoformat(timespec="minutes"))
        behind = []
        for page in PAGES:
            local = (ROOT / page).read_text(encoding="utf-8")
            want = sorted(set(re.findall(r"/jh-(?:world-map(?:-desks)?|dollar-map)\.js\?v=(\w+)", local)))
            for bust in (True, False):
                try:
                    status, heads, body = ask(page, bust)
                except Exception as exc:                 # noqa: BLE001
                    say("%s (%s): not read: %s" % (page, "with ?t=" if bust else "plain", str(exc)[:120]))
                    continue
                html = body.decode("utf-8", "replace")
                got = sorted(set(re.findall(r"/jh-(?:world-map(?:-desks)?|dollar-map)\.js\?v=(\w+)", html)))
                if got != want and bust:
                    behind.append(page)
                say("%s (%s): %s, %d bytes; map script tags served %s, the repo's %s%s; desk hosts %d; %s" % (
                    page, "with ?t=" if bust else "plain", status, len(body), got, want, "" if got == want else "  <-- BEHIND", html.count("data-jwm-desk="),
                    {k: heads[k] for k in HEADS if k in heads}))
        r.section("The scripts themselves, under the repo's tag")
        tag = re.search(r"/jh-world-map-desks\.js\?v=(\w+)", (ROOT / "data.html").read_text(encoding="utf-8")).group(1)
        for name in ("jh-world-map.js", "jh-world-map-desks.js", "jh-dollar-map.js"):
            local = (ROOT / name).read_bytes()
            t = tag if name != "jh-dollar-map.js" else re.search(r"/jh-dollar-map\.js\?v=(\w+)", (ROOT / "dollar-indexes.html").read_text(encoding="utf-8")).group(1)
            status, heads, body = ask("%s?v=%s" % (name, t), bust=False)
            desks = sorted(set(re.findall(r"DESKS\.(\w+) = ", body.decode("utf-8", "replace"))))
            say("%s?v=%s: %s, %d bytes served, %d in the repo (the site build may rewrite colours, never names); desks named in it %s; has the Positioning layer: %s; %s" % (
                name, t, status, len(body), len(local), desks, b'["cot", "Positioning"]' in body, {k: heads[k] for k in HEADS if k in heads}))
        r.kv(pages=len(PAGES), behind=",".join(behind))
        r.ok("probe complete; nothing was changed") if not behind else r.log("pages behind the repo: %s" % behind)


if __name__ == "__main__":
    main()
