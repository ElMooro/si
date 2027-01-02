#!/usr/bin/env python3
"""ops 7952 - read only: which element runs off the side on fund-filings.html and private-markets.html at 1440 px?
Lists the outermost elements whose right edge passes the window, with their tag, id, class, width and parent chain,
and whether the page's own CSS (.ff-two min-width fix) is in the served HTML. Ends green."""
from pathlib import Path
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://justhodl.ai"


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
LOOK = r"""() => {
  const W = document.documentElement.clientWidth, out = [];
  const name = e => e.tagName.toLowerCase() + (e.id ? '#' + e.id : '') + (e.className && typeof e.className === 'string' ? '.' + e.className.trim().split(/\s+/).slice(0, 3).join('.') : '');
  for (const e of document.querySelectorAll('body *')) {
    const b = e.getBoundingClientRect();
    if (b.width === 0 || b.right <= W + 2) continue;
    const p = e.parentElement, pb = p && p.getBoundingClientRect();
    if (p && pb.right > W + 2) continue;
    const chain = []; let q = e; for (let k = 0; k < 6 && q; k++) { chain.push(name(q)); q = q.parentElement; }
    const cs = getComputedStyle(e);
    out.push({el: name(e), left: Math.round(b.left), right: Math.round(b.right), width: Math.round(b.width), pos: cs.position,
              display: cs.display, minw: cs.minWidth, chain: chain.join(' < '), text: (e.innerText || '').slice(0, 80)});
    if (out.length > 25) break;
  }
  return {W, sw: document.documentElement.scrollWidth, out};
}"""


def main():
    A = load("ops_6846")
    with report("ops_7952_sec_pages_wide_diag") as r:
        r.heading("ops 7952 - what runs off the side")
        for pg in ("fund-filings.html", "private-markets.html"):
            html = urllib.request.urlopen(urllib.request.Request("%s/%s?t=%d" % (BASE, pg, time.time()), headers={"User-Agent": UA}), timeout=30).read().decode("utf-8", "replace")
            r.log("%s served: min-width fix present %s" % (pg, ".ff-two>*" in html))
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for pg in ("fund-filings.html", "private-markets.html", "insider-desk.html"):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(12000)
                x = page.evaluate(LOOK)
                r.section(pg)
                r.log("client %s scroll %s" % (x["W"], x["sw"]))
                for o in x["out"]:
                    r.log(json.dumps(o)[:600])
                ctx.close()
            browser.close()
    sys.exit(0)


if __name__ == "__main__":
    main()
