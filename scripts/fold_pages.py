#!/usr/bin/env python3
"""fold_pages.py <site dir>: pages folded into another page (config/folded-pages.json).

Runs on the built site right after it is assembled. For each folded page it
  1. puts a small forwarding page at the old address (a ticker in the old address is kept),
  2. points plain links to it at the new place, in every page and shared script,
  3. takes it out of the page lists (side bar, directory, search catalogue); the drawer's list is made without it by
     gen_nav_manifest.py.
The page's own file in the repository is never touched, so removing its line from the config brings it back whole."""
import html
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "config" / "folded-pages.json"
NAME = re.compile(r"^[a-z0-9][a-z0-9-]*(?:/index)?\.html$")
HOME = "/institutional-money.html"
TO = re.compile(r"^/[a-z0-9-]+\.html(?:\?[a-z]+=[a-z0-9-]+)?$")

STUB = """<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Moved to %(label)s · JustHodl.AI</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="2;url=%(to)s">
<link rel="canonical" href="https://justhodl.ai%(canon)s">
<meta name="robots" content="noindex">
<script>(function(){var to="%(to)s",q=new URLSearchParams(location.search),t=q.get("t")||q.get("ticker")||q.get("symbol")||q.get("s")||"";
if(!t&&/^#(?:t=)?[A-Z][A-Z.-]{0,6}$/.test(location.hash))t=location.hash.replace(/^#(?:t=)?/,"");
if(/^[A-Za-z][A-Za-z0-9.-]{0,9}$/.test(t))to+=(to.indexOf("?")<0?"?":"&")+"t="+encodeURIComponent(t.toUpperCase());
location.replace(to);})();</script>
</head><body style="background:#000;color:#cfcfcf;font-family:system-ui,sans-serif;padding:40px">
This page is now part of <a style="color:#f0b429" href="%(to)s">%(label)s</a>.
</body></html>
"""


def folded(path=CONFIG):
    pages = json.loads(Path(path).read_text(encoding="utf-8"))["pages"]
    for old, new in pages.items():
        if not NAME.match(old) or not TO.match(new):
            raise ValueError("folded-pages.json: bad line " + old)
        if new.split("?")[0].lstrip("/") in pages:
            raise ValueError("folded-pages.json: %s leads to a folded page" % old)
    return pages


def title(path):
    m = re.search(r"<title>(.*?)</title>", path.read_text(encoding="utf-8", errors="replace"), re.S)
    t = re.sub(r"\s+", " ", m.group(1)).strip() if m else path.stem
    return re.sub(r"\s*[|·—-]\s*JustHodl.*$", "", t, flags=re.I).strip()


def stub(to, label):
    return STUB % {"to": to, "canon": to.split("?")[0], "label": label}


def relink(text, pages):
    """href="/old.html" (also old.html and /old/, either quote, also escaped inside a script) -> the new place."""
    names = {}
    for old, new in pages.items():
        names["/" + old] = new
        if old.endswith("/index.html"):
            names["/" + old[:-len("index.html")]] = new
        else:
            names[old] = new
    rx = re.compile(r"""(\bhref=\\?["'])(%s)(\\?["'])""" % "|".join(re.escape(n) for n in sorted(names, key=len, reverse=True)))
    text = rx.sub(lambda m: m.group(1) + names[m.group(2)] + m.group(3), text)
    # ["Name", "/old.html"]: the way the chart's own buttons list the page each one opens
    pair = re.compile(r"""(\[(["'])[^"'\[\]\n]+\2, \2)(/[a-z0-9/-]+\.html)(\2\])""")
    return pair.sub(lambda m: m.group(1) + names.get(m.group(3), m.group(3)) + m.group(4), text)


def unlist(site, pages, home=HOME):
    """Take the folded pages out of the page lists; where a list lacks the page they moved to, it is added."""
    n = 0
    name = home.lstrip("/")
    side = site / "sidebar.js"
    if side.exists():
        text = side.read_text(encoding="utf-8")
        for old in pages:
            text, k = re.subn(r'"%s", |, "%s"(?=\])' % (re.escape(old), re.escape(old)), "", text)
            n += k
        if '"%s"' % name not in text:
            text = text.replace('var CORE=["index.html", ', 'var CORE=["index.html", "%s", ' % name, 1)
        side.write_text(text, encoding="utf-8")
    book = site / "directory.html"
    if book.exists():
        text = book.read_text(encoding="utf-8")
        for old in pages:
            text, k = re.subn(r'<a class="it" href="/%s"[^>]*>.*?</a>' % re.escape(old), "", text, flags=re.S)
            n += k
        if 'href="%s"' % home not in text:
            text = re.sub(r'(<h2>[^<]*Equity Signals.*?)(<a class="it")', lambda m: m.group(1) + '<a class="it" href="%s" data-s="%s institutional money 13f whales insiders etf flows dark pools"><b>Institutional money</b><span>%s</span></a>' % (home, name, home) + m.group(2), text, count=1, flags=re.S)
        parts = re.split(r'(?=<h2>)', text)
        text = "".join(re.sub(r"<em>\d+</em>", "<em>%d</em>" % p.count('<a class="it"'), p, count=1) if p.startswith("<h2>") else p for p in parts)
        book.write_text(text, encoding="utf-8")
    cat = site / "site-catalog.json"
    if cat.exists():
        doc = json.loads(cat.read_text(encoding="utf-8"))

        def gone(row):
            ref = row if isinstance(row, str) else (row.get("u") or row.get("href") or "") if isinstance(row, dict) else ""
            ref = str(ref).lstrip("/")
            return ref in pages or (ref.endswith("/") and ref + "index.html" in pages)

        def walk(v):
            nonlocal n
            if isinstance(v, list):
                keep = [walk(x) for x in v if not gone(x)]
                n += len(v) - len(keep)
                return keep
            return {k: walk(x) for k, x in v.items() if k.lstrip("/") not in pages} if isinstance(v, dict) else v
        doc = walk(doc)
        if isinstance(doc, list) and not any(isinstance(r, dict) and r.get("u") == home for r in doc):
            doc.insert(0, {"u": home, "t": "Institutional money · every 13F filer, big names, insiders, stakes, ETF flows, dark pools"})
        cat.write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    return n


def main(site):
    site = Path(site)
    pages = folded()
    for old, new in pages.items():
        target = site / new.split("?")[0].lstrip("/")
        if not (site / old).is_file() or not target.is_file():
            raise SystemExit("fold_pages: %s or %s is not in the site" % (old, new))
    listed = unlist(site, pages)
    links = 0
    for path in sorted(site.rglob("*")):
        if path.suffix not in (".html", ".js") or not path.is_file():
            continue
        raw = path.read_bytes()
        if b".html" not in raw and b"href=" not in raw:
            continue
        text = raw.decode("utf-8", errors="surrogateescape")
        new = relink(text, pages)
        if new != text:
            links += 1
            path.write_bytes(new.encode("utf-8", errors="surrogateescape"))
    for old, new in pages.items():
        (site / old).write_text(stub(new, html.escape(title(site / new.split("?")[0].lstrip("/")))), encoding="utf-8")
    print("[fold_pages] %d pages forward, %d list entries removed, links changed in %d files" % (len(pages), listed, links))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "_site")
