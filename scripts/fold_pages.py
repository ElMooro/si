#!/usr/bin/env python3
"""fold_pages.py <site dir> [--parts]: pages folded into another page (config/folded-pages.json).

Runs on the built site right after it is assembled. For each folded page it
  1. puts a small forwarding page at the old address (a ticker in the old address is kept),
  2. points plain links to it at the new place, in every page and shared script,
  3. takes it out of the page lists (side bar, directory, search catalogue); the drawer's list is made without it by
     gen_nav_manifest.py. Where a list lacks the page they moved to, that page takes the place of the first of them.
A second run with --parts, after the other build steps have written their pages, puts on each new page the buttons that open
what its folded pages held (config/folded-parts.json, jh-fold.js).
The page's own file in the repository is never touched, so removing its line from the config brings it back whole."""
import html
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "config" / "folded-pages.json"
PARTS = ROOT / "config" / "folded-parts.json"
NAME = re.compile(r"^[a-z0-9][a-z0-9_-]*(?:/index)?\.html$")
HOME = "/institutional-money.html"
TO = re.compile(r"^/[a-z0-9-]+\.html(?:\?[a-z]+=[a-z0-9-]+)?$")

# scripts that hold lists of pages to open: there a page's address stands alone in quotes, not in a link
LISTS = {"jh-chart-bbgo.js", "jh-chart-tvrail.js", "cmdk.js", "jh-moved-pages.js", "jh-tool-cats.js", "jh-stopped-files.js", "regime-ribbon.js", "ai-alerts-cockpit-kit.js"}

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


def relist(text, pages):
    """"/old.html" standing alone in quotes, in a file of LISTS; a key ("...":) or the start of a longer address stays."""
    names = {"/" + old: new for old, new in pages.items()}
    return re.sub(r"""(["'])(/[a-z0-9_/-]+\.html)(\1)(?!\s*[:+])""", lambda m: m.group(1) + names.get(m.group(2), m.group(2)) + m.group(3), text)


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


def successor(site, pages):
    """The page a folded page went to, with its title, or None when that page is not in the site."""
    seen = {}

    def of(old):
        to = pages[old].split("?")[0]
        if to not in seen:
            path = site / to.lstrip("/")
            seen[to] = (to, title(path)) if path.is_file() else None
        return seen[to]
    return of


def unlist(site, pages, home=HOME):
    """Take the folded pages out of the page lists; where a list lacks the page they moved to, it is added."""
    n = 0
    name = home.lstrip("/")
    into = successor(site, pages)
    side = site / "sidebar.js"
    if side.exists():
        text = side.read_text(encoding="utf-8")
        for old in pages:
            new = into(old)
            if new and new[0] != home and '"%s"' % new[0].lstrip("/") not in text and '"%s"' % old in text:
                text = text.replace('"%s"' % old, '"%s"' % new[0].lstrip("/"), 1)
            text, k = re.subn(r'"%s", |, "%s"(?=\])' % (re.escape(old), re.escape(old)), "", text)
            n += k
        if '"%s"' % name not in text:
            text = text.replace('var CORE=["index.html", ', 'var CORE=["index.html", "%s", ' % name, 1)
        side.write_text(text, encoding="utf-8")
    book = site / "directory.html"
    if book.exists():
        text = book.read_text(encoding="utf-8")
        for old in pages:
            new, row = into(old), r'<a class="it" href="/%s"[^>]*>.*?</a>' % re.escape(old)
            if new and new[0] != home and 'href="%s"' % new[0] not in text:
                name_ = html.escape(html.unescape(new[1]))
                link = '<a class="it" href="%s" data-s="%s %s"><b>%s</b><span>%s</span></a>' % (new[0], new[0].lstrip("/"), name_.lower(), name_, new[0])
                text = re.sub(row, lambda m: link, text, count=1, flags=re.S)
            text, k = re.subn(row, "", text, flags=re.S)
            n += k
        if 'href="%s"' % home not in text:
            text = re.sub(r'(<h2>[^<]*Equity Signals.*?)(<a class="it")', lambda m: m.group(1) + '<a class="it" href="%s" data-s="%s institutional money 13f whales insiders etf flows dark pools"><b>Institutional money</b><span>%s</span></a>' % (home, name, home) + m.group(2), text, count=1, flags=re.S)
        parts = re.split(r'(?=<h2>)', text)
        text = "".join(re.sub(r"<em>\d+</em>", "<em>%d</em>" % p.count('<a class="it"'), p, count=1) if p.startswith("<h2>") else p for p in parts)
        book.write_text(text, encoding="utf-8")
    cat = site / "site-catalog.json"
    if cat.exists():
        doc = json.loads(cat.read_text(encoding="utf-8"))
        if isinstance(doc, list):
            have = {r.get("u") for r in doc if isinstance(r, dict)}
            for r in doc:
                old = str(r.get("u") or "").lstrip("/") if isinstance(r, dict) else ""
                old = old + "index.html" if old.endswith("/") else old
                new = into(old) if old in pages else None
                if new and new[0] != home and new[0] not in have:
                    have.add(new[0])
                    r.update({"u": new[0], "t": html.unescape(new[1])})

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


def parts_of(pages, path=PARTS):
    """{new page: its parts, in the order of folded-pages.json}"""
    book = json.loads(Path(path).read_text(encoding="utf-8"))
    homes = {}
    for old, new in pages.items():
        part = book["parts"].get(old)
        if part:
            page, _, ask = new.partition("?part=")
            if ask != part["id"]:
                raise ValueError("folded-parts.json: %s is not the part %s leads to" % (part["id"], old))
            homes.setdefault(page.lstrip("/"), []).append(dict(part, **{"from": old, "view": True}))
    for home, part in book["more"].items():
        if any(new.split("?")[0] == "/" + home for new in pages.values()):
            homes.setdefault(home, []).append(dict(part, **{"from": home, "view": False}))
    # figures an engine kept that no page showed: a part with a picture of its own and no old address
    for home, part in book.get("new", {}).items():
        homes.setdefault(home, []).append(dict(part, view=True))
    for home, rows in homes.items():
        ids = [r["id"] for r in rows]
        if len(set(ids)) != len(ids):
            raise ValueError("folded-parts.json: two parts of %s share a name" % home)
    return homes


def add_parts(site, pages):
    homes = parts_of(pages)
    for home, rows in homes.items():
        path = site / home
        raw = path.read_bytes().decode("utf-8", errors="surrogateescape")
        if 'id="jh-folds"' in raw:
            continue
        doc = json.dumps({"home": home, "parts": rows}, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
        tag = '<script type="application/json" id="jh-folds">%s</script>\n<script src="/jh-fold.js" defer></script>\n' % doc
        at = raw.lower().rfind("</body>")
        raw = raw[:at] + tag + raw[at:] if at >= 0 else raw + "\n" + tag
        path.write_bytes(raw.encode("utf-8", errors="surrogateescape"))
    return homes


def main(site, step=""):
    site = Path(site)
    pages = folded()
    if step == "--parts":
        homes = add_parts(site, pages)
        print("[fold_pages] %d parts on %d pages" % (sum(len(r) for r in homes.values()), len(homes)))
        return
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
        if path.name in LISTS and path.parent == site:
            new = relist(new, pages)
        if new != text:
            links += 1
            path.write_bytes(new.encode("utf-8", errors="surrogateescape"))
    for old, new in pages.items():
        (site / old).write_text(stub(new, html.escape(title(site / new.split("?")[0].lstrip("/")))), encoding="utf-8")
    print("[fold_pages] %d pages forward, %d list entries removed, links changed in %d files" % (len(pages), listed, links))


if __name__ == "__main__":
    main(*(sys.argv[1:3] or ["_site"]))
