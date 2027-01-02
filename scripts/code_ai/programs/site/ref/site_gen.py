import html
import json
import os
import re
import shutil
import sys
from datetime import date

E = html.escape


def slug(t):
    return re.sub(r"[^a-z0-9]+", "-", t.lower()).strip("-")


def load(src):
    out, d = [], os.path.join(src, "posts")
    for f in sorted(os.listdir(d)):
        if not f.endswith(".txt"):
            continue
        head, _, text = open(os.path.join(d, f), encoding="utf-8").read().replace("\r\n", "\n").partition("\n\n")
        k = {a.strip().lower(): b.strip() for a, c, b in (x.partition(":") for x in head.split("\n")) if c}
        if k.get("draft", "").lower() == "yes":
            continue
        if not k.get("title"):
            sys.exit("%s: no title" % f)
        try:
            if not re.fullmatch(r"\d{4}-\d\d-\d\d", k.get("date", "")):
                raise ValueError
            date.fromisoformat(k["date"])
        except ValueError:
            sys.exit("%s: wrong date" % f)
        tags = {}
        for t in k.get("tags", "").split(","):
            if slug(t):
                tags.setdefault(slug(t), t.strip())
        out.append({"name": f[:-4], "title": k["title"], "date": k["date"], "tags": tags, "paras": [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()], "words": len(text.split())})
    out.sort(key=lambda p: p["title"])
    out.sort(key=lambda p: p["date"], reverse=True)
    return out


def page(title, body, up=""):
    return '<!doctype html><html><head><meta charset="utf-8"><title>%s</title><link rel="stylesheet" href="%sstyle.css"></head><body>%s</body></html>' % (E(title), up, body)


def links(P, up=""):
    return "<ul>%s</ul>" % "".join('<li><a href="%sposts/%s.html">%s</a></li>' % (up, p["name"], E(p["title"])) for p in P)


def write(path, s):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, "w", encoding="utf-8").write(s)


def main(src, out):
    P = load(src)
    for d in ("posts", "tags", "files"):
        shutil.rmtree(os.path.join(out, d), ignore_errors=True)
    os.makedirs(out, exist_ok=True)
    T = {}
    for i, p in enumerate(P):
        for s, t in p["tags"].items():
            T.setdefault(s, (t, []))[1].append(p)
        b = '<h1>%s</h1><time datetime="%s">%s</time>' % (E(p["title"]), p["date"], p["date"]) + "".join("<p>%s</p>" % E(x) for x in p["paras"])
        b += "".join('<a href="../tags/%s.html">%s</a> ' % (s, E(t)) for s, t in p["tags"].items())
        if i + 1 < len(P):
            b += '<a rel="prev" href="%s.html">older</a>' % P[i + 1]["name"]
        if i:
            b += '<a rel="next" href="%s.html">newer</a>' % P[i - 1]["name"]
        write(os.path.join(out, "posts", p["name"] + ".html"), page(p["title"], b, "../"))
    for s, (t, L) in T.items():
        write(os.path.join(out, "tags", s + ".html"), page(t, "<h1>%s</h1>" % E(t) + links(L, "../"), "../"))
    write(os.path.join(out, "index.html"), page("Posts", "<h1>Posts</h1>" + links(P)))
    write(os.path.join(out, "feed.json"), json.dumps([{"title": p["title"], "date": p["date"], "url": "posts/%s.html" % p["name"], "words": p["words"]} for p in P]))
    if os.path.exists(os.path.join(src, "style.css")):
        shutil.copy(os.path.join(src, "style.css"), os.path.join(out, "style.css"))
    if os.path.isdir(os.path.join(src, "files")):
        shutil.copytree(os.path.join(src, "files"), os.path.join(out, "files"))
    print("%d posts, %d tags" % (len(P), len(T)))


main(sys.argv[1], sys.argv[2])
