import html
P = {"s/posts/one.txt": "title: One & <only>\ndate: 2026-01-05\ntags: Big News!, x\n\nFirst part\nstill first.\n\nSecond \"part\" <b>.\n", "s/posts/two.txt": "title: Two\ndate: 2026-02-01\ntags: big news\n\nHi there\n",
     "s/posts/three.txt": "title: Alpha\ndate: 2026-02-01\n\nx\n", "s/posts/no.txt": "title: Hidden\ndate: 2026-03-01\ntags: secret\ndraft: yes\n\nno\n", "s/style.css": "p{}", "s/files/a/b.txt": "data"}


def gen(files, at=None):
    d = at or folder(files)
    return d, run("site_gen.py", "s", "out", at=d)


def get(d, n):
    p = os.path.join(d, "out", n)
    ok(os.path.exists(p), "there should be a file out/" + n)
    return open(p, encoding="utf-8").read()


def posts(s):
    return re.findall(r"""href=["']?(?:\.\./)?posts/([\w-]+)\.html""", s)


@shown()
def pages():
    d, o = gen(P)
    ok(o.code == 0, "it stopped with code %d: %s" % (o.code, o.err[-300:]))
    ok("3 posts, 2 tags" in o.out, "it should print '3 posts, 2 tags', it printed %r" % o.out[-100:])
    s = get(d, "posts/one.html")
    ok(re.search(r"<h1[^>]*>\s*One &amp; &lt;only&gt;\s*</h1>", s), "the <h1> of one.html should show the title One & <only>, written safely")
    ok(len(re.findall(r"<p[\s>]", s)) >= 2 and re.search(r"<p[^>]*>\s*First part\s+still first\.\s*</p>", s), "one.html should have one <p> per paragraph")
    ok('datetime="2026-01-05"' in s and "../tags/big-news.html" in s, "one.html should have its <time> and link ../tags/big-news.html")
    eq(posts(get(d, "index.html")), ["three", "two", "one"], "the posts on the index")


@shown()
def feed_and_copies():
    d, _ = gen(P)
    eq(json.loads(get(d, "feed.json")), [{"title": "Alpha", "date": "2026-02-01", "url": "posts/three.html", "words": 1}, {"title": "Two", "date": "2026-02-01", "url": "posts/two.html", "words": 2}, {"title": "One & <only>", "date": "2026-01-05", "url": "posts/one.html", "words": 7}], "feed.json")
    ok(get(d, "files/a/b.txt") == "data" and get(d, "style.css") == "p{}", "files and style.css should be copied")


@shown()
def wrong_post():
    d, o = gen({"s/posts/good.txt": "title: A\ndate: 2026-01-01\n\nx", "s/posts/broken.txt": "title: B\ndate: 2026-02-30\n\nx"})
    ok(o.code == 1 and "broken" in o.err, "a wrong date should give exit code 1 and name the file; code %d, message %r" % (o.code, o.err[-200:]))
    ok(not os.path.exists(os.path.join(d, "out", "index.html")), "nothing should be written when a post is wrong")


@hidden()
def neighbours():
    d, _ = gen(P)
    s = get(d, "posts/two.html")
    links = {}
    for t in re.findall(r"<(?:a|link)\b[^>]*>", s):
        r, h = re.search(r"""rel=["']?(prev|next)""", t), re.search(r"""href=["']?(?:\.\./posts/)?([\w-]+)\.html""", t)
        if r and h:
            links[r.group(1)] = h.group(1)
    eq([links.get("prev"), links.get("next")], ["one", "three"], "older and newer post of two.html")
    ok(not re.search(r"""rel=["']?prev""", get(d, "posts/one.html")), "the oldest post has no older one")


@hidden()
def tags_and_drafts():
    d, _ = gen(P)
    eq(posts(get(d, "tags/big-news.html")), ["two", "one"], "posts on tags/big-news.html")
    alle = "".join(open(os.path.join(a, f), encoding="utf-8").read() for a, _, F in os.walk(os.path.join(d, "out")) for f in F)
    ok("Hidden" not in alle and not os.path.exists(os.path.join(d, "out/tags/secret.html")), "a draft should appear nowhere")
    ok("<b>" not in get(d, "posts/one.html").split("<body")[-1], "text with < should be written safely")


@hidden()
def second_run():
    d, _ = gen(P)
    os.remove(os.path.join(d, "s/posts/one.txt"))
    _, o = gen(None, d)
    ok(o.code == 0 and not os.path.exists(os.path.join(d, "out/posts/one.html")) and not os.path.exists(os.path.join(d, "out/tags/x.html")), "pages of posts and tags that are gone should be removed at the second run")
    _, o = gen({"s/posts/a.txt": "date: 2026-01-01\n\nx"})
    ok(o.code == 1 and "a.txt" in o.err, "a post without title should give exit code 1 and name a.txt")
