def md(src, want):
    o = run("md.js", stdin=src)
    ok(o.code == 0, "it stopped: " + o.err[-300:])
    parts = re.split(r"(<pre>.*?</pre>)", o.out.strip(), flags=re.S)
    got = "".join(p if p.startswith("<pre>") else re.sub(r"\s*(</?(?:p|h\d|ul|ol|li|blockquote|hr)\b[^>]*>)\s*", r"\1", p).strip() for p in parts).replace("<hr/>", "<hr>").replace("<hr />", "<hr>")
    got = re.sub(r"\n(</code></pre>)", r"\1", got)
    ok(got == want, "for\n%s\nit should print\n%s\nit printed\n%s" % (src[:300], want[:300], got[:300]))


@shown()
def basics():
    md("# Hello *you*\n\nOne\ntwo **three** `a*b*c`.\n\nNext [site](https://a.example/?a=1&b=2)\n", '<h1>Hello <em>you</em></h1><p>One two <strong>three</strong> <code>a*b*c</code>.</p><p>Next <a href="https://a.example/?a=1&amp;b=2">site</a></p>')


@shown()
def lists():
    md("- a\n  - b\n  - c\n- d\n\n1. x\n2. y\n", "<ul><li>a<ul><li>b</li><li>c</li></ul></li><li>d</li></ul><ol><li>x</li><li>y</li></ol>")


@shown()
def code_block():
    md("```js\nif (a < b) {\n  *x*\n\n}\n```\n---\n", '<pre><code class="language-js">if (a &lt; b) {\n  *x*\n\n}</code></pre><hr>')


@hidden()
def nested_marks():
    md("**bold and *both***, **[a](b)** & `<i>`\n", '<p><strong>bold and <em>both</em></strong>, <strong><a href="b">a</a></strong> &amp; <code>&lt;i&gt;</code></p>')
    md("2 * 3 * 4 and a_b\n", "<p>2 * 3 * 4 and a_b</p>")


@hidden()
def quotes():
    md("> # T\n> - a\n> - b\n>\n> text\n> more\n\nafter\n", "<blockquote><h1>T</h1><ul><li>a</li><li>b</li></ul><p>text more</p></blockquote><p>after</p>")


@hidden()
def deep_lists():
    md("- a\n  1. b\n     \n  2. c\n- d\n  - e\n    - f\n- g **h**\n", "<ul><li>a<ol><li>b</li><li>c</li></ol></li><li>d<ul><li>e<ul><li>f</li></ul></li></ul></li><li>g <strong>h</strong></li></ul>")


@hidden()
def safe():
    md("[x](JavaScript:alert(1)) <script>\n", "<p>x &lt;script&gt;</p>")
    md('[q](a"b)\n', '<p><a href="a&quot;b">q</a></p>')
    md("####### no\n\n#no\n\n###### six\n", "<p>####### no</p><p>#no</p><h6>six</h6>")
