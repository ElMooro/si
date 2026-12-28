def ln(ip="1.1.1.1", t="28/Dec/2026:13:55:36 +0000", p="/", s=200, b="10", tail=' "-" "Mozilla/5.0"', m="GET"):
    return '%s - - [%s] "%s %s HTTP/1.1" %s %s%s\n' % (ip, t, m, p, s, b, tail)


A = ln(p="/shop?id=3") + ln(ip="2.2.2.2", p="/shop", s=404, b="-") + ln(p="/a", s=500, tail="") + "nonsense\n\n" + ln(p="/", t="28/Dec/2026:15:01:00 +0100", s=301)


@shown()
def one_file():
    eq(js(run("logs.js", "x.log", files={"x.log": A})), {"requests": 4, "bytes": 30, "visitors": 2, "bad_lines": 1, "status": {"2xx": 1, "3xx": 1, "4xx": 1, "5xx": 1},
       "paths": [{"path": "/shop", "hits": 2, "errors": 1}, {"path": "/", "hits": 1, "errors": 0}, {"path": "/a", "hits": 1, "errors": 1}], "busiest_hour": "2026-12-28T13", "slowdown": "2026-12-28T14"}, "the report")


@shown()
def stdin_and_missing():
    eq(js(run("logs.js", "-", stdin=A))["requests"], 4, "requests read from stdin")
    ok(run("logs.js", "none.log").code == 2, "a file that can't be opened should give exit code 2")


@hidden()
def empty_and_two_files():
    eq(js(run("logs.js", "x.log", files={"x.log": ""})), {"requests": 0, "bytes": 0, "visitors": 0, "bad_lines": 0, "status": {}, "paths": [], "busiest_hour": None, "slowdown": None}, "an empty file")
    d = js(run("logs.js", "x.log", "y.log", files={"x.log": A, "y.log": ln(ip="::1", m="POST", t="01/Jan/2027:00:10:00 -0230")}))
    eq([d["requests"], d["visitors"]], [5, 3], "requests and visitors of two files")


@hidden()
def hours_and_ties():
    t = "".join(ln(p="/p%02d" % (i % 12), t="31/Dec/2026:%02d:00:00 -0200" % h) for h, n in ((20, 4), (21, 4), (23, 2), (22, 3)) for i in range(n))
    d = js(run("logs.js", "x.log", files={"x.log": t + ln(t="01/Jan/2027:03:00:00 +0000") }))
    eq([d["busiest_hour"], d["slowdown"]], ["2026-12-31T22", None], "busiest hour and slowdown")
    many = "".join(ln(p="/p%02d" % (i % 12)) for i in range(24))
    eq([x["path"] for x in js(run("logs.js", "x.log", files={"x.log": many}))["paths"]], ["/p%02d" % i for i in range(10)], "ten paths in a tie")


@hidden()
def many_lines():
    d = js(run("logs.js", "x.log", files={"x.log": "".join(ln(ip="10.0.%d.%d" % (i % 7, i % 200), p="/q/%d?x=%d" % (i % 30, i)) for i in range(200000))}))
    eq([d["requests"], d["visitors"], d["paths"][0]["hits"]], [200000, 1400, 6667], "a file of 200,000 lines")
