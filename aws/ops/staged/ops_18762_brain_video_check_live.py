"""ops 18762 - the accuracy check of written-out videos, live: a made-up video gets marks for doubtful places, its words stay as they
were, the notes tell the AI which sentences to leave out, the live page shows the marks at desk and phone width; then it is taken out again. No YouTube address is opened, no note of the
owner's is read, printed or pictured; the only thing written is the made-up video, and it is removed at the end whatever happens."""
from pathlib import Path
import http.client
import json
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import door_browser as door  # noqa: E402
import jh_pass  # noqa: E402
import own_check  # noqa: E402
from ops_report import report  # noqa: E402

P = "https://justhodl-data-proxy.raafouis.workers.dev"
ID = "zzTESTzz_02"
STUB = "window.JustHodlAuth={init:async()=>{},getUser:()=>({id:'check'}),getAccessToken:async()=>'check',onChange(){},openSignIn(){}};"


def stranger(path):
    c = http.client.HTTPSConnection(P.split("//")[1], timeout=30)
    c.request("GET", path, headers={"User-Agent": "Mozilla/5.0", **own_check.headers(P + path)})
    return c.getresponse().status


def ask(path, tok="", method="GET", body=None):
    url = P + path
    h = dict(jh_pass.headers(url) or {})
    h.update({"User-Agent": "Mozilla/5.0 JustHodl-check"}, **({"X-JH-Service-Token": tok} if tok else {}), **({"Content-Type": "application/json"} if body is not None else {}))
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h, method=method, data=None if body is None else json.dumps(body).encode()), timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def main():
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + tok)
    bad = []
    with report("ops_18762_brain_video_check_live") as rep:
        def check(name, ok, x=""):
            rep.log("%s %s %s" % ("PASS" if ok else "FAIL", name, x))
            if not ok:
                bad.append(name)
        R = "/owner-api/brain-videos"
        for path in (R, "/userstore/brain-videos"):
            s, _ = ask(path)
            check("nobody without his sign-in: " + path, s in (401, 403), s)
        s = stranger(R)
        check("a stranger gets nothing", s in (401, 403, 404), s)
        s, b = ask(R, tok)
        first = json.loads(b) if s == 200 else {}
        check("the service reads the list", s == 200 and "videos" in first, "%s, %s videos, %s waiting" % (s, len(first.get("videos", [])), len(first.get("queue", []))))
        if s != 200:
            sys.exit(1)
        segs = [[i * 3000, 3000, "this is a made up line of a check and it says nothing about any market number %d" % i] for i in range(900)]
        try:
            v = {"save": {"id": ID, "title": "A check of the video box", "channel": "JustHodl check", "published": "2026-12-27", "seconds": 2700, "lang": "en", "auto": True, "how": "captions", "segs": segs}}
            s, b = ask(R, tok, "PUT", v)
            d = json.loads(b)
            check("a long video is saved", s == 200 and not d.get("already") and d["video"]["parts"] >= 2, "%s, %s words, %s notes" % (s, d.get("video", {}).get("words"), d.get("video", {}).get("parts")))
            L = d["lines"][3][1]
            said = L[:L.index(" of a check")][-7:]
            doubt = {"line": 3, "from": L.index(said), "to": L.index(said) + len(said), "at": d["lines"][3][0], "said": said, "maybe": "forty billion", "kind": "number", "why": "heard differently", "sure": 2, "passage": L[:300]}
            s, b = ask(R, tok, "PUT", {"check": {"id": ID, "second": "a check", "agree": 0.984, "compared": 9000, "doubts": [doubt, {**doubt, "said": "not there"}], "cover": {"share": 0.9, "gaps": [{"from": 60000, "to": 180000, "heard": 80}], "twice": []}}})
            k = json.loads(b)
            check("a check is taken, and only a place that is in the text", s == 200 and k["check"]["level"] == 2 and len(k["doubts"]) == 1, s)
            s, b = ask(R + "?id=" + ID, tok)
            check("not a letter of the text changed", json.loads(b)["lines"] == d["lines"], s)
            s, b = ask("/brain?sync=1&t=2", tok)
            ns = json.loads(b).get("notes", [])
            mine = [n for n in ns if n.get("kind") == "video" and n.get("video") == ID]
            check("the AI's reader is told which sentence to leave out, letter by letter", sum(len(n["doubt"]) for n in mine) >= 1 and all(p in n["text"] for n in mine for p in n["doubt"]) and all(n["compared"] is True and n["words_from"] for n in mine), "%d notes" % len(mine))
            check("his own notes are all still there", sum(1 for n in ns if n.get("kind") != "video") > 5000)
            real = [n for n in ns if n.get("kind") == "video" and n.get("video") != ID]
            rep.log("other video notes: %d, checked %d, compared with the sound %d, places marked %d" % (len(real), sum("doubt" in n for n in real), sum(bool(n.get("compared")) for n in real), sum(len(n.get("doubts") or []) for n in real)))
            del ns, real
            for a in (["-m", "pip", "install", "-q", "playwright"], ["-m", "playwright", "install", "--with-deps", "chromium"]):
                subprocess.run([sys.executable, *a], check=True, stdout=subprocess.DEVNULL)
            from playwright.sync_api import sync_playwright
            with sync_playwright() as p:
                br = p.chromium.launch()
                for w, hh, name in ((1280, 900, "desk"), (390, 844, "phone")):
                    c = br.new_context(viewport={"width": w, "height": hh}, permissions=["clipboard-read", "clipboard-write"])
                    c.add_cookies([door.cookie(), {**door.cookie(), "name": "__Secure-jh_app", "value": door.APP}])
                    c.route("**/*", door.as_the_app())
                    c.route("**/auth.js*", lambda r: r.fulfill(status=200, content_type="text/javascript", body=STUB))

                    def videos(r):
                        q = r.request
                        if q.method == "OPTIONS":
                            return r.fulfill(status=204, headers={"access-control-allow-origin": "*", "access-control-allow-headers": "*", "access-control-allow-methods": "*"})
                        s1, b1 = ask(R + ("?" + q.url.split("?", 1)[1] if "?" in q.url else ""), tok, q.method, json.loads(q.post_data) if q.post_data else None)
                        r.fulfill(status=s1, content_type="application/json", headers={"access-control-allow-origin": "*"}, body=b1)
                    c.route("**/owner-api/brain-videos*", videos)
                    c.route(lambda u: "/brain?" in u, lambda r: r.fulfill(status=200, content_type="application/json", headers={"access-control-allow-origin": "*"}, body='{"notes":[{"id":"n1","cat":"rule","text":"A line of a check","created":1}]}'))
                    c.route("**/private-artifact*", lambda r: r.fulfill(status=404, body=""))
                    g = c.new_page()
                    errs = []
                    g.on("pageerror", lambda e: errs.append(str(e)[:160]))
                    g.goto("https://justhodl.ai/brain.html", wait_until="domcontentloaded")
                    g.wait_for_selector("[data-video-ready]", timeout=30000)
                    g.wait_for_timeout(2500)
                    g.fill('[data-y="in"]', "https://youtu.be/" + ID + "?si=abc")
                    g.click('[data-y="go"]')
                    g.wait_for_selector(".y-doc .y-tx p", timeout=30000)
                    t = g.inner_text(".y-doc")
                    check(name + ": the link opens the text that is already there", "A check of the video box" in t and "not saved twice" in t and "Dec 27, 2026" in t and "made up line" in t)
                    check(name + ": the check is told, with the hole in the text", "98.4% of the words the same" in t and "in 1 place" in t and "No words from 1:00 to 3:00, though something is said there" in t)
                    m = g.query_selector("#yt-box .y-tx mark")
                    o = g.query_selector("#yt-box .y-tx a.y-or")
                    check(name + ": the doubtful place is marked, what was heard stands beside it with its time", bool(m and o) and "forty billion" in o.inner_text() and ID in o.get_attribute("href"))
                    g.click('[data-y="copy"]')
                    g.wait_for_timeout(500)
                    k = g.evaluate("navigator.clipboard.readText()")
                    check(name + ": one press copies all of it", k.startswith("A check of the video box") and "number 899" in k and "forty billion" not in k, "%d letters" % len(k))
                    wide = g.evaluate("document.documentElement.scrollWidth-innerWidth")
                    check(name + ": nothing is wider than the screen", wide <= 0, wide)
                    check(name + ": no script error", not errs, "; ".join(errs[:3]))
                    c.close()
                br.close()
        finally:
            ask(R, tok, "PUT", {"remove": ID})
        s, b = ask(R, tok)
        last = json.loads(b)
        s2, _ = ask(R + "?id=" + ID, tok)
        check("the made-up video is gone and the list is as before", last == first and s2 == 404, s2)
        rep.log("%d failed" % len(bad))
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
