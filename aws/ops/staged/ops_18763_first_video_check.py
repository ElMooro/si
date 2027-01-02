"""ops 18763 - the first real video on the Brain page (Khalid, 2026-12-27: "make sure its accurate"): the check that needs no listening is
run on it with the app's own code (does the text reach over the whole video, terms with a known spelling), saved beside it, and the copy
button is pressed on the live page. Only counts are printed, never a word of the transcript or of a note; no YouTube address is opened."""
from pathlib import Path
import json
import tempfile
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import door_browser as door  # noqa: E402
import jh_pass  # noqa: E402
from ops_report import report  # noqa: E402

P = "https://justhodl-data-proxy.raafouis.workers.dev"
ID = "VO8lZapoJtQ"
STUB = "window.JustHodlAuth={init:async()=>{},getUser:()=>({id:'check'}),getAccessToken:async()=>'check',onChange(){},openSignIn(){}};"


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
    with report("ops_18763_first_video_check") as rep:
        def check(name, ok, x=""):
            rep.log("%s %s %s" % ("PASS" if ok else "FAIL", name, x))
            if not ok:
                bad.append(name)
        R = "/owner-api/brain-videos"
        s, b = ask(R + "?id=" + ID, tok)
        d = json.loads(b)
        check("the first real video is there", s == 200, "%d lines" % len(d.get("lines", [])))
        with tempfile.TemporaryDirectory() as t:
            f = Path(t) / "doc.json"
            f.write_text(json.dumps(d))
            js = "const {quickCheck}=require(process.argv[1]);process.stdout.write(JSON.stringify(quickCheck(JSON.parse(require('fs').readFileSync(process.argv[2],'utf8')))))"
            q = json.loads(subprocess.run(["node", "-e", js, str(ROOT / "desktop/src/main/videos.js"), str(f)], check=True, capture_output=True, text=True).stdout)
        s, b = ask(R, tok, "PUT", {"check": q})
        k = json.loads(b)
        c = k.get("check", {})
        check("the check is saved beside it", s == 200, s)
        rep.log("covers %s of the video, %d holes, %d stretches twice, %s words a minute, %d terms with another usual spelling, second listener: %s" % (c.get("share"), len(c.get("gaps", [])), len(c.get("twice", [])), q["cover"]["pace"], c.get("doubts", 0), "yes" if c.get("level") == 2 else "not yet"))
        s, b = ask(R + "?id=" + ID, tok)
        check("not a letter of the text changed", json.loads(b)["lines"] == d["lines"], s)
        for a in (["-m", "pip", "install", "-q", "playwright"], ["-m", "playwright", "install", "--with-deps", "chromium"]):
            subprocess.run([sys.executable, *a], check=True, stdout=subprocess.DEVNULL)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            br = p.chromium.launch()
            w, hh = 1280, 900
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
            g.click('[data-y="copy"]')
            g.wait_for_timeout(500)
            k = g.evaluate("navigator.clipboard.readText()").replace("\r\n", "\n")
            whole = "\n".join(x[1] for x in d["lines"])
            check("one press on the live page copies all of it, letter by letter", k.endswith(whole) and k.startswith(d["video"]["title"]), "%d letters" % len(k))
            check("no script error", not errs, len(errs))
            br.close()
        try:
            pr = json.loads(boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/market-ai/progress.json")["Body"].read())
            found = []

            def walk(x, at):
                if isinstance(x, dict):
                    for a, y in x.items():
                        walk(y, at + "." + a)
                elif isinstance(x, (int, float)) and "video" in at.lower():
                    found.append("%s=%s" % (at[-60:], x))
            walk(pr, "")
            rep.log("the AI's diary on videos: " + "; ".join(found[:8]) + " as of " + str(pr.get("generated_at") or pr.get("as_of")))
        except Exception as e:  # noqa: BLE001 - only told
            rep.log("the AI's diary was not read: " + type(e).__name__)
        rep.log("%d failed" % len(bad))
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
