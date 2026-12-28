"""ops 18766 - playlists in the link box, live: the service answers with his lists, a made-up list goes on and off again, nobody else gets in,
the page and the return page carry the new parts, and the way to Google keeps the page it comes back to and asks to look only. The hop stops at
the first answer of his own sign-in service: neither Google nor YouTube is opened, no name of a list or video is printed."""
from pathlib import Path
import base64
import json
import sys
import urllib.error
import urllib.parse as up
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import jh_pass  # noqa: E402
from ops_report import report  # noqa: E402

P = "https://justhodl-data-proxy.raafouis.workers.dev"
R = "/owner-api/brain-videos"
T = "PLzzTESTzzTESTzz"
AUTH = "https://bdmjenqcyvzouusfcgow.supabase.co/auth/v1/authorize?"


def ask(url, tok="", method="GET", body=None):
    h = dict(jh_pass.headers(url) or {})
    h.update({"User-Agent": "Mozilla/5.0 JustHodl-check"}, **({"X-JH-Service-Token": tok} if tok else {}), **({"Content-Type": "application/json"} if body is not None else {}))
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h, method=method, data=None if body is None else json.dumps(body).encode()), timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


class Stay(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a):
        return None


def hop(back, plain=False):
    q = {"provider": "google", **({} if plain else {"scopes": "https://www.googleapis.com/auth/youtube.readonly"}), "redirect_to": back, "code_challenge": "A" * 43, "code_challenge_method": "s256"}
    try:
        r = urllib.request.build_opener(Stay).open(AUTH + up.urlencode(q), timeout=40)
        at, code = r.headers.get("location") or "", r.status
    except urllib.error.HTTPError as e:
        at, code = e.headers.get("location") or "", e.code
    a = dict(up.parse_qsl(up.urlparse(at).query))
    try:
        b = a.get("state", "").split(".")[1]
        ref = json.loads(base64.urlsafe_b64decode(b + "=" * (-len(b) % 4))).get("referrer")
    except Exception:  # noqa: BLE001
        ref = None
    return code, up.urlparse(at).hostname, a.get("scope", "") if plain else "youtube.readonly" in a.get("scope", ""), ref


def main():
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + tok)
    bad = []
    with report("ops_18766_playlists_live") as rep:
        def check(name, ok, x=""):
            rep.log("%s %s %s" % ("PASS" if ok else "FAIL", name, x))
            if not ok:
                bad.append(name)

        def put(b):
            s, x = ask(P + R, tok, "PUT", b)
            return s, json.loads(x) if s == 200 else {}
        s, _ = ask(P + R + "?lists=1")
        check("nobody without his sign-in", s in (401, 403), s)
        s, b = ask(P + R + "?lists=1", tok)
        d = json.loads(b) if s == 200 else {}
        L = d.get("lists", [])
        check("the service reads his playlists", s == 200 and isinstance(d.get("lists"), list), "%s, %s lists, %s ticked, connected %s" % (s, len(L), sum(1 for x in L if x.get("on")), bool(d.get("at"))))
        for i, x in enumerate(L, 1):
            rep.log("list %d: from %s, ticked %s, %s videos kept, %s in his brain, %s to go, %s not readable, read %s, last try %s, %s" % (i, x.get("src"), x.get("on"), x.get("kept"), x.get("done"), x.get("left"), x.get("failed"), "yes" if x.get("at") else "no", "failed" if x.get("tried") else "none", str(x.get("why") or "")[:100]))
        s1, b1 = ask(P + R, tok)
        q = json.loads(b1) if s1 == 200 else {}
        rep.log("single links waiting: %s, videos in his brain: %s, from playlists: %s, playlists rest: %s" % (len(q.get("queue", [])), len(q.get("videos", [])), sum(1 for v in q.get("videos", []) if v.get("from")), bool((q.get("next") or {}).get("pause"))))
        try:
            s, a = put({"addlist": T})
            check("a playlist's link is taken and ticked", s == 200 and any(x["id"] == T and x["on"] for x in a.get("lists", [])), s)
            s, a = put({"pick": {"id": T, "on": False}})
            check("and can be unticked", s == 200 and any(x["id"] == T and not x["on"] for x in a.get("lists", [])), s)
        finally:
            s, a = put({"droplist": T})
            check("the made-up list is gone again", s == 200 and not any(x["id"] == T for x in a.get("lists", [])) and len(a.get("lists", [])) == len(L), s)
        s, _ = ask(P + R, tok, "PUT", {"google": {"token": "not-a-key"}})
        check("a key that is none is refused", s == 400, s)
        for path, word in (("/jh-brain-lists.js", b"list of test users"), ("/jh-brain-video.js", b"JHBrainLists"), ("/brain.html", b"jh-brain-lists.js"), ("/app-return.html", b"youtube-pc")):
            s, b = ask("https://justhodl.ai" + path)
            check("live: " + path, s == 200 and word in b, "%s, %s bytes" % (s, len(b)))
        for f in ("youtube", "youtube-pc"):
            back = "https://justhodl.ai/app-return.html?for=" + f
            code, host, scope, ref = hop(back)
            check("the way to Google, " + f, host == "accounts.google.com" and scope and ref in (back, None), "%s %s, looks only: %s, comes back to: %s" % (code, host, scope, "the right page" if ref == back else "not shown" if ref is None else ref))
        code, host, scope, _ = hop("https://justhodl.ai/app-return.html", True)
        check("the ordinary sign-in asks for no YouTube", host == "accounts.google.com" and scope and "youtube" not in scope, "%s, asks for: %s" % (code, scope))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
