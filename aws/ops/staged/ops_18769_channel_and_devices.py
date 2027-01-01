"""ops 18769 - how the first real playlist or channel goes: counts and times only, read only. No name of a list or video and no word of a note is printed."""
from collections import Counter
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import jh_pass  # noqa: E402
from ops_report import report  # noqa: E402

P = "https://justhodl-data-proxy.raafouis.workers.dev"
R = P + "/owner-api/brain-videos"
KNOWN = r"private|paying members|age|no words|captions|still live|not started|robot|did not open|not hand them over|unavailable|removed|took it out|not available"


def ask(url, tok):
    h = {**dict(jh_pass.headers(url) or {}), "User-Agent": "Mozilla/5.0 JustHodl-check", "X-JH-Service-Token": tok}
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=60) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return {"code": e.code}


def put(body, tok):
    h = {**dict(jh_pass.headers(R) or {}), "User-Agent": "Mozilla/5.0 JustHodl-check", "X-JH-Service-Token": tok, "Content-Type": "application/json"}
    try:
        with urllib.request.urlopen(urllib.request.Request(R, data=json.dumps(body).encode(), headers=h, method="PUT"), timeout=60) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return {"code": e.code}


def ago(ms):
    return "never" if not ms else "%d min ago" % round((time.time() * 1000 - ms) / 60000)


def main():
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + tok)
    with report("ops_18769_channel_and_devices") as rep:
        d, q = ask(R + "?lists=1", tok), ask(R, tok)
        now = time.time() * 1000
        rep.log("lists: %d, one video every %s s, rest until: %s, devices seen: %s" % (len(d.get("lists", [])), (d.get("every") or 0) // 1000, "%d min from now" % ((d["pause"] - now) / 60000) if d.get("pause") else "none", {k: (ago(v["at"]), v["v"], v.get("did", "")) for k, v in (d.get("seen") or {}).items()}))
        for c in ask(P + "/owner-api/ai-practice", tok).get("computers", []):
            rep.log("a computer of his: JustHodl %s, last heard %s, practice %s %s %s" % (c.get("app"), ago(c.get("seen")), c.get("on"), c.get("stage"), str(c.get("why") or "")[:60]))
        y = d.get("daily") or {}
        rep.log("daily look: %s lists, last %s, %s still due, %s shut, own channel looked through %s, new in 7 days %d, of them in his brain %d, lists that joined by themselves %d" % (y.get("n"), ago(y.get("at")), y.get("waiting"), y.get("shut"), ago(y.get("home")) if "home" in y else "not known", len(y.get("news", [])), sum(bool(v["done"]) for v in y.get("news", [])), sum(bool(x.get("auto")) for x in d.get("lists", []))))
        for i, x in enumerate(d.get("lists", []), 1):
            rep.log("list %d: %s from %s, ticked %s, %s videos, %s in his brain, %s to go, %s not readable, read %s, last try %s, %s" % (i, "channel" if x.get("channel") or x["id"].startswith("UU") else "playlist", x.get("src"), x.get("on"), x.get("kept"), x.get("done"), x.get("left"), x.get("failed"), ago(x.get("at")), ago(x.get("tried")), "with a reason: " + (re.search(KNOWN + "|show this playlist", x["why"]) or ["other"])[0] if x.get("why") else "no trouble"))
            i_d = x["id"]
            rep.log("   address: kind %s, %d signs, capitals %s, small %s; has a title %s, added %s, says: %s" % (i_d[:2], len(i_d), any(c.isupper() for c in i_d[2:]), any(c.islower() for c in i_d[2:]), bool(x.get("title")), ago(x.get("added")), str(x.get("why") or "")[:140]))
            it = ask(R + "?list=" + x["id"], tok).get("items", [])
            for v in it:
                if v["state"] != "done":
                    rep.log("   left: %s, %s, says: %s" % (v["state"], "%.1f min long" % (v["seconds"] / 60), re.sub(r"[^A-Za-z0-9 .,']", "", str(v.get("why") or ""))[:150]))
            rep.log("   states: %s; reasons: %s; longest %d min, all together %.1f hours" % (dict(Counter(v["state"] for v in it)), dict(Counter("another language, held" if v["why"].startswith("It came in another language") else "no English text" if "no English text" in v["why"] else (re.search(KNOWN, v["why"]) or ["other"])[0] for v in it if v.get("why"))), max([v["seconds"] for v in it] or [0]) / 60, sum(v["seconds"] for v in it) / 3600))
        f = ask(R + "?find=1", tok)
        rep.log("name looked up: asked %s, answered %s, matches %s, %s" % (ago(f.get("asked")), ago(f.get("at")), dict(Counter(str(m.get("kind")) for m in f.get("matches", []))), "with a reason" if f.get("why") else "no reason"))
        V = q.get("videos", [])
        w = q.get("work") or {}
        rep.log("work kept: %s; next: %s videos, pause %s, reads %d lists; to listen to: %d" % ({a: b for a, b in w.items() if a not in ("id", "pc")}, (q.get("next") or {}).get("n"), (q.get("next") or {}).get("pause"), len((q.get("next") or {}).get("read") or []), len((q.get("todo") or {}).get("ear") or [])))
        rep.log("sound check at work: %s %s, %s, heard %s of %s s" % (w.get("stage"), w.get("why"), ago(w.get("at")), w.get("heard"), w.get("length")))
        rep.log("videos in his brain: %s, single links waiting: %d %s" % (q.get("total", len(V)), len(q.get("queue", [])), [(x.get("kind"), x.get("tries")) for x in q.get("queue", [])]))
        every, at = list(V), len(V)
        while V and at < (q.get("total") or 0):
            more = ask(R + "?videos=%d" % at, tok).get("videos", [])
            if not more:
                break
            every += more
            at += len(more)
        done = [v for v in every if (v.get("check") or {}).get("level") == 2]
        rep.log("second listening, all %d videos: done %d (%.0f of %.0f hours), with something marked %d, marks %d, an advert in the way %d, tried without success %d" % (len(every), len(done), sum(v["seconds"] for v in done) / 3600, sum(v["seconds"] for v in every) / 3600, sum(bool(v["check"].get("doubts")) for v in done), sum(v["check"].get("doubts") or 0 for v in done), sum(bool((v.get("check") or {}).get("ad")) for v in every), sum((v.get("check") or {}).get("level") != 2 and bool((v.get("check") or {}).get("tries")) for v in every)))
        for v in V[:12]:
            n = ask(R + "?id=" + v["id"], tok)
            rep.log("   saved %s%s: %d min, %s words, %s, %s lines, notes %s, check level %s doubts %s" % (ago(v["saved"]), " (list)" if v.get("from") else "", v["seconds"] / 60, v.get("words"), "listened" if v["how"] == "listened" else "automatic captions" if v["auto"] else "channel's captions", len(n.get("lines", [])), v.get("parts"), (v.get("check") or {}).get("level"), (v.get("check") or {}).get("doubts")) + ", looked at %s, tries %s, %s" % (ago((v.get("check") or {}).get("at")), (v.get("check") or {}).get("tries"), (n.get("video", {}).get("check") or {}).get("why", "")))
        notes = [n for n in ask(P + "/brain", tok).get("notes", []) if n.get("kind") == "video"] or [n for n in ask(R + "?notes=0", tok).get("notes", [])]
        first = [n["text"].split("\n")[0] == (n.get("about") or {}).get("title") for n in notes]
        rep.log("video notes: %d of %d videos, title is the first line in %d" % (len(notes), len({n["video"] for n in notes}), sum(first)))


if __name__ == "__main__":
    main()
