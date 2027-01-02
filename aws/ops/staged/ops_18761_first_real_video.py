"""ops 18761 - the first real video on the Brain's waiting list (Khalid, 2026-12-27: "Add it"), then a look at how it went. It opens no
YouTube address: the app on his computer reads the video. Only counts are printed, never a word of the transcript or of a note.
Safe to run again: a video that is waiting or written out is left as it is."""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import jh_pass  # noqa: E402
from ops_report import report  # noqa: E402

P = "https://justhodl-data-proxy.raafouis.workers.dev"
R = "/owner-api/brain-videos"
ID, TITLE = "VO8lZapoJtQ", "The Shadow Market That Controls Everything"


def ask(path, tok, body=None):
    url = P + path
    h = dict(jh_pass.headers(url) or {})
    h.update({"User-Agent": "Mozilla/5.0 JustHodl-check", "X-JH-Service-Token": tok, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h, method="GET" if body is None else "PUT", data=None if body is None else json.dumps(body).encode()), timeout=60) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, None


def main():
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + tok)
    with report("ops_18761_first_real_video") as rep:
        s, d = ask(R, tok)
        if s != 200:
            rep.log("FAIL the list did not answer: %s" % s)
            sys.exit(1)
        done = [v for v in d["videos"] if v["id"] == ID]
        wait = [q for q in d["queue"] if q["id"] == ID]
        if not done and not wait:
            s, _ = ask(R, tok, {"want": ID, "title": TITLE})
            rep.log("put on the list: %s" % s)
        for turn in range(26):
            s, d = ask(R, tok)
            done = [v for v in d["videos"] if v["id"] == ID]
            wait = [q for q in d["queue"] if q["id"] == ID]
            if turn == 0:
                rep.log("PASS on the list with its title" if wait and wait[0]["title"] == TITLE else "written out already" if done else "FAIL not on the list")
            if done or (wait and wait[0].get("tried")):
                break
            time.sleep(30)
        if wait:
            q = wait[0]
            rep.log("waiting; tried %s times; kind %s; why %s; tried at %s" % (q.get("tries", 0), q.get("kind", "-"), q.get("why", "-"), q.get("tried", "-")))
        if done:
            v = done[0]
            s, one = ask(R + "?id=" + ID, tok)
            ls = one["lines"]
            words = sum(len(x[1].split()) for x in ls)
            last = ls[-1][0] / 1000
            rep.log("written out: how %s, automatic %s, language %s, %s s long, %d lines, %d words, last line starts at %.0f s, title and channel there: %s" % (v["how"], v["auto"], v["lang"], v["seconds"], len(ls), words, last, bool(v["title"] and v["channel"])))
            rep.log("%s the text runs from the start to the end" % ("PASS" if ls[0][0] < 60000 and v["seconds"] and last > .85 * v["seconds"] else "FAIL"))
            rep.log("%s as many words as speech has (%d a minute)" % ("PASS" if 70 < words / max(1, v["seconds"] / 60) < 260 else "FAIL", words / max(1, v["seconds"] / 60)))
            s, b = ask("/brain?sync=1&t=%d" % time.time(), tok)
            mine = [n for n in b["notes"] if n.get("kind") == "video" and n.get("video") == ID]
            rep.log("%s its note is in the brain, marked as the video's words (%d of %d parts)" % ("PASS" if len(mine) == v["parts"] and mine else "FAIL", len(mine), v["parts"]))


if __name__ == "__main__":
    main()
