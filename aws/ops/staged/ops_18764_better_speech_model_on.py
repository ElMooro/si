"""ops 18764 - Khalid, 2026-12-28, asked whether his laptops may download the better free speech model (about 650 MB, once per laptop):
"Yes, download it". This switches it on for his videos and then says how far the comparison of his videos with their sound is. It can run
again at any time: the switch stays on. Only counts are printed, never a word of a transcript or a title; no YouTube address is opened."""
from collections import Counter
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

R = "https://justhodl-data-proxy.raafouis.workers.dev/owner-api/brain-videos"


def ask(tok, query="", method="GET", body=None):
    h = dict(jh_pass.headers(R) or {})
    h.update({"User-Agent": "Mozilla/5.0 JustHodl-check", "X-JH-Service-Token": tok}, **({"Content-Type": "application/json"} if body is not None else {}))
    try:
        with urllib.request.urlopen(urllib.request.Request(R + query, headers=h, method=method, data=None if body is None else json.dumps(body).encode()), timeout=60) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, {}


def main():
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    print("::add-mask::" + tok)
    with report("ops_18764_better_speech_model_on") as rep:
        s, d = ask(tok)
        if s == 200 and d.get("better") is not True:
            s, _ = ask(tok, method="PUT", body={"better": True})
            rep.log("switched on: HTTP %s" % s)
            time.sleep(65)                       # a saved answer can be a minute old
            s, d = ask(tok)
        rep.log("%s the better model is on" % ("PASS" if s == 200 and d.get("better") is True else "FAIL"))
        w = d.get("work") or {}
        rep.log("his computer: %s" % ("nothing sent yet" if not w else "%s %s, %d of %d s heard, %d of %d MB, %d minutes ago" % (w.get("stage"), w.get("why", ""), w.get("heard", 0), w.get("length", 0), w.get("got", 0) // 10**6, w.get("size", 0) // 10**6, (time.time() * 1000 - w.get("at", 0)) // 60000)))
        for i, v in enumerate(d.get("videos", []), 1):
            _, one = ask(tok, "?id=" + v["id"])
            c = (one.get("video") or {}).get("check") or v.get("check") or {}
            marks = [m for m in c.get("doubts", []) if isinstance(m, dict)] if isinstance(c.get("doubts"), list) else []
            rep.log("video %d: check level %s, tries %s, agrees %s, marks %s %s" % (i, c.get("level"), c.get("tries"), c.get("agree"), len(marks) if marks else c.get("doubts"), dict(Counter("%s/%s" % (m.get("kind"), m.get("sure")) for m in marks))))
        if s != 200 or d.get("better") is not True:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
