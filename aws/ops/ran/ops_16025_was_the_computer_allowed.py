"""ops 16025 - read-only: did the owner's Allow reach the door, and when. Reads the door's own notes of allowed and waiting computers
(marks and times, no key). Findings sealed."""
from pathlib import Path
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import sealed_report  # noqa: E402

KV = "https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9" % os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")


def cf(path):
    with urllib.request.urlopen(urllib.request.Request(KV + path, headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]}), timeout=30) as f:
        return f.read()


out = []
with report("ops_16025_was_the_computer_allowed") as rep:
    for name in ("mode", "epoch"):
        try:
            out.append("%s %s" % (name, cf("/values/door:" + name).decode()[:20]))
        except urllib.error.HTTPError as e:
            out.append("%s %s" % (name, e.code))
    for pre in ("door:device:", "door:asked:", "door:asknum:", "door:ask:", "door:refused:", "door:asks:"):
        for k in json.loads(cf("/keys?prefix=%s&limit=200" % urllib.parse.quote(pre, safe="")))["result"]:
            raw = cf("/values/" + urllib.parse.quote(k["name"], safe="")).decode()
            try:
                d = json.loads(raw)
            except ValueError:
                d = raw
            if isinstance(d, dict):
                d = {a: (time.strftime("%H:%M:%S", time.gmtime(b / 1000)) if a == "at" else str(b)[:8] if a in ("uid", "mark", "id", "net", "near") else b) for a, b in d.items()}
            out.append("%s %s ends %s | %s" % (pre, k["name"][len(pre):][:12], time.strftime("%d %H:%M", time.gmtime(k["expiration"])) if k.get("expiration") else "never", d))
    rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
    rep.log("read, sealed; nothing changed")
