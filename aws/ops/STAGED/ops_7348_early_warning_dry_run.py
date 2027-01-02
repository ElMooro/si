#!/usr/bin/env python3
"""ops 7348 - dry run of justhodl-early-warning on the runner: every reading, in memory, nothing written.

Khalid, 2026-12-10: "All ten" (the free early-warning sources). This runs the engine's own run() from the repo with
dry_run, so each publisher is asked exactly as the deployed engine will ask it (about 30 requests on a first run,
1.5 s apart), and the bucket is only read (the IMF and SEC banks, and to check data/early-warning/ is unused).
GDACS is not asked: its robots file asks for visits between 04:00 and 06:45 UTC, and the scheduled run is at 04:30.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-early-warning" / "source"))
NAME = "ops_7348_early_warning_dry_run"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text).replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    import lambda_function as E
    s3 = boto3.client("s3", region_name="us-east-1")

    class ReadOnly:
        def __init__(self, inner):
            self.inner = inner

        def get_object(self, **kw):
            return self.inner.get_object(**kw)

        def list_objects_v2(self, **kw):
            return self.inner.list_objects_v2(**kw)

        def put_object(self, **kw):
            raise RuntimeError("a dry run tried to write %s" % kw.get("Key"))

    logs = []
    docs = {}
    real = {name: fn for name, fn, _, _ in E.SECTIONS}

    def keep(name, fn):
        def wrapped(get, held, ctx):
            doc, kept = fn(get, held, ctx)
            docs[name] = doc
            return doc, kept
        return wrapped
    E.SECTIONS = [(n, keep(n, fn), p, w) for n, fn, p, w in E.SECTIONS]
    with report(NAME) as r:
        r.heading("ops 7348 - justhodl-early-warning dry run on the runner, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        used = s3.list_objects_v2(Bucket=E.BUCKET, Prefix="data/early-warning").get("KeyCount", 0)
        (r.ok if used == 0 else r.warn)("data/early-warning* holds %d objects before the engine exists" % used)
        out, overview = E.run(ReadOnly(s3), E.ask, datetime.now(timezone.utc), dry=True, log=logs.append)
        r.section("Result")
        r.log(clean(json.dumps(out, ensure_ascii=False))[:3000])
        for name, s in overview["sections"].items():
            (r.ok if s["ok"] else r.warn)("%s: %s" % (name, clean(s.get("headline") or s.get("problem"))[:600]))
            for f in s.get("flags") or []:
                r.log("   flag %s: %s" % (f.get("level"), clean(f.get("text"))[:300]))
        r.section("Each reading, condensed")
        for name, doc in docs.items():
            r.log("%s: %s" % (name, clean(json.dumps(doc, ensure_ascii=False))[:2500]))
        r.section("Engine log")
        for line in logs:
            r.log(clean(line)[:1500])
        text = json.dumps(docs, ensure_ascii=False, separators=(",", ":"))
        packed = base64.b64encode(gzip.compress(text.encode("utf-8"), 9)).decode()
        r.lines.append("<!-- FILE dry-run-docs.json %d bytes" % len(text.encode("utf-8")))
        for i in range(0, len(packed), 3000):
            r.lines.append(packed[i:i + 3000])
        r.lines.append("FILE-END -->")
        r.kv(sections_ok=out["sections_ok"], sections=out["sections"], requests=out["requests"], seconds=out["seconds"])


if __name__ == "__main__":
    main()
