#!/usr/bin/env python3
"""ops 7654 - READ ONLY: how every files-only provider stores its data.

Khalid, 2026-12-12: every provider's data should be under its own provider, easy to find, view and open on chart.
The data library lists 91 providers whose data exist only as stored files. Before turning each into chartable series,
this survey reads each provider's file list (data/search/providers/<slug>.json.gz, written by justhodl-provider-catalog),
groups the files by folder pattern and reads the start of one file per group.

Writes data/library/_work/files-survey.json (public, same content as this report). Nothing else changes.
Files whose path suggests private material (brain, notes, private, backups, keys, user data) are never opened.
"""
from pathlib import Path
import gzip
import json
import re
import sys
import time
import zlib

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7654_files_providers_survey"
BUCKET = "justhodl-dashboard-live"
SKIP_SLUGS = {"eia", "eia-bank", "other", "perplexity", "newsapi"}
PRIVATE = re.compile(r"brain|note|private|backup|secret|token|cred|userdata|ssm|apikey|api-key|password|session", re.I)
LONG = re.compile(r"[A-Za-z0-9_\-+/=]{40,}")


def pattern(key):
    parts = key.split("/")
    base = parts[-1]
    ext = ".".join(base.split(".")[1:]) if "." in base else ""
    folder = "/".join(re.sub(r"\d", "#", p) if i >= 2 else p for i, p in enumerate(parts[:-1]))
    stem = re.sub(r"\d+", "#", base.split(".")[0])
    stem = stem if len(stem) <= 24 else "*"
    return "%s/%s.%s" % (folder, stem, ext)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    out = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "providers": {}}
    with report(NAME) as r:
        r.heading("ops 7654 - how each files-only provider stores its data (read only)")
        ix = json.loads(s3.get_object(Bucket=BUCKET, Key="data/library/index.json")["Body"].read())
        slugs = [p["slug"] for p in ix.get("providers") or [] if p.get("level") == "files" and p["slug"] not in SKIP_SLUGS]
        r.log("%d providers" % len(slugs))
        for slug in slugs:
            rec = {"assets": 0, "groups": []}
            out["providers"][slug] = rec
            try:
                raw = s3.get_object(Bucket=BUCKET, Key="data/search/providers/%s.json.gz" % slug)["Body"].read()
                d = json.loads(gzip.decompress(raw))
            except Exception as e:  # noqa: BLE001
                rec["error"] = str(e)[:160]
                r.log("%-24s no file list: %s" % (slug, rec["error"]))
                continue
            rows = d.get("rows") or []
            assets = [x for x in rows if len(x) > 3 and x[2] == "asset" and x[3]]
            refs = [x for x in rows if len(x) > 2 and x[2] == "series_ref"]
            rec["assets"], rec["series_refs"], rec["count"] = len(assets), len(refs), d.get("count")
            rec["series_ref_sample"] = [x[0] for x in refs[:8]]
            groups = {}
            for x in assets:
                g = groups.setdefault(pattern(x[3]), [0, 0, []])
                g[0] += 1
                g[1] += int(x[4] or 0)
                if len(g[2]) < 40:
                    g[2].append((int(x[4] or 0), x[3]))
            top = sorted(groups.items(), key=lambda kv: -kv[1][1])[:6]
            r.log("%-24s %d files, %d series refs, %d patterns" % (slug, len(assets), len(refs), len(groups)))
            for pat, (n, nb, keys) in top:
                g = {"pattern": pat, "files": n, "mb": round(nb / 1e6, 2), "example": None, "head": None}
                cand = sorted([k for k in keys if 0 < k[0] < 6_000_000 and not PRIVATE.search(k[1])], key=lambda k: k[0])
                if cand:
                    key = cand[len(cand) // 2][1]
                    g["example"] = key
                    try:
                        body = s3.get_object(Bucket=BUCKET, Key=key, Range="bytes=0-400000")["Body"].read()
                        if body[:2] == b"\x1f\x8b":
                            body = zlib.decompressobj(16 + zlib.MAX_WBITS).decompress(body, 200000)
                        text = body[:700].decode("utf-8", "replace")
                        g["head"] = LONG.sub("<long>", text)
                    except Exception as e:  # noqa: BLE001
                        g["head"] = "read failed: %s" % str(e)[:100]
                rec["groups"].append(g)
                r.log("    %-70s %6d files %9.2f MB  e.g. %s" % (pat[:70], n, nb / 1e6, (g["example"] or "")[:90]))
                if g["head"]:
                    r.log("      head: " + g["head"][:420].replace("\n", " | "))
        s3.put_object(Bucket=BUCKET, Key="data/library/_work/files-survey.json", Body=json.dumps(out).encode(),
                      ContentType="application/json", CacheControl="max-age=60")
        r.log("wrote data/library/_work/files-survey.json")
        r.kv(status="GREEN", providers=len(out["providers"]))


if __name__ == "__main__":
    main()
