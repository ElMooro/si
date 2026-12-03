#!/usr/bin/env python3
"""ops 7198 - READ-ONLY: what is inside the freshness monitor's daily notice of 2026-12-03 ("648 new stale key(s)").

The monitor (justhodl-fleet-freshness-monitor) runs once a day and holds a key back from the notice for 4 hours only,
so every day's notice counts EVERY document that is not fresh that day, and calls all of them "new".  This op reads:

  A. today's report (data/_freshness-monitor.json): how many documents by state and by reason;
  B. the same counts in the report's earlier versions (the bucket keeps versions): is today a jump or the usual level;
  C. today against the run before: documents that were fine then and are not now, and the reverse, with the engine
     that writes each one, and whether that engine carries the Massive stand-in or is in the warehouse-first group;
  D. the documents called "not valid JSON": how they are stored, what the first bytes are, where the reader stops,
     and since which version.

Nothing is written; no function is invoked.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7198_freshness_alert_anatomy"
BUCKET = "justhodl-dashboard-live"
REPORT = "data/_freshness-monitor.json"
SWITCH = "data/warm/polygon-full/_switch.json"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def _refuse(word):
    raise ValueError(word)


def bad(row):
    return row.get("status") not in ("FRESH", None)


def counts(doc):
    rows = doc.get("results") or []
    by = Counter(r.get("status") for r in rows)
    return {"generated_at": str(doc.get("generated_at"))[:19], "version": doc.get("version"), "status": doc.get("status"),
            "tracked": len(rows), "not_fresh": sum(1 for r in rows if bad(r)), "by_state": dict(by.most_common()),
            "notice": doc.get("n_alerts_raised"), "held_back": doc.get("n_alerts_suppressed"),
            "quiet": doc.get("notifications_suppressed")}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7198 - the freshness notice of 2026-12-03, taken apart (read-only)")
        fails = []

        # ---------------------------------------------------------------- A
        r.section("A. today's report")
        head = s3.head_object(Bucket=BUCKET, Key=REPORT)
        today = json.loads(s3.get_object(Bucket=BUCKET, Key=REPORT)["Body"].read())
        c = counts(today)
        r.log(f"written {head['LastModified'].isoformat()[:19]} | {head['ContentLength']:,} B | {json.dumps(c)}")
        rows = today.get("results") or []
        notfresh = [x for x in rows if bad(x)]
        by_reason = Counter((x.get("status"), x.get("reason_code")) for x in notfresh)
        for (st, why), n in by_reason.most_common():
            r.log(f"  {n:>4}  {st}  /  {why}")
        r.kv(tracked=len(rows), not_fresh=len(notfresh), notice=today.get("n_alerts_raised"))
        cov = today.get("coverage") or {}
        r.log("coverage: " + clean(json.dumps({k: v for k, v in cov.items() if k != "rules"}))[:700])
        r.log("rules: " + clean(json.dumps(cov.get("rules")))[:500])
        depth = Counter()
        for x in notfresh:
            k = x.get("key", "")
            depth["data/ top level" if "/" not in k[len("data/"):] else "data/" + k[len("data/"):].split("/")[0] + "/"] += 1
        r.log("where the not-fresh documents sit: " + json.dumps(dict(depth.most_common(25))))

        # ---------------------------------------------------------------- B
        r.section("B. the same counts in the report's earlier versions")
        vers = []
        pager = s3.get_paginator("list_object_versions")
        for page in pager.paginate(Bucket=BUCKET, Prefix=REPORT):
            for v in page.get("Versions", []):
                if v["Key"] == REPORT:
                    vers.append(v)
            if len(vers) >= 60:
                break
        vers.sort(key=lambda v: v["LastModified"], reverse=True)
        r.log(f"{len(vers)} version(s) kept; newest {vers[0]['LastModified'].isoformat()[:19] if vers else None}, "
              f"oldest {vers[-1]['LastModified'].isoformat()[:19] if vers else None}")
        docs = []
        for v in vers[:14]:
            try:
                d = json.loads(s3.get_object(Bucket=BUCKET, Key=REPORT, VersionId=v["VersionId"])["Body"].read())
            except Exception as e:
                r.log(f"  {v['LastModified'].isoformat()[:19]}  unreadable: {type(e).__name__}")
                continue
            cc = counts(d)
            docs.append((v, d))
            r.log(f"  {v['LastModified'].isoformat()[:19]}  v{cc['version']}  tracked {cc['tracked']:>5}  not fresh {cc['not_fresh']:>4}  "
                  f"notice {cc['notice']}  held back {cc['held_back']}  quiet {cc['quiet']}  {json.dumps(cc['by_state'])}")

        # ---------------------------------------------------------------- C
        r.section("C. today against the run before")
        manifest = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-manifest.json")["Body"].read())
        writer = {}
        for e in manifest.get("engines") or []:
            for k in e.get("keys") or []:
                writer.setdefault(k, []).append(e.get("engine") or e.get("name"))
        try:
            switch = json.loads(s3.get_object(Bucket=BUCKET, Key=SWITCH)["Body"].read())
        except Exception as e:
            switch = {}
            r.log(f"switch unread: {type(e).__name__}")
        first = set(switch.get("only") or [])
        r.log(f"switch: massive={switch.get('massive')} | named {len(first)} | except {switch.get('except')}")
        importers = set()
        for cfg in (ROOT / "aws" / "lambdas").glob("*/source/*.py"):
            try:
                text = cfg.read_text(errors="ignore")
            except Exception:
                continue
            if "massive_standin" in text or "polygon_bankfirst" in text:
                importers.add(cfg.parts[-3])
        r.log(f"engines whose source names the stand-in: {len(importers)}")
        prev = None
        for v, d in docs[1:]:
            if not d.get("notifications_suppressed") and (d.get("results") or []):
                prev = (v, d)
                break
        if not prev:
            r.log("no earlier full run kept: nothing to compare")
        else:
            pv, pd = prev
            r.log(f"run before: {pv['LastModified'].isoformat()[:19]} ({counts(pd)['not_fresh']} not fresh of {counts(pd)['tracked']})")
            was = {x["key"]: x for x in pd.get("results") or []}
            now = {x["key"]: x for x in rows}
            worse = [k for k, x in now.items() if bad(x) and (k in was and not bad(was[k]))]
            appeared = [k for k, x in now.items() if bad(x) and k not in was]
            better = [k for k, x in was.items() if bad(x) and (k in now and not bad(now[k]))]
            gone = [k for k, x in was.items() if bad(x) and k not in now]
            same = [k for k, x in now.items() if bad(x) and k in was and bad(was[k])]
            r.kv(same_as_before=len(same), turned_bad=len(worse), new_and_bad=len(appeared), recovered=len(better), left_the_list=len(gone))
            r.log(f"not fresh both days {len(same)} | fine before, not now {len(worse)} | first seen today and not fresh {len(appeared)} | "
                  f"recovered {len(better)} | no longer listed {len(gone)}")

            def tell(k, x):
                eng = writer.get(k) or ([x.get("engine")] if x.get("engine") else [])
                tag = ""
                if any(e in first for e in eng):
                    tag = "  <<< warehouse-first group"
                elif any(e in importers for e in eng):
                    tag = "  << carries the stand-in"
                age = x.get("artifact_age_h")
                return (f"  {k}  [{x.get('status')} / {x.get('reason_code')}]  written {age} h ago, own time {x.get('source_age_h')} h, "
                        f"limit {x.get('max_age_h')} h x1.5  <- {','.join(e for e in eng if e) or '?'}{tag}")

            r.log("FINE BEFORE, NOT NOW:")
            for k in sorted(worse, key=lambda k: (now[k].get("status") or "", k)):
                r.log(clean(tell(k, now[k])))
            r.log("FIRST SEEN TODAY AND NOT FRESH:")
            for k in sorted(appeared)[:80]:
                r.log(clean(tell(k, now[k])))
            r.log("RECOVERED SINCE THE RUN BEFORE: " + clean(", ".join(sorted(better)[:60])))
            flagged = [k for k in worse + appeared if any(e in first or e in importers for e in (writer.get(k) or []))]
            r.kv(turned_bad_with_standin=len(flagged))
            state_change = Counter((was[k].get("status"), now[k].get("status")) for k in same if was[k].get("status") != now[k].get("status"))
            r.log("of those not fresh both days, state changed: " + json.dumps({f"{a}->{b}": n for (a, b), n in state_change.items()}))

        # ---------------------------------------------------------------- D
        r.section("D. the documents called not valid / empty")
        invalid = [x for x in rows if x.get("status") in ("INVALID", "EMPTY")]
        r.log(f"{len(invalid)} document(s)")
        for x in invalid:
            k = x["key"]
            try:
                h = s3.head_object(Bucket=BUCKET, Key=k)
            except Exception as e:
                r.log(f"  {k}: head failed {type(e).__name__}")
                continue
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            packed = raw[:2] == b"\x1f\x8b"
            body, how = raw, "plain"
            if packed:
                try:
                    body, how = gzip.decompress(raw), "gzip"
                except Exception as e:
                    how = f"gzip header, unpack failed {type(e).__name__}"
            verdict, where = "reads as JSON", ""
            try:
                doc = json.loads(body)
                shape = (f"{type(doc).__name__} with {len(doc)} top-level entries" if isinstance(doc, (dict, list)) else type(doc).__name__)
                strict = "strict JSON too"
                try:
                    json.loads(body, parse_constant=_refuse)
                except ValueError as e:
                    strict = f"NOT strict JSON: holds the bare word {e}"
                verdict = f"reads as JSON after {how}: {shape}; {strict}"
            except Exception as e:
                pos = getattr(e, "pos", None)
                verdict = f"does NOT read as JSON after {how}: {type(e).__name__} {clean(getattr(e, 'msg', ''))} at byte {pos} of {len(body):,}"
                if pos is not None:
                    where = clean(body[max(0, pos - 60):pos + 60].decode("utf-8", "replace")).replace("\n", " ")
            r.log(f"  {k} [{x.get('status')} / {x.get('reason_code')}] <- {','.join(writer.get(k) or ['?'])}")
            r.log(f"      stored: {h['ContentLength']:,} B, type {h.get('ContentType')}, encoding {h.get('ContentEncoding')}, "
                  f"written {h['LastModified'].isoformat()[:19]}, first bytes {raw[:2].hex()}")
            r.log(f"      {verdict}")
            if where:
                r.log(f"      around the stop: ...{where}...")
            # since when: the same reading on earlier versions
            hist = []
            try:
                kv = [v for v in s3.list_object_versions(Bucket=BUCKET, Prefix=k, MaxKeys=30).get("Versions", []) if v["Key"] == k]
                kv.sort(key=lambda v: v["LastModified"], reverse=True)
                for v in kv[:8]:
                    if v["Size"] > 40 * 1024 * 1024:
                        hist.append(f"{v['LastModified'].isoformat()[:16]} too large to try")
                        continue
                    b = s3.get_object(Bucket=BUCKET, Key=k, VersionId=v["VersionId"])["Body"].read()
                    gz = b[:2] == b"\x1f\x8b"
                    try:
                        json.loads(gzip.decompress(b) if gz else b)
                        ok = "reads"
                    except Exception as e:
                        ok = f"stops ({type(e).__name__})"
                    hist.append(f"{v['LastModified'].isoformat()[:16]} {v['Size']:,} B {'gzip' if gz else 'plain'} {ok}")
            except Exception as e:
                hist.append(f"versions unread: {type(e).__name__}")
            r.log("      earlier versions, newest first: " + " | ".join(hist))
            if packed and how == "gzip" and verdict.startswith("reads"):
                r.log("      -> the document is sound; it is stored packed, and the monitor reads the packed bytes as text")

        if fails:
            for f in fails:
                r.fail(f)
        else:
            r.ok("read complete")


if __name__ == "__main__":
    main()
