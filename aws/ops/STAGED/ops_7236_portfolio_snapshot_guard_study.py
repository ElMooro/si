#!/usr/bin/env python3
"""ops 7236 - read only, re-runnable: why justhodl-portfolio-snapshot refuses every run.

Found by ops 7172 on 2026-12-03 22:04 UTC: the snapshot starts through its entry module and then stops with
"OrderingUnavailable: Snapshot retention conflicts with lifecycle expiry" - its own storage guard
(source/portfolio_snapshot_ordering.py), on record since at least 2026-10-26. The guard walks the bucket's lifecycle
rules and refuses when an enabled rule that expires objects (current or noncurrent) could reach the snapshot's key or
its history folder.

This op names the rule(s) the guard trips on, with the guard's own test, and says how long nothing has been written:

  A. every lifecycle rule of the bucket: id, state, the prefix the guard derives, what it expires, the guard's verdict;
  B. the snapshot's own objects: date of the current document, number of kept versions, number and newest date of the
     history folder (dates and counts only: no body is read);
  C. the engine's runs over the last days: runs a day and the guard's fixed refusal label (counts only).

Nothing is written; nothing is invoked; no document body is opened.
"""
from pathlib import Path
import re
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7236_portfolio_snapshot_guard_study"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-portfolio-snapshot"
KEY = "portfolio/snapshot.json"
ARCHIVE = "history/archive/feed/" + KEY + "/"
DAYS = 45
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{28,}\b"), "<long token>"),
         (re.compile(r"\b\d{12}\b"), "<account>")]
LABEL = re.compile(r"(OrderingUnavailable|SnapshotPublicationUnavailable|MirrorConflict): ([A-Za-z][A-Za-z /-]{3,70})")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def derived_prefix(row):
    """The prefix exactly as the engine's guard derives it (None = it cannot tell)."""
    if "Filter" in row and "Prefix" in row:
        return "AMBIGUOUS"
    filt = row.get("Filter", {"Prefix": row.get("Prefix", "")})
    if type(filt) is not dict:
        return "INVALID"
    inner = filt.get("And", {})
    prefix = filt.get("Prefix", inner.get("Prefix") if type(inner) is dict else None)
    if prefix is None and not filt:
        prefix = ""
    return prefix


def verdict(prefix):
    if prefix in ("AMBIGUOUS", "INVALID"):
        return "refused: filter %s" % prefix.lower()
    if type(prefix) is not str:
        return "CONFLICT: no explicit prefix (a tag or size filter alone)"
    if prefix == "":
        return "CONFLICT: the whole bucket"
    if KEY.startswith(prefix):
        return "CONFLICT: covers the snapshot's key"
    if ARCHIVE.startswith(prefix):
        return "CONFLICT: covers the snapshot's history folder"
    if prefix.startswith(ARCHIVE):
        return "CONFLICT: inside the snapshot's history folder"
    return "apart"


def expiry_of(row):
    out = []
    e = row.get("Expiration")
    if e:
        out.append("current after %s d" % e["Days"] if "Days" in e else "current on %s" % str(e.get("Date"))[:10] if "Date" in e
                   else "expired delete markers" if e.get("ExpiredObjectDeleteMarker") else "current (unspecified)")
    n = row.get("NoncurrentVersionExpiration")
    if n:
        out.append("noncurrent after %s d%s" % (n.get("NoncurrentDays"), ", newest %s kept" % n["NewerNoncurrentVersions"] if "NewerNoncurrentVersions" in n else ""))
    if row.get("AbortIncompleteMultipartUpload"):
        out.append("unfinished uploads")
    if row.get("Transitions") or row.get("NoncurrentVersionTransitions"):
        out.append("storage class moves")
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    with report(NAME) as r:
        r.heading("ops 7236 - the portfolio snapshot's storage guard: which lifecycle rule it refuses on (read only)")

        r.section("A. the bucket's lifecycle rules, with the guard's own test")
        conflicts, rules = [], []
        try:
            rules = s3.get_bucket_lifecycle_configuration(Bucket=BUCKET).get("Rules") or []
        except Exception as e:  # noqa: BLE001
            r.fail("lifecycle configuration not read: %s" % type(e).__name__)
        r.log("%d rules; the guard looks only at enabled rules that expire objects (current or noncurrent)" % len(rules))
        for row in rules:
            prefix = derived_prefix(row)
            expires = any(k in row for k in ("Expiration", "NoncurrentVersionExpiration"))
            state = row.get("Status")
            if state != "Enabled":
                said = "not looked at (disabled)"
            elif not expires:
                said = "not looked at (expires no object)"
            else:
                said = verdict(prefix)
            filt = row.get("Filter") if type(row.get("Filter")) is dict else {}
            extra = [k for k in ("Tag", "ObjectSizeGreaterThan", "ObjectSizeLessThan", "And") if k in filt]
            line = "%-52s %-8s prefix %-44s %s | %s%s" % (
                clean(str(row.get("ID"))[:52]), state, repr(prefix)[:44], "; ".join(expiry_of(row)) or "-", said,
                " | filter also carries %s" % ", ".join(extra) if extra else "")
            if said.startswith(("CONFLICT", "refused")):
                conflicts.append(clean(str(row.get("ID"))))
                r.fail(line)
            else:
                r.log("  " + line)
        if rules:
            (r.fail if conflicts else r.ok)("%d rule(s) trip the guard: %s" % (len(conflicts), ", ".join(conflicts) or "none"))

        r.section("B. the snapshot's own objects (dates and counts only)")
        newest_doc = None
        try:
            h = s3.head_object(Bucket=BUCKET, Key=KEY)
            newest_doc = h["LastModified"]
            r.log("current document: written %s (%d days ago)" % (newest_doc.isoformat()[:19], (now - newest_doc).days))
        except Exception as e:  # noqa: BLE001
            r.log("current document not read: %s" % type(e).__name__)
        try:
            n_versions, n_markers, oldest, newest = 0, 0, None, None
            for page in s3.get_paginator("list_object_versions").paginate(Bucket=BUCKET, Prefix=KEY, PaginationConfig={"MaxItems": 5000}):
                for v in page.get("Versions") or []:
                    if v["Key"] != KEY:
                        continue
                    n_versions += 1
                    oldest = min(oldest or v["LastModified"], v["LastModified"])
                    newest = max(newest or v["LastModified"], v["LastModified"])
                n_markers += sum(1 for v in page.get("DeleteMarkers") or [] if v["Key"] == KEY)
            r.log("kept versions of the document: %d (oldest %s, newest %s), delete markers %d" % (
                n_versions, str(oldest)[:10], str(newest)[:10], n_markers))
        except Exception as e:  # noqa: BLE001
            r.log("versions not listed: %s" % type(e).__name__)
        try:
            n, newest, oldest = 0, None, None
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=ARCHIVE, PaginationConfig={"MaxItems": 20000}):
                for o in page.get("Contents") or []:
                    n += 1
                    newest = max(newest or o["LastModified"], o["LastModified"])
                    oldest = min(oldest or o["LastModified"], o["LastModified"])
            r.log("history folder: %d objects (oldest %s, newest %s)" % (n, str(oldest)[:10], str(newest)[:10]))
        except Exception as e:  # noqa: BLE001
            r.log("history folder not listed: %s" % type(e).__name__)

        r.section("C. the engine's runs, last %d days (counts and the guard's fixed labels only)" % DAYS)
        by_day, labels, first_seen, last_seen = {}, {}, {}, {}
        try:
            pages = logs.get_paginator("filter_log_events").paginate(
                logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(days=DAYS)).timestamp() * 1000),
                filterPattern='?"REPORT RequestId" ?Unavailable ?MirrorConflict', PaginationConfig={"MaxItems": 6000})
            for page in pages:
                for e in page.get("events") or []:
                    day = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%Y-%m-%d")
                    m = e.get("message") or ""
                    if m.startswith("REPORT RequestId"):
                        by_day.setdefault(day, [0, 0])[0] += 1
                        continue
                    got = LABEL.search(m)
                    if not got or not m.startswith("[ERROR]"):
                        continue
                    label = clean(got.group(2).strip())
                    by_day.setdefault(day, [0, 0])[1] += 1
                    labels[label] = labels.get(label, 0) + 1
                    first_seen[label] = min(first_seen.get(label, day), day)
                    last_seen[label] = max(last_seen.get(label, day), day)
        except Exception as e:  # noqa: BLE001
            r.log("log not read: %s" % type(e).__name__)
        days = sorted(by_day)
        r.log("days with a run: %d of the last %d; runs %d; refusals %d" % (
            len(days), DAYS, sum(v[0] for v in by_day.values()), sum(v[1] for v in by_day.values())))
        clean_days = [d for d in days if by_day[d][0] and not by_day[d][1]]
        r.log("days with a run and no refusal: %d%s" % (len(clean_days), " (newest %s)" % clean_days[-1] if clean_days else ""))
        for label, n in sorted(labels.items(), key=lambda kv: -kv[1]):
            r.log("  %4d x %s (first %s, last %s in this window)" % (n, label, first_seen[label], last_seen[label]))
        for d in days[-7:]:
            r.log("  %s: %d runs, %d refusals" % (d, by_day[d][0], by_day[d][1]))

        r.kv(rules=len(rules), rules_that_trip_the_guard=len(conflicts),
             current_document=str(newest_doc)[:10] if newest_doc else "not read",
             refusals_in_window=sum(v[1] for v in by_day.values()))
        if conflicts:
            r.warn("the snapshot stays refused until these rules no longer reach its key or history folder: " + ", ".join(conflicts))


if __name__ == "__main__":
    main()
