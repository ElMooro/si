"""ops 7013 - read-only survey: what the bucket hands to a stranger outside the published data, and whether any of it
looks like it was meant to stay inside.

ops 7011 read the bucket policy: its public-read statement lists `*.json` and `*.html` beside forty folders, so every
key ending .json or .html is public wherever it is kept, unless another statement refuses outsiders. Khalid,
2026-11-28: "Do whats best for all 3" (the third: survey them).

What this does
  1. Reads the policy: the public patterns, and the statements that refuse anyone outside the account.
  2. Lists the bucket's top-level folders; for every folder but data/ (published by design, and most of the
     warehouse) lists up to CAP keys and counts, by second-level folder: keys, keys a stranger can read, bytes.
  3. Asks for a few of those keys from outside, without credentials, to see the policy answer as read.
  4. Reads the first 64 KB of a few files a folder (with the runner's own access) and looks for the SHAPE of things
     that should not be public: an address, a key, a token, a private key, an account or customer id.

What it never does: write, delete, invoke, or print what it found inside a file. A finding is a folder, a count and
the kind of marker. This report is committed to a public repository, so a folder with a marker is named without its
keys.
"""
from collections import Counter, defaultdict
from pathlib import Path
import fnmatch
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zlib

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7013_public_json_survey"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
ARN = "arn:aws:s3:::%s/" % LIVE
CAP, CAP_PUBLIC_FOLDER, BUDGET = 30000, 6000, 600
SNIFF, PER_GROUP, OUTSIDE_MAX = 65536, 3, 160
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I), "<uuid>"), (re.compile(r"\d{9,}"), "#")]
# the shape of what should not be public; the text that matched is never kept
MARKERS = [
    ("address", re.compile(rb"[A-Za-z0-9._%+-]{2,}\x40[A-Za-z0-9-]+\.[A-Za-z]{2,}")),
    ("aws access key id", re.compile(rb"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("private key block", re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("bearer token", re.compile(rb"Bearer\s+[A-Za-z0-9._~+/-]{24,}")),
    ("json web token", re.compile(rb"eyJ[A-Za-z0-9_-]{12,}\.eyJ[A-Za-z0-9_-]{12,}")),
    ("stripe secret", re.compile(rb"\b(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}|\bwhsec_[A-Za-z0-9]{16,}")),
    ("stripe customer id", re.compile(rb"\bcus_[A-Za-z0-9]{10,}\b")),
    ("telegram bot token", re.compile(rb"\b\d{8,10}:[A-Za-z0-9_-]{35}\b")),
    ("slack token", re.compile(rb"\bxox[abprs]-[A-Za-z0-9-]{10,}")),
    ("github token", re.compile(rb"\b(?:ghp|gho|ghs|ghu)_[A-Za-z0-9]{30,}|\bgithub_pat_[A-Za-z0-9_]{30,}")),
    ("a field named key / token / secret / password with a value", re.compile(rb'"[A-Za-z0-9_-]*(?:api[_-]?key|apikey|token|secret|password|passwd|authorization|credential)[A-Za-z0-9_-]*"\s*:\s*"[^"\s]{12,}"', re.I)),
    ("key in an address", re.compile(rb"[?&](?:api[_-]?key|apikey|token|access_token|key)=[A-Za-z0-9._-]{12,}", re.I)),
    ("iam role or policy", re.compile(rb"arn:aws:iam::\d{12}:(?:role|policy|user)/")),
    ("telegram chat id field", re.compile(rb'"chat_?id"\s*:\s*"?-?\d{6,}', re.I)),
]
SECRET = {"aws access key id", "private key block", "bearer token", "json web token", "stripe secret", "telegram bot token", "slack token", "github token",
          "a field named key / token / secret / password with a value", "key in an address"}
PERSONAL = {"address", "stripe customer id", "telegram chat id field"}
NAMES = re.compile(r"backup|iam|secret|token|credential|private|internal|account|billing|stripe|customer|user|auth|telegram|config|control|spend|cost|audit|secretary|portfolio|personal|email|mail|state|ledger|admin|owner", re.I)


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def listed(x):
    return x if isinstance(x, list) else [x]


def hit(key, patterns):
    return any(fnmatch.fnmatchcase(key, p.replace("[", "[[]")) for p in patterns)


def outside(key):
    url = "https://%s.s3.amazonaws.com/%s" % (LIVE, urllib.request.quote(key, safe="/"))
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 jh-ops", "Range": "bytes=0-0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except Exception as exc:                  # noqa: BLE001
        return "no answer (%s)" % type(exc).__name__


def group_of(key):
    parts = key.split("/")
    return parts[0] + "/" if len(parts) == 2 else "%s/%s/" % (parts[0], parts[1])


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    t0 = time.time()
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        r.heading("7013 - what a stranger can read outside the published data (read-only survey)")
        pol = json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])
        allow, deny = [], []
        for st in pol.get("Statement") or []:
            acts = listed(st.get("Action") or [])
            res = [x[len(ARN):] if x.startswith(ARN) else x for x in listed(st.get("Resource") or [])]
            reads = any(a in ("s3:GetObject", "s3:*", "s3:Get*") for a in acts)
            cond = json.dumps(st.get("Condition") or {})
            if st.get("Effect") == "Allow" and st.get("Principal") in ("*", {"AWS": "*"}) and reads:
                allow += res
            if st.get("Effect") == "Deny" and reads and ("aws:PrincipalAccount" in cond or "aws:PrincipalArn" in cond):
                deny += res
                say("refuses outsiders: %s, %d patterns" % (st.get("Sid"), len(res)))
        folders_public = sorted(p for p in allow if p.endswith("/*") and "*" not in p[:-1])
        say("public-read patterns: %d (%d whole folders; and *.json, *.html anywhere) | patterns refused to outsiders: %d" % (len(allow), len(folders_public), len(deny)))

        def public(key):
            return hit(key, allow) and not hit(key, deny)

        r.section("1. Top-level folders")
        tops, root_keys, token = [], [], None
        while True:
            kw = {"Bucket": LIVE, "Delimiter": "/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            tops += [p["Prefix"] for p in page.get("CommonPrefixes") or []]
            root_keys += [(o["Key"], o["Size"]) for o in page.get("Contents") or []]
            token = page.get("NextContinuationToken")
            if not token:
                break
        whole = [t for t in tops if t + "*" in allow]
        say("%d top-level folders, %d keys in the bucket's root | published as whole folders: %d (%s)" % (len(tops), len(root_keys), len(whole), " ".join(whole)))
        say("the others (%d): %s" % (len(tops) - len(whole), " ".join(t for t in tops if t not in whole)))

        groups = defaultdict(lambda: {"keys": 0, "public": 0, "bytes_public": 0, "refused": 0, "ext": Counter(), "samples": [], "more": False, "whole": False})
        for k, size in root_keys:               # a file in the bucket's root is its own line: its name is already in the public engine manifest
            g = groups["(root) " + k]
            g["keys"] += 1
            g["ext"][k.rsplit(".", 1)[-1].lower() if "." in k else "(none)"] += 1
            if public(k):
                g["public"] += 1
                g["bytes_public"] += size
                g["samples"].append(k)
            elif hit(k, allow):
                g["refused"] += 1
        requests, stopped = 0, None
        for top in tops:
            if top == "data/":
                continue
            cap = CAP_PUBLIC_FOLDER if top in whole else CAP
            n, token, more = 0, None, False
            while True:
                if time.time() - t0 > BUDGET:
                    stopped = top
                    break
                kw = {"Bucket": LIVE, "Prefix": top, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                requests += 1
                for o in page.get("Contents") or []:
                    k = o["Key"]
                    n += 1
                    g = groups[group_of(k)]
                    g["whole"] = top in whole
                    g["keys"] += 1
                    name = k.rsplit("/", 1)[-1]
                    g["ext"][re.sub(r"^.*?((?:\.[A-Za-z0-9]{1,6}){1,2})$", r"\1", name).lower() if "." in name else "(none)"] += 1
                    if public(k):
                        g["public"] += 1
                        g["bytes_public"] += o["Size"]
                        if len(g["samples"]) < 12 and o["Size"] > 2:
                            g["samples"].append(k)
                    elif hit(k, allow):
                        g["refused"] += 1
                token = page.get("NextContinuationToken")
                if not token:
                    break
                if n >= cap:
                    more = True
                    break
            if more:
                for gname, g in groups.items():
                    if gname.startswith(top):
                        g["more"] = True
            if stopped:
                break
        say("listed with %d requests in %.0f s%s" % (requests, time.time() - t0, (" - time ran out at %s; folders after it were not listed" % stopped) if stopped else ""))

        r.section("2. What a stranger can read, by folder (outside data/)")
        pub = {k: g for k, g in groups.items() if g["public"]}
        tot_keys, tot_pub = sum(g["keys"] for g in groups.values()), sum(g["public"] for g in groups.values())
        say("keys counted: %d | readable from outside: %d in %d folders (%.1f GB) | matched a public pattern but refused to outsiders by another statement: %d" % (
            tot_keys, tot_pub, len(pub), sum(g["bytes_public"] for g in pub.values()) / 1e9, sum(g["refused"] for g in groups.values())))

        r.section("3. Asked from outside, and read from inside for the shape of what should not be public")
        asked, findings, quiet = 0, [], []
        codes = Counter()
        for gname in sorted(pub, key=lambda k: (not NAMES.search(k), -pub[k]["public"])):
            g = pub[gname]
            picks = g["samples"][:PER_GROUP]
            marks, read = Counter(), 0
            for key in picks:
                if time.time() - t0 > BUDGET + 240:
                    break
                if asked < OUTSIDE_MAX and (read == 0):
                    st = outside(key)
                    asked += 1
                    codes[st] += 1
                    g.setdefault("outside", []).append(st)
                try:
                    body = s3.get_object(Bucket=LIVE, Key=key, Range="bytes=0-%d" % (SNIFF - 1))["Body"].read()
                except Exception:             # noqa: BLE001
                    continue
                read += 1
                if body[:2] == b"\x1f\x8b":            # gzipped: read what the first 64 KB open to
                    try:
                        body = zlib.decompressobj(31).decompress(body, 1 << 20)
                    except Exception:         # noqa: BLE001
                        pass
                for name, pat in MARKERS:
                    c = len(pat.findall(body))
                    if c:
                        marks[name] += c
            g["marks"], g["read"] = marks, read
            (findings if (set(marks) & (SECRET | PERSONAL)) or "iam role or policy" in marks else quiet).append(gname)
        say("asked for %d keys from outside without credentials: %s" % (asked, dict(codes)))
        mismatch = [k for k, g in pub.items() if any(st not in (200, 206) for st in g.get("outside", []))]
        say("folders the policy calls public but the bucket refused from outside: %s" % (mismatch or "none"))

        r.section("4. Folders a stranger can read where a file carries the shape of a secret or of personal data")
        say("(a folder is named, never a key or what was found in it; counts are over the first 64 KB of up to %d files a folder)" % PER_GROUP)
        if not findings:
            say("none")
        for gname in sorted(findings, key=lambda k: (not (set(pub[k]["marks"]) & SECRET), k)):
            g = pub[gname]
            kind = "SECRET-SHAPED" if set(g["marks"]) & SECRET else ("personal" if set(g["marks"]) & PERSONAL else "infrastructure")
            say("%-13s %-46s %6d readable (%s)%s | files read %d | %s" % (kind, gname, g["public"], "whole folder published" if g["whole"] else "by .json / .html", " +more" if g["more"] else "", g["read"],
                                                                      ", ".join("%s x%d" % (k, v) for k, v in sorted(g["marks"].items()))))

        r.section("5. The other folders a stranger can read (no such shape in the files read)")
        for gname in sorted(quiet, key=lambda k: -pub[k]["public"]):
            g = pub[gname]
            ex = [s.rsplit("/", 1)[-1] for s in g["samples"][:2]]
            say("%-46s %7d readable of %7d%s, %8.1f MB (%s) | %s | e.g. %s" % (gname, g["public"], g["keys"], "+" if g["more"] else "", g["bytes_public"] / 1e6, "whole folder" if g["whole"] else "by suffix",
                                                                     ", ".join("%s %d" % (k, v) for k, v in g["ext"].most_common(3)), "; ".join(ex)))
        r.section("6. Folders that match a public pattern only in part or not at all")
        closed = sorted((k, g) for k, g in groups.items() if not g["public"])
        say("%d folders with nothing a stranger can read: %s" % (len(closed), " ".join("%s(%d%s)" % (k, g["keys"], "+" if g["more"] else "") for k, g in closed)[:3000]))
        r.kv(top_folders=len(tops), keys_counted=tot_keys, readable_from_outside=tot_pub, folders_readable=len(pub), folders_with_a_marker=len(findings),
             secret_shaped=sum(1 for k in findings if set(pub[k]["marks"]) & SECRET), asked_outside=asked, stopped=stopped or "")
        r.ok("read-only: nothing written, deleted or invoked; no key and no content of a marked file is in this report")


if __name__ == "__main__":
    main()
