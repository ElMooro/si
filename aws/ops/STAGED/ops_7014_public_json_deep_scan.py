"""ops 7014 - read-only: the operational folders a stranger can read, every file read whole for the shape of a secret.

ops 7013 counted what the bucket hands to a stranger outside data/ (35,708 keys in 161 folders, market data and
engine state almost all of it) and read three files a folder. It found one folder with a key-shaped field, and
thousands of error records, cached model answers and operational reports it had only sampled. This reads every
readable file in those folders whole (up to 8 MB each).

What is printed for a finding: the folder, how many files, the KIND of marker, and - so a false alarm can be told
from a real one - the NAME of the field (never its value), the host and parameter name of an address that carries a
key (never the key), the domain of an e-mail address (never the name before it). Nothing is written, deleted or
invoked. This report is committed to a public repository: no value found in any file is in it.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import fnmatch
import json
import re
import sys
import time
import zlib

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7014_public_json_deep_scan"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
ARN = "arn:aws:s3:::%s/" % LIVE
FOLDERS = ["backups/", "errors/", "llm-cache/", "ops/", "_ops/", "aws/", "_audit/", "config/", "system-events/", "telegram/", "state/", "tools/", "bot/", "secretary/", "khalid/",
           "learning/", "signals/", "_health/", "portfolio/", "reports/", "calibration/versions/", "discovery/", "deploy/", "js/"]
MAX_FILE, MAX_KEYS, MAX_LISTED, BUDGET = 4 << 20, 9000, 60000, 420
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I), "<uuid>"), (re.compile(r"\d{9,}"), "#")]
COUNTED = [
    ("aws access key id", re.compile(rb"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("private key block", re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("bearer token", re.compile(rb"Bearer\s+[A-Za-z0-9._~+/-]{24,}")),
    ("json web token", re.compile(rb"eyJ[A-Za-z0-9_-]{12,}\.eyJ[A-Za-z0-9_-]{12,}")),
    ("stripe secret", re.compile(rb"\b(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}|\bwhsec_[A-Za-z0-9]{16,}")),
    ("stripe customer id", re.compile(rb"\bcus_[A-Za-z0-9]{10,}\b")),
    ("telegram bot token", re.compile(rb"\b\d{8,10}:[A-Za-z0-9_-]{35}\b")),
    ("slack token", re.compile(rb"\bxox[abprs]-[A-Za-z0-9-]{10,}")),
    ("github token", re.compile(rb"\b(?:ghp|gho|ghs|ghu)_[A-Za-z0-9]{30,}|\bgithub_pat_[A-Za-z0-9_]{30,}")),
    ("telegram chat id field", re.compile(rb'"chat_?id"\s*:\s*"?-?\d{6,}', re.I)),
]
FIELD = re.compile(rb'"([A-Za-z0-9_.-]{0,40}(?:api[_-]?key|apikey|access[_-]?key|private[_-]?key|client[_-]?secret|token|secret|password|passwd|authorization|credential)[A-Za-z0-9_.-]{0,40})"\s{0,4}:\s{0,4}"([^"\s]{12,400})"', re.I)
FIELD_ENV = re.compile(rb'"([A-Z][A-Z0-9_]{0,60}_(?:KEY|TOKEN|SECRET|PASSWORD|PASS|PWD|DSN|WEBHOOK))"\s{0,4}:\s{0,4}"([^"\s]{8,400})"')      # the way a Lambda's environment is written
# Both are looked for from an anchor (the "=" of a parameter, the sign of an address) and a short window around it:
# a pattern that may start anywhere in a megabyte of unbroken letters is quadratic, and the first run of this op hung on it.
PARAM = re.compile(rb"[?&]((?:api[_-]?key|apikey|token|access_token|key|auth|secret)[A-Za-z_]{0,20})=([A-Za-z0-9._-]{12,200})", re.I)
HOST = re.compile(rb"https?://([A-Za-z0-9.-]{1,120})[^\s\"'<>]{0,400}$")
AT = re.compile(rb"\x40([A-Za-z0-9-]{1,63}(?:\.[A-Za-z0-9-]{1,63}){0,4}\.[A-Za-z]{2,24})")
LOCAL = re.compile(rb"[A-Za-z0-9._%+-]{2,64}$")
IMAGE = re.compile(rb"\.(?:png|jpe?g|gif|svg|webp|css|js)$", re.I)
SECRET = {"aws access key id", "private key block", "bearer token", "json web token", "stripe secret", "telegram bot token", "slack token", "github token"}
# a value that is plainly not a secret: a placeholder, a masked value, a name, a path, a time
HARMLESS = re.compile(rb"^(?:\*+|x+|<[^>]*>|\$\{?[A-Z_]+\}?|REDACTED|redacted|None|null|true|false|[A-Za-z_]+|\d{4}-\d{2}-\d{2}.*|/[\w/.-]+|arn:aws:[\w:/.-]+|ssm:.*|(?:resolve|secretsmanager|parameter)[:/].*)$")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def listed(x):
    return x if isinstance(x, list) else [x]


def hit(key, patterns):
    return any(fnmatch.fnmatchcase(key, p.replace("[", "[[]")) for p in patterns)


def group_of(key):
    parts = key.split("/")
    if len(parts) == 1:
        return "(root)"
    return parts[0] + "/" if len(parts) == 2 else "%s/%s/" % (parts[0], parts[1])


def shape(value):
    """What kind of thing a value is, without the value: its length and the classes of character in it."""
    kinds = "".join(k for k, pat in (("a", rb"[a-z]"), ("A", rb"[A-Z]"), ("9", rb"\d"), ("-", rb"[^A-Za-z0-9]")) if re.search(pat, value))
    return "%d chars [%s]" % (len(value), kinds)


def scan(body):
    out = {"counted": Counter(), "fields": Counter(), "addr": Counter(), "domains": Counter()}
    for name, pat in COUNTED:
        c = len(pat.findall(body))
        if c:
            out["counted"][name] += c
    seen = set()
    for pat in (FIELD, FIELD_ENV):
        for m in pat.finditer(body):
            if m.start() in seen or HARMLESS.match(m.group(2)):
                continue
            seen.add(m.start())
            out["fields"][(m.group(1).decode("ascii", "replace"), shape(m.group(2)))] += 1
    for m in PARAM.finditer(body):
        h = HOST.search(body, max(0, m.start() - 520), m.start())
        out["addr"][((h.group(1).decode("ascii", "replace").lower() if h else "(no host before it)"), m.group(1).decode("ascii", "replace").lower())] += 1
    for m in AT.finditer(body):
        if LOCAL.search(body, max(0, m.start() - 64), m.start()) and not IMAGE.search(m.group(0)):
            out["domains"][m.group(1).decode("ascii", "replace").lower()] += 1
    return out


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION, config=Config(max_pool_connections=32))
    t0 = time.time()
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        r.heading("7014 - the operational folders a stranger can read, every file read whole (read-only)")
        pol = json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])
        say("the bucket policy is %d bytes of the 20,480 a policy may be; %d statements" % (len(json.dumps(pol, separators=(",", ":"))), len(pol.get("Statement") or [])))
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

        def public(key):
            return hit(key, allow) and not hit(key, deny)

        keys, token = [], None
        while True:                               # the bucket's root
            kw = {"Bucket": LIVE, "Delimiter": "/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            keys += [(o["Key"], o["Size"], o["LastModified"].strftime("%Y-%m-%d")) for o in page.get("Contents") or [] if public(o["Key"])]
            token = page.get("NextContinuationToken")
            if not token:
                break
        capped = []
        for top in FOLDERS:
            n, seen, token = 0, 0, None
            while True:
                kw = {"Bucket": LIVE, "Prefix": top, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                for o in page.get("Contents") or []:
                    seen += 1
                    if public(o["Key"]):
                        keys.append((o["Key"], o["Size"], o["LastModified"].strftime("%Y-%m-%d")))
                        n += 1
                token = page.get("NextContinuationToken")
                if not token:
                    break
                if n >= MAX_KEYS or seen >= MAX_LISTED:
                    capped.append(top)
                    break
        say("files a stranger can read in the bucket's root and in %d operational folders: %d (%.1f MB)%s" % (len(FOLDERS), len(keys), sum(k[1] for k in keys) / 1e6, (" | not all listed in: %s" % capped) if capped else ""))

        def one(item):
            key, size, day = item
            if time.time() - t0 > BUDGET:
                return key, size, day, None
            try:
                kw = {"Bucket": LIVE, "Key": key}
                if size > MAX_FILE:
                    kw["Range"] = "bytes=0-%d" % (MAX_FILE - 1)
                body = s3.get_object(**kw)["Body"].read()
                if body[:2] == b"\x1f\x8b":
                    try:
                        body = zlib.decompressobj(31).decompress(body, 32 << 20)
                    except Exception:         # noqa: BLE001
                        pass
                res = scan(body)
                if key.startswith("backups/"):    # what kind of backup it is: the names of its parts, never what they hold
                    try:
                        doc = json.loads(body)
                        top = sorted(doc)[:30] if isinstance(doc, dict) else ["(a list of %d)" % len(doc)]
                        inner = doc[top[0]] if isinstance(doc, dict) and top else (doc[0] if isinstance(doc, list) and doc else None)
                        res["structure"] = {"top": top, "n": len(doc), "inside_the_first": sorted(inner)[:30] if isinstance(inner, dict) else type(inner).__name__}
                    except Exception as exc:  # noqa: BLE001
                        res["structure"] = {"not json": type(exc).__name__}
                return key, size, day, res
            except Exception:                 # noqa: BLE001
                return key, size, day, None
        groups = defaultdict(lambda: {"files": 0, "bytes": 0, "unread": 0, "counted": Counter(), "fields": Counter(), "addr": Counter(), "domains": Counter(), "marked_files": 0, "secret_files": 0, "newest": "", "oldest": "9999"})
        with ThreadPoolExecutor(max_workers=24) as ex:
            for key, size, day, res in ex.map(one, keys):
                g = groups[group_of(key) if "/" in key else "(root) " + key]
                g["files"] += 1
                g["bytes"] += size
                g["newest"], g["oldest"] = max(g["newest"], day), min(g["oldest"], day)
                if res is None:
                    g["unread"] += 1
                    continue
                for k in ("counted", "fields", "addr", "domains"):
                    g[k].update(res[k])
                if res.get("structure"):
                    g.setdefault("structures", []).append((size, day, res["structure"], bool(res["fields"] or res["addr"] or (set(res["counted"]) & SECRET))))
                if res["counted"] or res["fields"] or res["addr"]:
                    g["marked_files"] += 1
                if (set(res["counted"]) & SECRET) or res["fields"] or res["addr"]:
                    g["secret_files"] += 1
        say("read in %.0f s; files that could not be read: %d" % (time.time() - t0, sum(g["unread"] for g in groups.values())))

        r.section("1. Folders where a file carries a secret-shaped value")
        hot = sorted(k for k, g in groups.items() if g["secret_files"])
        if not hot:
            say("none")
        for k in hot:
            g = groups[k]
            say("%s: %d of %d files (%s to %s)" % (k, g["secret_files"], g["files"], g["oldest"], g["newest"]))
            for name, c in sorted(g["counted"].items()):
                if name in SECRET:
                    say("    %s x%d" % (name, c))
            for (field, shp), c in sorted(g["fields"].items(), key=lambda kv: -kv[1])[:40]:
                say("    a field named %r holds a value of %s, x%d" % (field, shp, c))
            for (host, param), c in sorted(g["addr"].items(), key=lambda kv: -kv[1])[:40]:
                say("    an address at %s carries %s=<a value>, x%d" % (host, param, c))

        for k in sorted(groups):
            for size, day, st, marked in groups[k].get("structures", []):
                say("%s a file of %.1f MB written %s%s: %s" % (k, size / 1e6, day, " (the one with the secret-shaped value)" if marked else "", json.dumps(st)[:900]))

        r.section("2. Personal-shaped: e-mail domains, chat ids, customer ids (the name before the sign is never read out)")
        for k in sorted(groups):
            g = groups[k]
            bits = []
            if g["domains"]:
                bits.append("addresses at " + ", ".join("%s x%d" % (d, c) for d, c in g["domains"].most_common(8)))
            for name in ("telegram chat id field", "stripe customer id"):
                if g["counted"].get(name):
                    bits.append("%s x%d" % (name, g["counted"][name]))
            if bits:
                say("%-44s %5d files | %s" % (k, g["files"], " | ".join(bits)))

        r.section("3. Every folder read")
        for k in sorted(groups, key=lambda k: -groups[k]["files"]):
            g = groups[k]
            say("%-44s %5d files, %8.1f MB, %s to %s | secret-shaped in %d" % (k, g["files"], g["bytes"] / 1e6, g["oldest"], g["newest"], g["secret_files"]))
        r.kv(files=len(keys), folders=len(groups), folders_with_a_secret_shape=len(hot), files_with_a_secret_shape=sum(g["secret_files"] for g in groups.values()))
        r.ok("read-only: nothing written, deleted or invoked; no value from any file is in this report")


if __name__ == "__main__":
    main()
