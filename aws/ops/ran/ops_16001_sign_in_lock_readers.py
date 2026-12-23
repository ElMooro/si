"""ops 16001 - read-only: who reads the live bucket without an identity today, before the sign-in goes on.

Reads the bucket's own access log for the last day (a bounded sample of its files) and counts the anonymous reads by
kind of caller, folder and answer; checks that the owner list at the site's Worker names one account; and says which
execution roles the functions run under. Nothing is changed. Findings are committed encrypted (checks/sealed_report.py)."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import ipaddress
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
REGION, BUCKET = "us-east-1", "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
LINE = re.compile(r'^\S+ \S+ \[[^\]]+\] (\S+) (\S+) \S+ (\S+) (\S+) "([^"]*)" (\S+) (\S+) (\S+) \S+ \S+ \S+ "([^"]*)" "([^"]*)"')


def get(url, headers=None):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "justhodl-ops", **(headers or {})}), timeout=60) as f:
        return json.loads(f.read())


def nets():
    out = []
    try:
        for p in get("https://ip-ranges.amazonaws.com/ip-ranges.json")["prefixes"]:
            if p["service"] == "AMAZON":
                out.append((ipaddress.ip_network(p["ip_prefix"]), "aws"))
    except Exception:
        pass
    try:
        for p in get("https://api.cloudflare.com/client/v4/ips")["result"]["ipv4_cidrs"]:
            out.append((ipaddress.ip_network(p), "cloudflare"))
    except Exception:
        pass
    try:
        for p in get("https://api.github.com/meta")["actions"]:
            if ":" not in p:
                out.append((ipaddress.ip_network(p), "runner"))
    except Exception:
        pass
    by = {}
    for n, k in out:
        by.setdefault(int(n.network_address) >> 24, []).append((int(n.network_address), int(n.netmask), k))
    return by


def where(ip, by, seen):
    if ip not in seen:
        try:
            v = int(ipaddress.ip_address(ip))
            hits = [k for a, m, k in by.get(v >> 24, []) if v & m == a] if "." in ip else []
        except ValueError:
            hits = []
        seen[ip] = "cloudflare" if "cloudflare" in hits else "aws" if "aws" in hits else "runner" if "runner" in hits else ("v6" if ":" in ip else "elsewhere")
    return seen[ip]


def readers(k, s3):
    k.section("anonymous reads of the bucket")
    cfg = s3.get_bucket_logging(Bucket=BUCKET)["LoggingEnabled"]
    tb, tp = cfg["TargetBucket"], cfg["TargetPrefix"]
    fmt = cfg.get("TargetObjectKeyFormat") or {}
    k.log("log prefix style %s" % (list(fmt) or "simple"))
    now = datetime.now(timezone.utc)
    keys = []
    for h in range(1, 27):
        d = now - timedelta(hours=h)
        for pre in ([tp + d.strftime("%Y-%m-%d-%H-")] if "PartitionedPrefix" not in fmt else [
                "%s857687956942/%s/%s/%s" % (tp, REGION, BUCKET, d.strftime("%Y/%m/%d/%Y-%m-%d-%H-"))]):
            got = [o["Key"] for o in s3.list_objects_v2(Bucket=tb, Prefix=pre, MaxKeys=1000).get("Contents", [])]
            step = max(1, len(got) // 60)
            keys += got[::step]
    k.log("%d log files read, spread over 26 hours" % len(keys))
    by, seen = nets(), {}
    who, folders, status, elsewhere, total = Counter(), Counter(), Counter(), Counter(), Counter()
    def one(key):
        return s3.get_object(Bucket=tb, Key=key)["Body"].read().decode("utf-8", "replace")
    with ThreadPoolExecutor(16) as ex:
        for text in ex.map(one, keys):
            for ln in text.splitlines():
                m = LINE.match(ln)
                if not m:
                    total["unread"] += 1
                    continue
                ip, req, op, key, uri, st, err, nbytes, ref, ua = m.groups()
                if "OBJECT" not in op or "GET" not in op and "HEAD" not in op:
                    continue
                total["reads"] += 1
                if req != "-":
                    continue
                total["anonymous"] += 1
                w = where(ip, by, seen)
                fam = re.sub(r"[\d.]+", "#", ua)[:70]
                who[(w, fam)] += 1
                status[(w, st)] += 1
                parts = key.split("/")
                folders[(w, "/".join(parts[:2 if parts[0] == "data" and len(parts) > 2 else 1]) if len(parts) > 1 else "(root)")] += 1
                if w in ("elsewhere", "v6", "runner"):
                    elsewhere[(w, fam[:44], ref[:46], key[:70])] += 1
    k.log("totals %s, %d different anonymous addresses" % (dict(total), len(seen)))
    for name, c, n in (("by caller", who, 45), ("by answer", status, 25), ("by folder", folders, 60), ("outside AWS and Cloudflare", elsewhere, 70)):
        k.section(name)
        for x, v in c.most_common(n):
            k.log("%d %s" % (v, " | ".join(map(str, x))))


def owner(k, ssm):
    k.section("owner account")
    tok = ssm.get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    users = get(PROXY + "/admin/users", {"X-JH-Service-Token": tok})
    users = users.get("users") or users.get("rows") or []
    own = get(PROXY + "/admin/owner", {"X-JH-Service-Token": tok})
    mail = [e.lower() for e in own.get("owner_emails") or []]
    ids = own.get("owner_uids") or []
    by_mail = [u for u in users if (u.get("email") or "").lower() in mail]
    k.log("accounts matching the owner address: %d (ways in: %s); the extra owner id is that same account: %s" % (
        len(by_mail), [u.get("provider") for u in by_mail], bool(ids) and all(i in [u["id"] for u in by_mail] for i in ids)))
    k.log("the extra owner id exists among the accounts: %s" % [i in [u["id"] for u in users] for i in ids])


def roles(k, lam):
    k.section("execution roles")
    c = Counter(f["Role"].split("/")[-1] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"])
    for r, n in c.most_common(25):
        k.log("%d functions run as %s" % (n, r))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report, scrub
    from sealed_report import seal

    class Kept:
        lines = []
        def section(self, t): self.lines.append("## " + t)
        def log(self, t): self.lines.append(str(t))
    k, stopped = Kept(), []
    s3 = boto3.client("s3", region_name=REGION, config=Config(max_pool_connections=20, retries={"max_attempts": 8}))
    with report("ops_16001_sign_in_lock_readers") as r:
        r.heading("ops 16001 - who reads the bucket without an identity (read-only)")
        for name, f in (("readers", lambda: readers(k, s3)), ("owner", lambda: owner(k, boto3.client("ssm", region_name=REGION))), ("roles", lambda: roles(k, boto3.client("lambda", region_name=REGION)))):
            try:
                f()
            except Exception as e:
                stopped.append(name)
                k.log("%s stopped: %s %s" % (name, type(e).__name__, str(e)[:160]))
        r.lines.append("```\n" + seal(scrub("\n".join(k.lines))) + "```\n")
        r.log("%d lines sealed; nothing changed" % len(k.lines))
        if stopped:
            r.fail("parts that could not run: %s" % stopped)
            sys.exit(1)
        r.ok("read")


if __name__ == "__main__":
    main()
