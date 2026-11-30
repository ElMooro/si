#!/usr/bin/env python3
"""ops 7111 - OpenFIGI moves its API to new IP addresses on 2026-12-01: is anything of ours tied to the old ones? (READ-ONLY)

Khalid, 2026-11-30 (a notice from OpenFIGI, "Update this"): the Mapping / Search API moves from 69.187.80.14 to
69.187.80.97 and the Filter API from 69.187.27.14 to 69.187.27.102. A client that reaches OpenFIGI by its name
(api.openfigi.com) follows the move by itself; one that allows or stores the addresses must be changed.

This op reads, and changes nothing:
  1. the repo: any of the four addresses, or any 69.187.x.x, in any file; which engines reach OpenFIGI and by what
  2. those engines' functions: are they inside a private network (only there can an address rule stop them); does any
     setting of theirs hold an address (names of settings and yes / no only - never a value)
  3. the account's network rules: security groups, network ACLs, prefix lists, route tables, network firewalls, web
     ACL address sets, DNS forwarding rules and DNS firewall lists, private DNS zones - anything naming 69.187.x.x or
     openfigi
  4. the parameter store: parameters named for OpenFIGI (names and types only; no value is read)
  5. what api.openfigi.com answers to now, from the runner: the addresses its name gives, the address that answered,
     and ONE anonymous request (no key is used)
  6. the engines' logs for the last 36 hours: lines about OpenFIGI that speak of a failure (counts only)
Run it again after the move: section 5 then shows the new addresses answering. It starts no engine.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import http.client
import json
import os
import re
import socket
import ssl
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7111_openfigi_ip_change_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
OLD = {"69.187.80.14": "Mapping / Search", "69.187.27.14": "Filter"}
NEW = {"69.187.80.97": "Mapping / Search", "69.187.27.102": "Filter"}
NET = re.compile(r"\b69\.187\.\d{1,3}\.\d{1,3}\b")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]
SKIP_DIRS = {".git", "node_modules", "__pycache__"}
UTC = timezone.utc


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    now = datetime.now(UTC)
    fails, unread = [], []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def tried(what, fn):
            """A reading the runner may not be allowed: said plainly, never passed over in silence."""
            try:
                return fn()
            except Exception as exc:                 # noqa: BLE001
                unread.append(what)
                say("NOT READ - %s: %s" % (what, type(exc).__name__ + " " + str(exc)[:140]))
                return None

        r.heading("7111 - OpenFIGI's new addresses (2026-12-01): is anything of ours tied to the old ones? %s (read-only)" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------------------------------------ 1. the repo
        r.section("1. The repo")
        hits, files, engines, urls = Counter(), 0, Counter(), Counter()
        me = Path(__file__).resolve()
        for base, dirs, names in os.walk(ROOT):
            dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
            rel = Path(base).relative_to(ROOT).as_posix()
            if rel.startswith("aws/ops/reports"):
                dirs[:] = []
                continue
            for n in names:
                p = Path(base) / n
                if p.resolve() == me or n.endswith((".png", ".jpg", ".gz", ".zip", ".woff", ".woff2", ".ico", ".pdf")):
                    continue
                try:
                    if p.stat().st_size > 6_000_000:
                        continue
                    text = p.read_text(encoding="utf-8", errors="ignore")
                except Exception:                    # noqa: BLE001
                    continue
                files += 1
                found = NET.findall(text)
                if found and "docs/audit" not in rel and "AUTONOMY" not in n:
                    hits[(rel + "/" + n).lstrip("./")] += len(found)
                if "openfigi" in text.lower():
                    for u in re.findall(r"https?://[A-Za-z0-9.\-]*openfigi[A-Za-z0-9./\-]*", text):
                        urls[u.rstrip("/.")] += 1
                    m = re.match(r"aws/lambdas/([^/]+)/source", rel)
                    if m and n.endswith(".py"):
                        engines[m.group(1)] += 1
        say("%d text files read; files that name an address in 69.187.x.x: %s" % (files, dict(hits) or "none"))
        check(not hits, "no file of the repo holds any of the four addresses, or any address of OpenFIGI's range")
        say("every address the code uses for OpenFIGI: %s" % dict(urls.most_common()))
        check(bool(urls) and all(re.match(r"https?://([a-z0-9\-]+\.)*openfigi\.com(/|$)", u, re.I) for u in urls), "OpenFIGI is reached by its name only (api.openfigi.com), as OpenFIGI recommends")
        say("engines whose own source names OpenFIGI: %s" % sorted(engines))

        # ----------------------------------------------------------------------------------------- 2. the functions
        r.section("2. The functions that reach it")
        lam = boto3.client("lambda", region_name=REGION)
        in_vpc, total = [], 0
        for page in lam.get_paginator("list_functions").paginate():
            for f in page.get("Functions") or []:
                total += 1
                if (f.get("VpcConfig") or {}).get("VpcId"):
                    in_vpc.append(f["FunctionName"])
        say("functions in the account: %d; inside a private network (a VPC): %d %s" % (total, len(in_vpc), in_vpc[:12]))
        callers_in_vpc = []
        for fn in sorted(engines):
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
            except Exception as exc:                 # noqa: BLE001
                say("%-34s not a function in the account (%s)" % (fn, type(exc).__name__))
                continue
            env = ((cfg.get("Environment") or {}).get("Variables")) or {}
            named = sorted(k for k in env if re.search(r"figi", k, re.I))
            holds = sorted(k for k, v in env.items() if NET.search(str(v)) or (re.search(r"figi", k, re.I) and re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", str(v))))
            vpc = (cfg.get("VpcConfig") or {}).get("VpcId")
            if vpc:
                callers_in_vpc.append(fn)
            say("%-34s private network: %s; settings named for OpenFIGI: %s; settings holding an address: %s" % (fn, "yes" if vpc else "no", named or "none", holds or "none"))
            check(not holds, "%s keeps no address of OpenFIGI in its settings" % fn)
        check(not callers_in_vpc, "no function that reaches OpenFIGI runs inside a private network: none of them is behind an address rule (%s)" % (callers_in_vpc or "none"))

        # ------------------------------------------------------------------------------------- 3. the network rules
        r.section("3. The account's network rules")
        ec2 = boto3.client("ec2", region_name=REGION)

        def groups():
            n, found = 0, []
            for page in ec2.get_paginator("describe_security_groups").paginate():
                for g in page.get("SecurityGroups") or []:
                    n += 1
                    for way, rules in (("out", g.get("IpPermissionsEgress") or []), ("in", g.get("IpPermissions") or [])):
                        for rule in rules:
                            for rng in rule.get("IpRanges") or []:
                                if NET.search(str(rng.get("CidrIp"))) or str(rng.get("CidrIp", "")).startswith("69.187."):
                                    found.append((g.get("GroupId"), way, rng.get("CidrIp")))
            return n, found
        got = tried("security groups", groups)
        if got:
            check(not got[1], "security groups: %d read, none names an OpenFIGI address %s" % (got[0], got[1] or ""))

        def acls():
            n, found = 0, []
            for page in ec2.get_paginator("describe_network_acls").paginate():
                for a in page.get("NetworkAcls") or []:
                    n += 1
                    found += [(a.get("NetworkAclId"), e.get("CidrBlock")) for e in a.get("Entries") or [] if str(e.get("CidrBlock", "")).startswith("69.187.")]
            return n, found
        got = tried("network ACLs", acls)
        if got:
            check(not got[1], "network ACLs: %d read, none names an OpenFIGI address %s" % (got[0], got[1] or ""))

        def prefix_lists():
            n, found = 0, []
            for page in ec2.get_paginator("describe_managed_prefix_lists").paginate():
                for p in page.get("PrefixLists") or []:
                    if str(p.get("OwnerId")) == "AWS":
                        continue
                    n += 1
                    for e in ec2.get_managed_prefix_list_entries(PrefixListId=p["PrefixListId"]).get("Entries") or []:
                        if str(e.get("Cidr", "")).startswith("69.187."):
                            found.append((p.get("PrefixListName"), e.get("Cidr")))
            return n, found
        got = tried("our own prefix lists", prefix_lists)
        if got:
            check(not got[1], "prefix lists of our own: %d read, none names an OpenFIGI address %s" % (got[0], got[1] or ""))

        def routes():
            n, found = 0, []
            for page in ec2.get_paginator("describe_route_tables").paginate():
                for t in page.get("RouteTables") or []:
                    n += 1
                    found += [(t.get("RouteTableId"), x.get("DestinationCidrBlock")) for x in t.get("Routes") or [] if str(x.get("DestinationCidrBlock", "")).startswith("69.187.")]
            return n, found
        got = tried("route tables", routes)
        if got:
            check(not got[1], "route tables: %d read, none routes an OpenFIGI address apart %s" % (got[0], got[1] or ""))

        def firewalls():
            nf = boto3.client("network-firewall", region_name=REGION)
            return len(nf.list_firewalls().get("Firewalls") or []), len(nf.list_rule_groups(Scope="ACCOUNT").get("RuleGroups") or [])
        got = tried("network firewalls", firewalls)
        if got is not None:
            check(got[0] == 0, "network firewalls in the account: %d (rule groups of our own: %d)" % got)

        def waf_sets():
            n, found = 0, []
            for scope, region in (("REGIONAL", REGION), ("CLOUDFRONT", "us-east-1")):
                w = boto3.client("wafv2", region_name=region)
                for s in w.list_ip_sets(Scope=scope).get("IPSets") or []:
                    n += 1
                    addrs = w.get_ip_set(Name=s["Name"], Scope=scope, Id=s["Id"])["IPSet"].get("Addresses") or []
                    found += [(s["Name"], a) for a in addrs if str(a).startswith("69.187.")]
            return n, found
        got = tried("web ACL address sets", waf_sets)
        if got:
            check(not got[1], "web ACL address sets: %d read, none names an OpenFIGI address %s" % (got[0], got[1] or ""))

        def dns_rules():
            rr = boto3.client("route53resolver", region_name=REGION)
            rules = [x for x in rr.list_resolver_rules().get("ResolverRules") or [] if x.get("RuleType") != "RECURSIVE" or "figi" in str(x.get("DomainName", "")).lower()]
            named = [x.get("DomainName") for x in rules if "figi" in str(x.get("DomainName", "")).lower()]
            lists = rr.list_firewall_domain_lists().get("FirewallDomainLists") or []
            ours = [x.get("Name") for x in lists if not x.get("ManagedOwnerName")]
            return len(rules), named, len(ours)
        got = tried("DNS forwarding rules and DNS firewall lists", dns_rules)
        if got:
            check(not got[1], "DNS: %d forwarding rules, none for OpenFIGI's name %s; DNS firewall lists of our own: %d" % (got[0], got[1] or "", got[2]))

        def zones():
            r53 = boto3.client("route53")
            zs = [z for page in r53.get_paginator("list_hosted_zones").paginate() for z in page.get("HostedZones") or []]
            return len(zs), [z.get("Name") for z in zs if "figi" in str(z.get("Name", "")).lower()]
        got = tried("DNS zones", zones)
        if got:
            check(not got[1], "DNS zones of our own: %d, none answers for OpenFIGI's name %s" % (got[0], got[1] or ""))

        # ---------------------------------------------------------------------------------- 4. the parameter store
        r.section("4. The parameter store (names and types only; no value is read)")

        def params():
            ssm = boto3.client("ssm", region_name=REGION)
            out = []
            for page in ssm.get_paginator("describe_parameters").paginate(ParameterFilters=[{"Key": "Name", "Option": "Contains", "Values": ["figi"]}]):
                out += [(p.get("Name"), p.get("Type")) for p in page.get("Parameters") or []]
            return out
        got = tried("parameter names", params)
        if got is not None:
            say("parameters named for OpenFIGI: %s" % got)
            check(all(t == "SecureString" or not re.search(r"ip|addr|host|url|endpoint", n, re.I) for n, t in got), "the store keeps OpenFIGI's key and nothing that names an address or an endpoint")

        # -------------------------------------------------------------------------------- 5. what answers, right now
        r.section("5. What api.openfigi.com answers to, from the runner")
        addrs = sorted({a[4][0] for a in socket.getaddrinfo("api.openfigi.com", 443, proto=socket.IPPROTO_TCP)})
        say("the name gives: %s" % [(a, ("old " + OLD[a]) if a in OLD else ("new " + NEW[a]) if a in NEW else "neither listed in the notice") for a in addrs])
        peer = status = rows = first = None
        try:
            conn = http.client.HTTPSConnection("api.openfigi.com", 443, timeout=25, context=ssl.create_default_context())
            conn.connect()
            peer = conn.sock.getpeername()[0]
            conn.request("POST", "/v3/mapping", body=json.dumps([{"idType": "TICKER", "idValue": "IBM", "exchCode": "US"}]), headers={"Content-Type": "application/json", "User-Agent": "justhodl-ops/7111"})
            resp = conn.getresponse()
            status = resp.status
            body = json.loads(resp.read().decode("utf-8", "replace") or "null")
            data = (body[0].get("data") if isinstance(body, list) and body and isinstance(body[0], dict) else None) or []
            rows, first = len(data), (data[0].get("name"), data[0].get("ticker")) if data else None
            conn.close()
        except Exception as exc:                     # noqa: BLE001
            say("the request raised %s %s" % (type(exc).__name__, str(exc)[:120]))
        say("ONE anonymous mapping request (IBM, no key): answered by %s (%s); HTTP %s; %s rows; first %s" % (
            peer, ("the old address" if peer in OLD else "the NEW address" if peer in NEW else "an address the notice does not list"), status, rows, first))
        check(status == 200 and (rows or 0) >= 1, "OpenFIGI answers a request made by its name")
        moved = bool(peer in NEW or set(addrs) & set(NEW))
        say("the move has %s from where the runner stands" % ("happened" if moved else "not happened yet (the notice's date is 2026-12-01)"))

        # ----------------------------------------------------------------------------------------- 6. engines' logs
        r.section("6. The engines' logs, last 36 hours: lines about OpenFIGI that speak of a failure (counts only)")
        logs = boto3.client("logs", region_name=REGION)
        start = int((now - timedelta(hours=36)).timestamp() * 1000)
        bad_total = 0
        for fn in sorted(engines):
            def count(pattern, fn=fn):
                n = 0
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + fn, startTime=start, filterPattern=pattern, PaginationConfig={"MaxItems": 400}):
                    n += len(page.get("events") or [])
                return n
            got = tried("the log of " + fn, lambda: (count('"REPORT RequestId"'), count('?openfigi ?OpenFIGI ?figi'), count('"figi" "rror"') + count('"FIGI" "rror"') + count('"figi" "timed out"') + count('"figi" "URLError"')))
            if got:
                bad_total += got[2]
                say("%-34s runs %d; lines naming OpenFIGI %d; of them speaking of an error or a timeout %d" % (fn, got[0], got[1], got[2]))
        say("lines that speak of a failure reaching OpenFIGI, all engines: %d" % bad_total)

        def master():
            s3 = boto3.client("s3", region_name=REGION)
            obj = s3.get_object(Bucket=LIVE, Key="data/13f-security-master.json")
            raw = obj["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            rows_ = doc.get("rows") if isinstance(doc, dict) else None
            status_ = Counter((v or {}).get("status") for v in rows_.values()) if isinstance(rows_, dict) else Counter()
            return obj["LastModified"].astimezone(UTC).isoformat(timespec="minutes"), sum(status_.values()), dict(status_.most_common(6))
        got = tried("the 13F security master", master)
        if got:
            say("the security master OpenFIGI fills (data/13f-security-master.json): written %s; %d identities by status %s" % got)

        if unread:
            say("readings the runner was not allowed: %s" % unread)
        r.kv(failed_checks=len(fails), not_read=len(unread), name_gives=json.dumps(addrs), answered_by=peer, http=status, moved=moved, engines=len(engines))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
