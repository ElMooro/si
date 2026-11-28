"""ops 7016 - two folders that are for the engines only are refused to anyone outside the account.

The survey (ops 7013, 7014) read every file a stranger can read in the bucket's root and its operational folders:
5,023 files, 35.7 thousand keys counted outside data/. One carries a secret-shaped value: a file under backups/
written 2026-08-01, a copy of one function's settings, holds a FRED API key (and the address of an OpenSearch
domain, with a dump of it beside). The bucket serves every key ending .json to anyone who asks for it by name.

Khalid, 2026-11-28 10:20 CT: "Do whats best for all 3".

What this does
  1. Says, by comparing fingerprints and never showing either, whether that key is the one the fleet uses today.
  2. Adds ONE statement to the bucket policy, of the same shape as the audit's of 2026-09-09: s3:GetObject and
     s3:GetObjectVersion are refused on backups/* and damodaran/* to any caller outside this account. Engines,
     ops and the owner's own access are inside the account and are not touched. Nothing is deleted or moved.
     (damodaran/ holds his spreadsheets and the company map, already unreachable by their names; this makes it so
     by rule.)
  3. Before: checks that no page and no published contract reads either folder, that the policy stays inside its
     size limit, and keeps the policy as it was at backups/bucket-policy/<time>.policy (inside the closed folder).
  4. After: asks for the files from outside at the bucket and at the data proxy (must be refused), reads them from
     inside (must work), and asks the site for what it publishes (must be served as before).

APPLY is False on the first run: everything is checked and nothing is changed.
"""
from datetime import datetime, timezone
from pathlib import Path
import fnmatch
import gzip
import hashlib
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7016_close_backups_to_outsiders"
APPLY = False
REGION, LIVE, ACCOUNT = "us-east-1", "justhodl-dashboard-live", "857687956942"
ARN = "arn:aws:s3:::%s/" % LIVE
SID = "JustHodlEnginesOnly20261128"
CLOSE = ["backups/*", "damodaran/*"]
BASE, PROXY = "https://justhodl.ai", "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
STILL_SERVED = ["data/equity-risk-premium.json", "data/industry-benchmarks.json", "data/gf-value.json", "data/eva-spread.json", "data/warm/damodaran/manifest.json", "liquidity-data.json", "errors/recent.json"]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-f]{32}\b"), "<32 hex>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def outside(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Range": "bytes=0-0", "Cache-Control": "no-cache"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except Exception as exc:                  # noqa: BLE001
        return "no answer (%s)" % type(exc).__name__


def listed(x):
    return x if isinstance(x, list) else [x]


def print_of(value):
    return hashlib.sha256(value.strip().encode()).hexdigest()


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    ssm = boto3.client("ssm", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        def ck(ok, text):
            (r.ok if ok else r.fail)(clean(text))
            if not ok:
                fails.append(text)

        r.heading("7016 - backups/ and damodaran/ refused to outsiders (%s), %s" % ("APPLY" if APPLY else "dry run: nothing is changed", datetime.now(timezone.utc).isoformat(timespec="minutes")))

        r.section("1. The key in the backup: is it the one in use?")
        keys = []
        token = None
        while True:
            kw = {"Bucket": LIVE, "Prefix": "backups/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            keys += [(o["Key"], o["Size"]) for o in page.get("Contents") or []]
            token = page.get("NextContinuationToken")
            if not token:
                break
        say("backups/ holds %d files, %.1f MB: %s" % (len(keys), sum(k[1] for k in keys) / 1e6, ", ".join("%s (%d bytes)" % (k.rsplit("/", 1)[-1] if APPLY else "a %s file" % k.rsplit(".", 1)[-1], n) for k, n in keys[:12])))
        found = {}
        for k, n in keys:
            if n > 200000 or not k.endswith(".json"):
                continue
            try:
                doc = json.loads(s3.get_object(Bucket=LIVE, Key=k)["Body"].read())
            except Exception:                 # noqa: BLE001
                continue
            if isinstance(doc, dict):
                for name, v in doc.items():
                    if isinstance(v, str) and re.search(r"KEY|TOKEN|SECRET|PASSWORD", name) and len(v) >= 8:
                        found[name] = print_of(v)
        say("secret-shaped settings in those files: %s" % (sorted(found) or "none"))
        live = {}
        for pname in ("/justhodl/fred/api-key",):
            try:
                live[pname] = print_of(ssm.get_parameter(Name=pname, WithDecryption=True)["Parameter"]["Value"])
            except Exception as e:            # noqa: BLE001
                say("%s could not be read (%s)" % (pname, type(e).__name__))
        in_use = bool(found.get("FRED_API_KEY")) and found.get("FRED_API_KEY") in live.values()
        n_fn, n_same, marker = 0, 0, None
        while found.get("FRED_API_KEY"):
            page = lam.list_functions(**({"Marker": marker} if marker else {}))
            for f in page.get("Functions") or []:
                env = ((f.get("Environment") or {}).get("Variables") or {})
                vals = [v for k_, v in env.items() if "FRED" in k_.upper() and isinstance(v, str) and len(v) >= 8]
                if vals:
                    n_fn += 1
                    if any(print_of(v) == found["FRED_API_KEY"] for v in vals):
                        n_same += 1
            marker = page.get("NextMarker")
            if not marker:
                break
        say("the FRED key in the backup %s the one in the parameter store today; of %d functions that carry a FRED key in their settings, %d carry this one" % ("IS" if in_use else "is NOT", n_fn, n_same))
        r.kv(backup_files=len(keys), fred_key_in_backup=bool(found.get("FRED_API_KEY")), same_as_parameter_store=in_use, functions_carrying_it=n_same)

        r.section("2. The rule")
        pol = json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])
        before_text = json.dumps(pol, separators=(",", ":"))
        have = next((st for st in pol["Statement"] if st.get("Sid") == SID), None)
        statement = {"Sid": SID, "Effect": "Deny", "Principal": "*", "Action": ["s3:GetObject", "s3:GetObjectVersion"], "Resource": [ARN + p for p in CLOSE],
                     "Condition": {"StringNotEquals": {"aws:PrincipalAccount": ACCOUNT}}}
        model = next((st for st in pol["Statement"] if st.get("Sid") == "Audit20260909PrivatePersonalArtifacts"), None)
        ck(model is not None and model.get("Effect") == "Deny" and model.get("Principal") == "*" and model.get("Condition") == statement["Condition"] and sorted(listed(model.get("Action"))) == sorted(statement["Action"]),
           "the new statement has the shape of the audit's own (Deny, anyone, GetObject + GetObjectVersion, unless the caller's account is this one)")
        say("the statement: %s" % json.dumps(statement))
        new = dict(pol, Statement=[st for st in pol["Statement"] if st.get("Sid") != SID] + [statement])
        new_text = json.dumps(new, separators=(",", ":"))
        say("policy: %d statements, %d bytes now -> %d statements, %d bytes (limit 20,480)%s" % (len(pol["Statement"]), len(before_text), len(new["Statement"]), len(new_text), " | the statement is already there" if have else ""))
        ck(len(new_text) <= 20480 - 256, "the policy stays inside its size limit with room to spare (%d bytes left)" % (20480 - len(new_text)))
        contracts = json.dumps(json.loads((ROOT / "config/page-data-contracts.json").read_text()))
        named = sorted(set(m for m in re.findall(r'"((?:backups|damodaran)/[^"]{1,120})"', contracts)))
        ck(not named, "no published page contract reads backups/ or damodaran/ (%s)" % (named[:4] or "none"))
        readers = []
        for path in list(ROOT.glob("*.html")) + list(ROOT.glob("*.js")) + list((ROOT / "cloudflare").rglob("*.js")) + list((ROOT / "cloudflare").rglob("*.mjs")):
            try:
                text = path.read_text(errors="replace")
            except Exception:                 # noqa: BLE001
                continue
            if re.search(r"(?<!warm/)(?<![\w-])(?:damodaran/(?:raw|derived)|backups)/", text):       # data/warm/damodaran/ is the published folder, another place
                readers.append(path.name)
        ck(not readers, "no page, site script or worker reads either folder (%s)" % (readers[:5] or "none"))
        allow = [x[len(ARN):] for st in pol["Statement"] if st.get("Effect") == "Allow" and st.get("Principal") in ("*", {"AWS": "*"}) for x in listed(st.get("Resource") or []) if x.startswith(ARN)]
        ck(not any(fnmatch.fnmatchcase(k, p) for k in STILL_SERVED for p in CLOSE) and all(any(fnmatch.fnmatchcase(k, a) for a in allow) for k in STILL_SERVED), "what the site publishes matches neither closed folder")
        probes = [k for k, n in keys if k.endswith(".json")][:3] + ["damodaran/derived/company-industry-us.json", "damodaran/derived/company-industry-us.json.gz", "damodaran/raw/indname.xls"]
        was = {k: (outside("https://%s.s3.amazonaws.com/%s" % (LIVE, k)), outside("%s/%s" % (PROXY, k))) for k in probes}
        say("asked from outside before: %s" % json.dumps({(k if APPLY or k.startswith("damodaran/") else "backups/<file %d>" % i): v for i, (k, v) in enumerate(was.items())}))
        served_before = {k: outside("%s/%s?probe=%d" % (BASE, k, time.time())) if k.startswith("data/") else outside("%s/%s" % (PROXY, k)) for k in STILL_SERVED}
        say("what the site publishes, before: %s" % json.dumps(served_before))

        if not APPLY:
            say("dry run: the policy was not changed. Set APPLY = True to make the change.")
            r.kv(applied=False, policy_bytes_after=len(new_text), failed_checks=len(fails))
            if fails:
                r.fail("%d check(s) failed" % len(fails))
                sys.exit(1)
            r.ok("dry run complete: nothing changed")
            return
        if fails:
            r.fail("%d check(s) failed before the change; the policy was not changed" % len(fails))
            sys.exit(1)

        r.section("3. The change")
        if have and have == statement:
            say("the statement is in the policy as written here: nothing to change")
        else:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            keep = "backups/bucket-policy/%s-before-%s.policy" % (stamp, SID)
            s3.put_object(Bucket=LIVE, Key=keep, Body=gzip.compress(json.dumps(pol, indent=1).encode()), ContentType="application/gzip", CacheControl="no-store")
            say("the policy as it was is kept at %s (%d bytes of text)" % (keep, len(before_text)))
            s3.put_bucket_policy(Bucket=LIVE, Policy=new_text)
            say("the policy now has %d statements" % len(new["Statement"]))
        now_pol = json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])
        ck(any(st == statement for st in now_pol["Statement"]) and [st for st in now_pol["Statement"] if st.get("Sid") != SID] == [st for st in pol["Statement"] if st.get("Sid") != SID],
           "the policy carries the new statement and every statement it had, unchanged")

        r.section("4. From outside, from inside, and the site")
        after = {}
        for attempt in range(12):
            after = {k: (outside("https://%s.s3.amazonaws.com/%s" % (LIVE, k)), outside("%s/%s" % (PROXY, k))) for k in probes}
            if all(v[0] == 403 for v in after.values()):
                break
            time.sleep(5)
        say("asked from outside after (%d tries): %s" % (attempt + 1, json.dumps(after)))
        ck(all(v[0] == 403 and v[1] in (401, 403, 404) for v in after.values()), "a stranger is refused every one of them at the bucket and at the data proxy")
        inside = {}
        for k in probes:
            try:
                inside[k] = len(s3.get_object(Bucket=LIVE, Key=k, Range="bytes=0-63")["Body"].read())
            except Exception as e:            # noqa: BLE001
                inside[k] = type(e).__name__
        ck(all(isinstance(v, int) and v > 0 for v in inside.values()), "from inside the account they read as before (%s)" % json.dumps(inside))
        sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-eva-spread/source"))
        import dam_industry
        IND = dam_industry.Industries.load(s3, LIVE)
        ck(IND.ok and IND.companies > 4000, "the reader the two engines carry still reads the company map (%d companies)" % IND.companies)
        served_after = {k: outside("%s/%s?probe=%d" % (BASE, k, time.time())) if k.startswith("data/") else outside("%s/%s" % (PROXY, k)) for k in STILL_SERVED}
        say("what the site publishes, after: %s" % json.dumps(served_after))
        ck(served_after == served_before and all(v in (200, 206) for v in served_after.values()), "what the site publishes is served exactly as before")
        r.kv(applied=True, policy_bytes_after=len(json.dumps(now_pol, separators=(",", ":"))), failed_checks=len(fails))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("backups/ and damodaran/ are refused to anyone outside the account; nothing was deleted; the site serves what it served")


if __name__ == "__main__":
    main()
