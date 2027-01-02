"""ops 7011 - read-only: which keys does the bucket hand to a stranger?

ops 7010 found the company-to-industry map (damodaran/derived/company-industry-us.json), meant to be kept where the
site does not serve it, answered from outside by the bucket and by the data proxy, while his spreadsheets under
damodaran/raw/ are refused. This reads the bucket policy's public-read statement and says which of its patterns
a key matches, for the key in use and for the places the map could be kept instead; then asks for a few existing
keys from outside. Nothing is written, nothing is invoked.
"""
from pathlib import Path
import fnmatch
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7011_which_keys_the_bucket_serves"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
ARN = "arn:aws:s3:::%s/" % LIVE
CANDIDATES = ["damodaran/derived/company-industry-us.json", "damodaran/raw/indname.xls", "damodaran/raw/company-industry-us.json", "damodaran/derived/company-industry-us.map",
              "damodaran/derived/company-industry-us.json.gz", "damodaran/derived/company-industry-us", "private/damodaran/company-industry-us.json",
              "internal/damodaran/company-industry-us.json", "engine-only/damodaran/company-industry-us.json", "data/warm/damodaran/manifest.json"]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def outside(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 jh-ops", "Range": "bytes=0-63"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except Exception as exc:                  # noqa: BLE001
        return "no answer (%s)" % type(exc).__name__


def listed(x):
    return x if isinstance(x, list) else [x]


def matches(key, patterns):
    """S3 policy wildcards: * is any run of characters (slashes too), ? is one."""
    return [p for p in patterns if fnmatch.fnmatchcase(key, p.replace("[", "[[]"))]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        r.heading("7011 - which keys the bucket serves to a stranger (read-only)")
        pol = json.loads(s3.get_bucket_policy(Bucket=LIVE)["Policy"])
        allow, deny = [], []
        for st in pol.get("Statement") or []:
            acts = listed(st.get("Action") or [])
            res = [x[len(ARN):] if x.startswith(ARN) else x for x in listed(st.get("Resource") or [])]
            public = st.get("Principal") in ("*", {"AWS": "*"})
            say("%s: %s, principal %s, actions %s, %d resources, condition %s" % (st.get("Sid"), st.get("Effect"), "anyone" if public else "named", acts, len(res), json.dumps(st.get("Condition"))[:160]))
            if st.get("Effect") == "Allow" and public and any(a in ("s3:GetObject", "s3:*", "s3:Get*") for a in acts):
                allow.append((st.get("Sid"), res, st.get("Condition")))
            if st.get("Effect") == "Deny" and any(a in ("s3:GetObject", "s3:*", "s3:Get*") for a in acts):
                deny.append((st.get("Sid"), res, st.get("Condition")))
        r.section("the public-read patterns")
        for sid, res, cond in allow:
            say("%s (%d), condition %s:" % (sid, len(res), json.dumps(cond)))
            for p in sorted(res):
                say("  %s" % p)
        r.section("each key against them")
        verdict = {}
        for key in CANDIDATES:
            a = [(sid, matches(key, res)) for sid, res, cond in allow]
            a = [(sid, m) for sid, m in a if m]
            d = [(sid, len(matches(key, res)), json.dumps(cond)[:120]) for sid, res, cond in deny if matches(key, res)]
            verdict[key] = bool(a)
            say("%-58s public-read by %s | refused by %s" % (key, a or "nothing", d or "nothing"))
        r.section("asked from outside")
        for key in ("damodaran/derived/company-industry-us.json", "damodaran/raw/indname.xls", "damodaran/raw/ERPbymonth.xlsx", "data/warm/damodaran/manifest.json", "data/equity-risk-premium.json"):
            say("%-50s bucket %s | data proxy %s | site %s" % (key, outside("https://%s.s3.amazonaws.com/%s" % (LIVE, key)), outside("https://justhodl-data-proxy.raafouis.workers.dev/" + key), outside("https://justhodl.ai/" + key)))
        try:
            pab = s3.get_public_access_block(Bucket=LIVE)["PublicAccessBlockConfiguration"]
            say("public access block: %s" % json.dumps(pab))
        except Exception as e:                # noqa: BLE001
            say("public access block: none (%s)" % type(e).__name__)
        r.kv(public_patterns=sum(len(res) for sid, res, cond in allow), map_is_public=verdict.get(CANDIDATES[0]), raw_is_public=verdict.get(CANDIDATES[1]),
             private_candidates=", ".join(k for k in CANDIDATES[2:9] if not verdict[k]))
        r.ok("read-only: nothing written, nothing invoked")


if __name__ == "__main__":
    main()
