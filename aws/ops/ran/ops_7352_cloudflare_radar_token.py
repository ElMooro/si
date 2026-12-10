#!/usr/bin/env python3
"""ops 7352 - copy the system's own Cloudflare token to the outage reading, inside AWS, never shown.

Khalid, 2026-12-10 22:58 UTC, asked "Can I copy the Cloudflare token your system already keeps for its workers
into the outage reading?": "Yes, copy it". His site is free and personal, so Radar's CC BY-NC licence fits.

  A. list where the system keeps a Cloudflare credential (names only): this workflow's CLOUDFLARE_API_TOKEN,
     SSM parameters and Secrets Manager secrets whose name mentions cloudflare
  B. try each once on Cloudflare Radar (one small outages request); only the HTTP status is recorded
  C. copy the first one Radar accepts to SSM /justhodl/cloudflare-radar-token (SecureString, never overwritten)
  D. run the internet-outages reading once for real and confirm its public file
No value is printed, logged, written to the report or committed.
"""
from pathlib import Path
import json
import os
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7352_cloudflare_radar_token"
FN = "justhodl-early-warning"
PARAM = "/justhodl/cloudflare-radar-token"
RADAR = "https://api.cloudflare.com/client/v4/radar/annotations/outages?dateRange=7d&limit=1&format=json"
PUBLIC = "https://justhodl-dashboard-live.s3.amazonaws.com/data/early-warning/internet-outages.json"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{30,}\b", "<long token>", text).replace("\n", " ")


def radar(token):
    req = urllib.request.Request(RADAR, headers={"Authorization": "Bearer " + token, "User-Agent": "justhodl-ops/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8", "replace"))
            return resp.status, bool(body.get("success")), ""
    except urllib.error.HTTPError as e:
        try:
            errs = json.loads(e.read().decode("utf-8", "replace")).get("errors") or []
            msg = "; ".join("%s %s" % (x.get("code"), str(x.get("message"))[:80]) for x in errs[:2])
        except Exception:  # noqa: BLE001
            msg = ""
        return e.code, False, msg
    except Exception as e:  # noqa: BLE001
        return 0, False, type(e).__name__


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7352 - the system's Cloudflare token for the outage reading")
        existing = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Option": "Equals", "Values": [PARAM]}]).get("Parameters", [])

        r.section("A. where the system keeps a Cloudflare credential (names only)")
        cands = []                      # (label, loader)
        if os.environ.get("CLOUDFLARE_API_TOKEN"):
            cands.append(("GitHub Actions secret CLOUDFLARE_API_TOKEN", lambda: os.environ["CLOUDFLARE_API_TOKEN"]))
        for page in ssm.get_paginator("describe_parameters").paginate():
            for p in page.get("Parameters", []):
                n = p["Name"]
                if "cloudflare" in n.lower() and n != PARAM:
                    cands.append(("SSM parameter %s" % n, lambda n=n: ssm.get_parameter(Name=n, WithDecryption=True)["Parameter"]["Value"]))
        try:
            sm = boto3.client("secretsmanager", region_name="us-east-1")
            for page in sm.get_paginator("list_secrets").paginate():
                for s in page.get("SecretList", []):
                    if "cloudflare" in s["Name"].lower():
                        cands.append(("Secrets Manager secret %s" % s["Name"], lambda n=s["Name"]: sm.get_secret_value(SecretId=n).get("SecretString", "")))
        except Exception as e:  # noqa: BLE001
            r.warn("Secrets Manager could not be listed (%s)" % type(e).__name__)
        for label, _ in cands:
            r.log("found: %s" % label)
        if not cands:
            r.log("no Cloudflare credential found anywhere")

        r.section("B. does Radar accept it (one request each, status only)")
        winner = None
        for label, load in cands:
            try:
                raw = (load() or "").strip()
            except Exception as e:  # noqa: BLE001
                r.warn("%s could not be read (%s)" % (label, type(e).__name__))
                continue
            vals = [raw]
            if raw.startswith("{"):     # a JSON secret: try each string field that looks like a token
                try:
                    vals = [v.strip() for v in json.loads(raw).values() if isinstance(v, str) and len(v.strip()) >= 30]
                except Exception:  # noqa: BLE001
                    vals = []
            for v in vals:
                if not v or any(c.isspace() for c in v):
                    continue
                status, ok, msg = radar(v)
                r.log("%s: Radar answered HTTP %s%s" % (label, status, (" (%s)" % msg) if msg else ""))
                if ok and winner is None:
                    winner = (label, v)
        if not check(winner is not None, "a Cloudflare credential the system already has can read Radar"):
            r.log("none of them has Radar read access; adding Account > Radar > Read to the token in Cloudflare's dashboard is the owner's step")
            if fails:
                raise SystemExit(1)
            return

        r.section("C. copy it to %s" % PARAM)
        if existing:
            r.log("%s already exists (type %s); left as it is" % (PARAM, existing[0].get("Type")))
        else:
            ssm.put_parameter(Name=PARAM, Value=winner[1], Type="SecureString", Overwrite=False,
                              Description="Cloudflare Radar read token for justhodl-early-warning (copied from %s)" % winner[0][:60])
        p = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Option": "Equals", "Values": [PARAM]}])["Parameters"][0]
        check(p.get("Type") == "SecureString", "%s is stored encrypted (copied from: %s; value not shown)" % (PARAM, winner[0]))

        r.section("D. run the internet-outages reading once")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"only": ["internet-outages"]}).encode())
        body = resp["Payload"].read().decode("utf-8", "replace")
        check("FunctionError" not in resp, "the engine ran without an error")
        try:
            out = json.loads(body)
            out = json.loads(out["body"]) if isinstance(out, dict) and isinstance(out.get("body"), str) else out
        except Exception:  # noqa: BLE001
            out = {}
        r.log("engine answer: %s" % clean(json.dumps(out)[:900]))
        try:
            with urllib.request.urlopen(PUBLIC, timeout=30) as resp2:
                doc = json.loads(resp2.read())
            rows = doc.get("outages_28_days") or []
            check(True, "public file answers 200: %s outages in the last 28 days, %s in the past week, %s ongoing; credit: %s" % (
                len(rows), doc.get("past_week"), doc.get("ongoing"), doc.get("credit")))
            for f in (doc.get("flags") or [])[:5]:
                r.log("flag: %s" % clean(f.get("text") if isinstance(f, dict) else f)[:200])
        except Exception as e:  # noqa: BLE001
            check(False, "public file %s could not be read (%s)" % (PUBLIC, type(e).__name__))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
