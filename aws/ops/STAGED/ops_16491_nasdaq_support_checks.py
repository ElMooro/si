"""ops 16491 (retail tracker task): what Nasdaq Client Success asked for on Dec 23 2026 (4:28 PM CT reply to Khalid).

They say API access is enabled on his account and their own RTAT test worked, and ask for (1) the last four characters
of the API key and (2) one request made outside the existing system.  This op:

  1. reads the stored key (/justhodl/nasdaq-datalink/api-key) and puts its last four characters in the report ONLY as
     RSA-OAEP ciphertext (hex) made with a public key whose private half stays off GitHub, so this public report
     carries nothing usable;
  2. sends ONE plain curl request (no JustHodl code, no AWS engine) from this GitHub-hosted runner to
     data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<key>, and records the UTC time,
     HTTP status and the full answer (key masked), plus the runner's public IP;
  3. checks whether the stored key could be an older key or another account's: the parameter's version history
     (dates, and whether each older value equals today's), every other Parameter Store / Secrets Manager entry and
     every Lambda environment variable whose name points at Nasdaq / Quandl, each compared with the stored key
     (same / different / empty; never printed; a different key's last four go out encrypted the same way).

If the curl request answers 200: the retail engine is started and its public status followed."""
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import urllib.parse
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PARAM = "/justhodl/nasdaq-datalink/api-key"
BUCKET = "justhodl-dashboard-live"
WORDS = ("nasdaq", "quandl", "ndl", "sharadar", "datalink")
PUB = """-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAtXoRtdY6u5Bs8fwsr+xU
DtLkZWO4GcABflSfzQe/5t1r+MS4ToeOxs1794eWLO3BIFqqpVuZT2ReZFt4tZ9d
2rpTpz6EN6yztBNMPUL6FeleywbjuiWCa6Ex/EVNgnkdVRLO352RnQ3KMlsYJwOT
bypWoQTwetKTNMAqrVw9gZBuy7zGVbba5yJraQmzH04JjuHh6QIRsBCpmHQ35xBK
8krO6Ay64w2z4kTkR+Yk5KHDeGi1bzNqM1ZCgdQ7mN+aocA98/TqtQpIwCPIA9oN
Ik5VehfMFUCp3lNmemSNZ4Bix75utg3ViB94SYQSZozxaWKYjTsO+8CiZ4l/4Q3I
6QIDAQAB
-----END PUBLIC KEY-----"""


def enc(text):
    """RSA-OAEP ciphertext (hex) of a short string with PUB; only the private key's holder can read it."""
    with tempfile.TemporaryDirectory() as d:
        p = os.path.join(d, "pub.pem")
        open(p, "w").write(PUB)
        out = subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", p, "-pkeyopt", "rsa_padding_mode:oaep"],
                             input=text.encode(), capture_output=True, check=True).stdout
    return out.hex()


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report("ops_16491_nasdaq_support_checks") as r:
        key = ssm.get_parameter(Name=PARAM, WithDecryption=True)["Parameter"]["Value"].strip()

        def mask(s):
            return str(s).replace(key, "<KEY>") if key else str(s)

        r.section("1. the stored key's last four characters (encrypted)")
        r.log("stored key length %d" % len(key))
        r.log("last4_enc: %s" % enc(key[-4:]))

        r.section("2. one plain curl request from this runner")
        try:
            ip = subprocess.run(["curl", "-sS", "--max-time", "10", "https://checkip.amazonaws.com"], capture_output=True, text=True).stdout.strip()
        except Exception:  # noqa: BLE001
            ip = "?"
        r.log("runs on: GitHub-hosted runner (ubuntu-latest, workflow run-ops-direct), public IP %s; tool: %s" % (
            ip, subprocess.run(["curl", "--version"], capture_output=True, text=True).stdout.splitlines()[0]))
        url = "https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=" + urllib.parse.quote(key)
        at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with tempfile.NamedTemporaryFile("w", delete=False) as cfg:   # URL via a config file, so the key is not on argv
            cfg.write('url = "%s"\n' % url)
            cfgp = cfg.name
        res = subprocess.run(["curl", "-sS", "--max-time", "40", "-K", cfgp, "-D", "-", "-w", "\nHTTPSTATUS:%{http_code}"],
                             capture_output=True, text=True)
        os.unlink(cfgp)
        out = mask(res.stdout)
        status = out.rsplit("HTTPSTATUS:", 1)[-1].strip() if "HTTPSTATUS:" in out else "?"
        head, _, body = out.rsplit("HTTPSTATUS:", 1)[0].partition("\r\n\r\n")
        r.log("curl request at %s: GET https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key=<KEY>" % at)
        r.log("HTTP %s" % status)
        r.log("response headers: %s" % " | ".join(l for l in head.splitlines()[1:] if l.split(":")[0].lower() in
                                                  ("date", "content-type", "retry-after", "x-ratelimit-limit", "x-ratelimit-remaining", "cf-ray", "server")))
        r.log("full answer: %s" % (body.strip()[:1200] if status != "200" else body.strip()[:300]))
        if res.stderr.strip():
            r.log("curl stderr: %s" % mask(res.stderr.strip())[:300])
        r.kv(curl_http=status, curl_at_utc=at, runner_ip=ip)

        r.section("3. could the stored key be older, or another account's?")
        meta = ssm.describe_parameters(ParameterFilters=[{"Key": "Name", "Values": [PARAM]}])["Parameters"][0]
        r.log("parameter %s: version %s, last changed %s, type %s" % (PARAM, meta.get("Version"), str(meta.get("LastModifiedDate"))[:19], meta.get("Type")))
        hist = []
        tok = None
        while True:
            kw = {"Name": PARAM, "WithDecryption": True, "MaxResults": 50}
            if tok:
                kw["NextToken"] = tok
            h = ssm.get_parameter_history(**kw)
            hist += h["Parameters"]
            tok = h.get("NextToken")
            if not tok:
                break
        for v in hist:
            val = (v.get("Value") or "").strip()
            same = val == key
            line = "  version %s set %s: %s" % (v.get("Version"), str(v.get("LastModifiedDate"))[:19], "same as today's key" if same else ("empty" if not val else "a DIFFERENT key, length %d" % len(val)))
            if val and not same:
                line += ", last4_enc %s" % enc(val[-4:])
            r.log(line)

        others = []
        tok = None
        while True:
            kw = {"MaxResults": 50}
            if tok:
                kw["NextToken"] = tok
            p = ssm.describe_parameters(**kw)
            others += [x["Name"] for x in p["Parameters"] if any(w in x["Name"].lower() for w in WORDS) and x["Name"] != PARAM]
            tok = p.get("NextToken")
            if not tok:
                break
        r.log("other Parameter Store entries naming Nasdaq/Quandl: %d" % len(others))
        for n in others:
            try:
                val = ssm.get_parameter(Name=n, WithDecryption=True)["Parameter"]["Value"].strip()
            except Exception as ex:  # noqa: BLE001
                r.log("  %s: unreadable (%s)" % (n, type(ex).__name__))
                continue
            r.log("  %s: %s" % (n, "same as the stored key" if val == key else ("empty" if not val else "DIFFERENT value, length %d, last4_enc %s" % (len(val), enc(val[-4:])))))
        try:
            sm = boto3.client("secretsmanager", region_name="us-east-1")
            names = []
            for pg in sm.get_paginator("list_secrets").paginate():
                names += [s["Name"] for s in pg["SecretList"] if any(w in s["Name"].lower() for w in WORDS)]
            r.log("Secrets Manager entries naming Nasdaq/Quandl: %d %s" % (len(names), names))
            for n in names:
                val = str(sm.get_secret_value(SecretId=n).get("SecretString") or "")
                r.log("  %s: %s" % (n, "holds the stored key" if key in val else "does not hold the stored key"))
        except Exception as ex:  # noqa: BLE001
            r.log("Secrets Manager: %s" % type(ex).__name__)

        lam = boto3.client("lambda", region_name="us-east-1")
        hits = []
        for pg in lam.get_paginator("list_functions").paginate():
            for f in pg["Functions"]:
                env = ((f.get("Environment") or {}).get("Variables")) or {}
                for k, v in env.items():
                    vv = str(v).strip()
                    if any(w in k.lower() for w in WORDS) or (key and vv == key):
                        hits.append((f["FunctionName"], k, vv))
        r.log("Lambda environment variables naming Nasdaq/Quandl or holding the key: %d" % len(hits))
        for fn, k, vv in hits:
            what = "same as the stored key" if vv == key else ("empty" if not vv else ("a parameter path (%s)" % vv[:80] if vv.startswith("/") else "short value, length %d" % len(vv) if len(vv) < 12 else "DIFFERENT value, length %d, last4_enc %s" % (len(vv), enc(vv[-4:]))))
            r.log("  %s %s: %s" % (fn, k, what))

        if status == "200":
            r.section("4. load the retail history")
            lam.invoke(FunctionName="justhodl-retail-flow", InvocationType="Event", Payload=b'{"budget_s": 840}')
            r.log("justhodl-retail-flow started (async)")
            s3 = boto3.client("s3")
            t0, last = time.time(), None
            while time.time() - t0 < 900:
                time.sleep(45)
                try:
                    d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/retail-flow.json")["Body"].read())
                except Exception:  # noqa: BLE001
                    continue
                cur = (d.get("status"), d.get("generated_at"), d.get("as_of"))
                if cur != last:
                    r.log("retail-flow.json: status %s, generated %s, as_of %s" % cur)
                    last = cur
                if d.get("status") != "waiting" and str(d.get("generated_at") or "") >= at:
                    break
        r.ok("curl HTTP %s at %s" % (status, at))


if __name__ == "__main__":
    main()
