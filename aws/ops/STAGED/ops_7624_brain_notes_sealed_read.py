#!/usr/bin/env python3
"""ops 7624 - READ ONLY: hand the brain's notes to the reviewing session, sealed.

Khalid, 2026-12-12: "there is an engine called brain where i have put notes ... Use it to improve my system ...
Make sure you read it, and understand it first and check its accuracy against history before implementing".

The notes are private. This repository is public, so nothing of their text goes into this report. The script
  A. reads the newest notes (the worker's /brain with the service role, as justhodl-brain-sync does; else the
     private S3 mirror data/brain.json)
  B. reports counts only: notes, categories, pinned, date span, fields
  C. seals the whole document with a one-time AES-256-GCM key, wraps that key with the reviewing session's RSA
     public key (below), stores the ciphertext under a non-public key and prints only the RSA-wrapped envelope
     (key, nonce, a 3-hour presigned link). Without the session's private key the envelope opens nothing.
Writes nothing else. No key or note text is logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import json
import os
import secrets
import subprocess
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7624_brain_notes_sealed_read"
BUCKET = "justhodl-dashboard-live"
SEALED_PREFIX = "ops-sealed/brain-review/"
WORKER = "https://justhodl-data-proxy.raafouis.workers.dev/brain"
STORE = "brain-930ffa48-60a1-4b11-8726-8848d1b827f9"
PUBLIC_KEY = """-----BEGIN PUBLIC KEY-----
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA3Lgznt06kfNSpowgZAia
ESNo/46uVZNMKVaw0pgcJ5oqrgy6EXFKbgdl0HtqQuikPxvrz4frhddAkTFwXgh8
JUj/N6bHetNn4p3BL4XBKmzpjBYHMvEKTPvUw0mwBXXrHeMGiJZUnr6TbHoyg+MR
nBYbQfUorEo0J1i9jPN+1uI17fIkFIm8OfQqnAxWyc/8ptj4eADE5yKs7mma2ksw
i/9g/W8D1A6UD6dSi1t+dmAc037vrvEUvZSwZwxgoCxr5OKS+0SmHmBMthFl2xEI
gbpGP6lLJL8YDhGpepdstR3wTwlw+j7oBzSaQHRkZrGSIPQTTzv/157wCJOiS/yY
0m30vRlf3AXtnyr29eobUJ2GBPEX91SNurd3ww+yurAEQoRCRfD69uzWuK9rPqX0
vHWrRZjjHdNHMKAULBJ7PGgQyEwKzRpSmSqjF7889dpxs92UYFhPGiJ+N+W5fxE8
t+hc/9bQDSgBUB1W1VjQjoCTskLXYazH8/aEabagmu8pAgMBAAE=
-----END PUBLIC KEY-----"""


def main():
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "cryptography"], check=False)
    import boto3
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    rc = 0
    with report(NAME) as r:
        doc, origin = None, None
        try:
            tok = boto3.client("ssm", region_name="us-east-1").get_parameter(
                Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
            req = urllib.request.Request(WORKER + "?sync=1&uid=" + STORE, headers={
                "User-Agent": "JustHodl-ops/1.0", "X-JH-Service-Token": tok})
            doc = json.loads(urllib.request.urlopen(req, timeout=30).read().decode())
            origin = "worker /brain (live store)"
        except Exception as e:
            r.warn("live store not read (%s); using the S3 mirror" % type(e).__name__)
        if not (doc and doc.get("notes")):
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/brain.json")["Body"].read())
            origin = "S3 mirror data/brain.json (generated %s)" % doc.get("generated_at")
        notes = [n for n in (doc.get("notes") or []) if isinstance(n, dict)]
        cats, fields = {}, {}
        for n in notes:
            cats[n.get("cat")] = cats.get(n.get("cat"), 0) + 1
            for k in n:
                fields[k] = fields.get(k, 0) + 1
        created = sorted(int(n.get("created") or 0) for n in notes if n.get("created"))
        iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).date().isoformat() if ms else None
        r.kv(origin=origin, notes=len(notes), pinned=sum(1 for n in notes if n.get("pinned")),
             categories=json.dumps(cats), fields=json.dumps(fields),
             first=iso(created[0]) if created else None, last=iso(created[-1]) if created else None,
             updated_at=doc.get("updated_at"))
        if not notes:
            r.fail("no notes found")
            return 1
        raw = json.dumps(doc, default=str).encode()
        key, nonce = AESGCM.generate_key(256), secrets.token_bytes(12)
        ct = AESGCM(key).encrypt(nonce, raw, None)
        obj = SEALED_PREFIX + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(8) + ".bin"
        s3.put_object(Bucket=BUCKET, Key=obj, Body=ct, ContentType="application/octet-stream",
                      CacheControl="private, no-store")
        url = s3.generate_presigned_url("get_object", Params={"Bucket": BUCKET, "Key": obj}, ExpiresIn=10800)
        inner = json.dumps({"k": base64.b64encode(key).decode(), "n": base64.b64encode(nonce).decode(),
                            "u": url, "o": obj}).encode()
        pub = serialization.load_pem_public_key(PUBLIC_KEY.encode())
        k2 = AESGCM.generate_key(256)
        n2 = secrets.token_bytes(12)
        wrapped = pub.encrypt(k2, padding.OAEP(mgf=padding.MGF1(algorithm=hashes.SHA256()),
                                                algorithm=hashes.SHA256(), label=None))
        env = {"w": base64.b64encode(wrapped).decode(), "n": base64.b64encode(n2).decode(),
               "c": base64.b64encode(AESGCM(k2).encrypt(n2, inner, None)).decode()}
        r.ok("sealed %d bytes as %d bytes of ciphertext (stored privately, link expires in 3 hours)" % (len(raw), len(ct)))
        r.log("SEALED_ENVELOPE " + json.dumps(env))
    return rc


if __name__ == "__main__":
    sys.exit(main())
