"""Where the setup's files lie.  Private: khalid-base-bank/v1/ (packed months of every US stock and fund, never published).  Public: figures only."""
import gzip
import io
import json
import os
from concurrent.futures import ThreadPoolExecutor

import numpy as np

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK, OUT, DATA = "khalid-base-bank/v1/", "data/khalid-bases.json", "data/khalid-bases/"


class Store:
    def __init__(self, client=None):
        if client is None:
            import boto3
            from botocore.config import Config
            client = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 6}))
        self.c = client

    def raw(self, key):
        b = self.c.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b

    def js(self, key, none=False):
        try:
            return json.loads(self.raw(key))
        except Exception:  # noqa: BLE001
            if none:
                return None
            raise

    def many(self, keys, n=32):
        """{key: document or None}"""
        keys = list(keys)
        with ThreadPoolExecutor(n) as ex:
            return dict(zip(keys, ex.map(lambda k: self.js(k, True), keys)))

    def npz(self, key):
        return dict(np.load(io.BytesIO(self.c.get_object(Bucket=BUCKET, Key=key)["Body"].read())))

    def keys(self, prefix, after=None):
        out, more = [], {"StartAfter": after} if after else {}
        while True:
            r = self.c.list_objects_v2(Bucket=BUCKET, Prefix=prefix, **more)
            out += [o["Key"] for o in r.get("Contents") or []]
            if not r.get("IsTruncated"):
                return out
            more = {"ContinuationToken": r["NextContinuationToken"]}

    def put_npz(self, key, bank):
        b = io.BytesIO()
        np.savez_compressed(b, **bank)
        self.c.put_object(Bucket=BUCKET, Key=key, Body=b.getvalue(), ContentType="application/octet-stream", CacheControl="no-store")
        return len(b.getvalue())

    def put(self, key, doc, private=False):
        b = json.dumps(doc, separators=(",", ":"), allow_nan=False, ensure_ascii=False, default=lambda o: o.item()).encode()
        if private:
            self.c.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(b), ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store")
        else:
            self.c.put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/json", CacheControl="public, max-age=300")
        return len(b)
