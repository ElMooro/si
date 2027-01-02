#!/usr/bin/env python3
"""ops 17926 - first copy of the repo and Fed part of the phone app: justhodl-fed-buying 1.2.0's own code run once on the runner, before
the engine's next morning run. It reads the New York Fed, FRED and the bucket and writes its documents (data/fed-buying*.json, now with
loans.json: the discount window and the emergency programmes) and the phone's small copies (aws/shared/phone_fed.py). With --look nothing
is written: what it would write stays in memory. Counts go to the log, the files to the session, encrypted."""
import importlib.util
import io
import json
import gzip
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-fed-buying" / "source")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
LOOK = "--look" in sys.argv


class Held:
    """the bucket, with everything written kept here; on --look nothing goes out"""
    def __init__(self, s3):
        self.s3, self.new = s3, {}

    def put_object(self, **kw):
        b = kw["Body"] if isinstance(kw["Body"], bytes) else kw["Body"].encode()
        self.new[kw["Key"]] = b
        return None if LOOK else self.s3.put_object(**kw)

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.new[Key])} if Key in self.new else self.s3.get_object(Bucket=Bucket, Key=Key)


def main():
    import lambda_function as F
    s3 = Held(F.client())
    F.client = lambda: s3
    got = F.run({}, datetime.now(timezone.utc))
    print(json.dumps({k: got[k] for k in ("today", "window", "notes", "bytes", "seconds")}, default=str)[:3000])
    doc = {k: json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b) for k, b in s3.new.items() if k.startswith("data/")}
    print("files", {k: len(s3.new[k]) for k in doc})
    need = {F.LOANS, "data/moves/fedrepo.json", "data/moves/fedlend.json", "data/moves/fedbuy.json", "data/moves/held.json"}
    assert need <= set(doc), need - set(doc)
    spec = importlib.util.spec_from_file_location("dump", ROOT / "aws/ops/STAGED/ops_17914_phone_sources_dump.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    m.LOCAL = {k: v for k, v in doc.items() if "history" not in k}
    sys.argv = ["dump", *[k[5:-5] for k in m.LOCAL]]
    m.main()


if __name__ == "__main__":
    main()
