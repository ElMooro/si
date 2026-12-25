#!/usr/bin/env python3
"""ops 17909 - justhodl-moves worked out on the runner from the live sources, writing nothing. The cards leave encrypted (prices
from the private banks are for the owner)."""
from pathlib import Path
import base64
import gzip
import json
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-moves" / "source")]


def main():
    import boto3
    from botocore.config import Config
    import lambda_function as F
    s3, t = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=32)), time.time()
    src = F.collect(s3)
    print("read in", round(time.time() - t), "s;", {k: len(v) for k, v in src.items()}, "missing", src["missing"])
    print("fred", {k: (len(v), v[-1][0] if v else None) for k, v in src["fred"].items()})
    t = time.time()
    doc = F.build(src)
    print("worked out in", round(time.time() - t), "s, bytes", len(json.dumps(doc)))
    with tempfile.TemporaryDirectory() as d:
        a, b = Path(d) / "a", Path(d) / "b"
        a.write_bytes(gzip.compress(json.dumps({"moves": doc, "money": F.Y.build(src)}).encode()))
        subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc", "-outform", "DER", "-in", str(a), "-out", str(b), str(ROOT / "mobile" / "test" / "pictures.pem")], check=True)
        print("sealed notes " + base64.b64encode(b.read_bytes()).decode())


if __name__ == "__main__":
    main()
