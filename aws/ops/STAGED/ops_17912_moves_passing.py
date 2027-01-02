#!/usr/bin/env python3
"""ops 17912 - justhodl-moves 1.0.1 (fund money passing through at a quarter end left out), its own handler on the runner. Writes the two files
the engine writes every evening: data/moves.json and data/moves/money.json. Reads them back."""
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-moves" / "source")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def main():
    import boto3
    import lambda_function as F
    print(F.lambda_handler({}, None))
    s3 = boto3.client("s3")
    for k in (F.OUT, F.MONEY):
        o = s3.get_object(Bucket=F.BUCKET, Key=k)
        d = json.loads(o["Body"].read())
        print(k, o["ContentLength"], d["generated_at"], sorted(d)[:12])


if __name__ == "__main__":
    main()
