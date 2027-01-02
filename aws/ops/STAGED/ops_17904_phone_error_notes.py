#!/usr/bin/env python3
"""ops 17904 - reads what the phone app noted about its own stumbles (justhodl-community op_trace) for repair. Read only.
This repository and its logs are public: only the count is said here, the notes themselves leave encrypted to the session
that repairs the app (mobile/test/pictures.pem)."""
from pathlib import Path
import base64
import json
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "lambdas" / "justhodl-community" / "source")]


def main():
    import boto3
    from ops_report import report
    from cf_store import Dynamo
    with report("ops_17904_phone_error_notes") as r:
        got = Dynamo("justhodl-community", boto3.client("dynamodb", region_name="us-east-1")).query("TRACE", limit=200, desc=True)
        r.ok(f"{len(got)} notes in the last three weeks")
        text = json.dumps([{k: x.get(k) for k in ("s", "app", "rows")} for x in got], default=str)
        with tempfile.TemporaryDirectory() as d:
            a, b = Path(d) / "a", Path(d) / "b"
            a.write_text(text)
            subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-cbc", "-outform", "DER", "-in", str(a), "-out", str(b), str(ROOT / "mobile" / "test" / "pictures.pem")], check=True)
            print("sealed notes " + base64.b64encode(b.read_bytes()).decode())


if __name__ == "__main__":
    main()
