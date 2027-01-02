#!/usr/bin/env python3
"""ops 19023 - starts one run of the watchlist data (3.36.0) and leaves it to finish; ops 19024 reads the rows back."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
NAME = "ops_19023_office_rows_start"


def main():
    import io
    import urllib.request
    import zipfile
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as rep:
        f = lam.get_function(FunctionName="justhodl-tradingview")
        code = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
        ready = b"v3.36.0" in code.read("lambda_function.py") and "yearly_web.py" in code.namelist()
        print("code ready", ready, f["Configuration"]["LastModified"])
        rep.kv(ready=ready)
        if not ready:
            sys.exit(1)
        print("start", lam.invoke(FunctionName="justhodl-tradingview", InvocationType="Event", Payload=b"{}")["StatusCode"])
    print("GREEN")


if __name__ == "__main__":
    main()
