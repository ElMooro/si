#!/usr/bin/env python3
"""ops 18907 - the Windows test's own pictures and checks of the coding practice (read only): what the switch looks like in the app."""
from pathlib import Path
import json
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main():
    import base64
    import io
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    get = lambda k: s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()                        # noqa: E731
    with report("ops_18907_practice_in_the_app_picture") as r:
        rep = json.loads(get("data/desktop/e2e/report.json"))
        for c in rep["checks"]:
            if "coding" in json.dumps(c) or "switch" in json.dumps(c) or "program that runs" in json.dumps(c):
                r.log(json.dumps(c)[:500])
        r.log("checks %d, failed %s" % (len(rep["checks"]), rep.get("failed")))
        png = get("data/desktop/e2e/19k13-coding-practice.png")
        try:
            from PIL import Image
            b = io.BytesIO()
            Image.open(io.BytesIO(png)).convert("RGB").save(b, "JPEG", quality=60)
            png = b.getvalue()
        except ImportError:
            pass
        x = base64.b64encode(png).decode()
        r.lines.append("<!-- SHOT app %d bytes" % len(png))
        r.lines += [x[i:i + 3000] for i in range(0, len(x), 3000)]
        r.lines.append("SHOT-END -->")


if __name__ == "__main__":
    main()
