#!/usr/bin/env python3
"""ops 17804 - the Windows app run's own pictures of the Post to X icon, the button and his posts list (Khalid Jan 1 00:04 UTC).
Reads the test pictures of data/desktop/e2e and keeps only the parts that hold no licensed prices."""
from pathlib import Path
import base64
import io
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import subprocess
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pillow"], check=True)
    import boto3
    from PIL import Image
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_17804_x_windows_pictures") as r:
        for k, cut in (("00j17v-post-to-x-panel", (0, 0, 0.45, 1)), ("00b-coloured-buttons", (0, 0, 0.17, 1)), ("01-chart-home", (0, 0, 0.6, 0.2)), ("19x2-post-to-x", (0, 0, 1, 1)), ("19x3-your-posts", (0, 0, 1, 1))):
            try:
                o = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/desktop/e2e/%s.png" % k)
                im = Image.open(io.BytesIO(o["Body"].read())).convert("RGB")
                r.log("%s %s %s" % (k, o["LastModified"], im.size))
                im = im.crop((int(cut[0] * im.width), int(cut[1] * im.height), int(cut[2] * im.width), int(cut[3] * im.height)))
                b = io.BytesIO()
                im.save(b, "JPEG", quality=72)
                t = base64.b64encode(b.getvalue()).decode()
                r.lines.append("<!-- SHOT %s %d bytes" % (k, b.tell()))
                r.lines += [t[i:i + 3000] for i in range(0, len(t), 3000)]
                r.lines.append("SHOT-END -->")
            except Exception as e:
                r.log("%s: %s" % (k, str(e)[:200]))


if __name__ == "__main__":
    main()
