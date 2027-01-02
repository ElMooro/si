"""ops 18765 - the Windows test's own picture of the side bar with the YouTube transcripts icon, for the answer to Khalid (read only). The
site is his alone, so the picture leaves here encrypted to the session's certificate, never in the clear."""
from pathlib import Path
import base64
import io
import json
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import boto3  # noqa: E402
from ops_report import report  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEBTCCAm2gAwIBAgIUW45R2WdWZxDsXvouNUR5OXR8EawwDQYJKoZIhvcNAQEL
BQAwEjEQMA4GA1UEAwwHcGljdHVyZTAeFw0yNjEyMjgwMjM5NTBaFw0yNzAxMjcw
MjM5NTBaMBIxEDAOBgNVBAMMB3BpY3R1cmUwggGiMA0GCSqGSIb3DQEBAQUAA4IB
jwAwggGKAoIBgQDV4ma4GiMJ/8DepbOushZbx6SYAmEV2CzZf+coTAMozKo5OES7
hHEMO+3JWWHi3awlq+eVpFy0mAiUQL0J+ylFV7Yofu2eRT/T8ltG12aScWoAOTGl
2bPN1Q28dZtzZcMNM736hjzZuWwaS1suhUs+UWesk0UJUFCsY2n3VFVrsa00dpnM
6pwI+eYMHCqZXVtfLJycZ38Tlh6zSiYbjd83ul4JtuXjISfkVBBtT+YZoByOQA3J
Q7s6eo4O3KKccQSCFEhfkvcwCadjF0Zh7iR8unjh9d7OQAhfAGzrZoDsJUAFYUMG
prb41T/RaHw4gxRsP3rN++r3fZXXCvUNkbRiYRF7iuvYV9BeI+fXOhl0CPZ59ILi
vniRFmx9wnPCHhkr5yBuPXcQSyyH0jBf3I1gSl/CPx680iYRXBrpSq5pWtOAhFM0
9iE6h4PCruFoYsACoifbI5XR9PNmAUWbyCjzNYrKSiwJb//l7qTJVO+PPayqLcbH
dbHiDrni1jgW3nMCAwEAAaNTMFEwHQYDVR0OBBYEFFbcrKchqQggSxIlZAliNPsh
NWKaMB8GA1UdIwQYMBaAFFbcrKchqQggSxIlZAliNPshNWKaMA8GA1UdEwEB/wQF
MAMBAf8wDQYJKoZIhvcNAQELBQADggGBAEn5yxaSdMlHkI1sjGDnqJmQgUZ64QWN
a1FpepIuuEnMrCzDXHBeqp7gT/2/RvRFFPNJbbgSZ71yyQBi+qST03iMmDOsMfBL
zgAVNcz6WGle9UD+0Gdo633mYannWaeCD/tEre+owDnhaxPBKnKcVMM8YIzZ1z5L
8/r4GOnVzwe45MOzLmKsm9adLb+yeB6SdBf1WF5jpTMmnFurBCZDCxWlc0yl2qZD
fF7uQjZtXI0XDZwSxrRLVpTkkMeBc59rRU0W4S4hjrQEG2UdXySiETXSklg8fEkA
L0oaXzxZb9pslKiFFu4fyIPu+zghjgtDtEXA4Os4k5QCHMjJ6dJpAFsOnbf/MyMo
JgzWO4pyeWDJUu1uEciVY0966MEbpqjOuw23LeASqMAYzzPxbXrPs/GBh/YHm91U
rNs76iikYl5/q2mqNozCvV0evAjf4LH3znmaP0Uzlwwp72wM+W9RtVIY8mogSf4D
Z/aq7JGX8VwKBiabiC2q/8XEFANmYvU0Lg==
-----END CERTIFICATE-----
"""


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    def get(k):
        o = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/desktop/e2e/" + k)
        return o["Body"].read(), o["LastModified"]
    with report("ops_18765_icon_picture") as r:
        doc = json.loads(get("report.json")[0])
        for c in doc["checks"]:
            if "YouTube" in json.dumps(c):
                r.log(json.dumps(c)[:400])
        r.log("checks %d, failed %s" % (len(doc["checks"]), doc.get("failed")))
        png, when = get("00b1-ai-icons-laptop.png")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "pillow"], check=True, stdout=subprocess.DEVNULL)
        from PIL import Image
        b = io.BytesIO()
        Image.open(io.BytesIO(png)).convert("RGB").save(b, "JPEG", quality=80)
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "c.pem").write_text(CERT)
            (Path(d) / "p").write_bytes(b.getvalue())
            x = subprocess.run(["openssl", "cms", "-encrypt", "-aes256", "-binary", "-outform", "DER", "-in", d + "/p", d + "/c.pem"], check=True, capture_output=True).stdout
        x = base64.b64encode(x).decode()
        r.log("picture of %s, %d bytes, sealed" % (when, len(b.getvalue())))
        r.lines.append("<!-- SEALED")
        r.lines += [x[i:i + 3000] for i in range(0, len(x), 3000)]
        r.lines.append("SEALED-END -->")


if __name__ == "__main__":
    main()
