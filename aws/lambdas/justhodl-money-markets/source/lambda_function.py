"""justhodl-money-markets 1.1.0: the Money markets page and phone screen, every evening, on the system's own clock.

Khalid, 2027-01-01: "build an engine and page that track money markets. And have that in my desktop app and phone app".  Until Jan 1 2027 GitHub's
timer started it and came hours late, so EventBridge Scheduler starts it now, on time; GitHub's timer (money-markets.yml) is only the spare: it runs
later in the night and does nothing when the day's figures are in.

Reads   the official offices in mk_sources.py (free, no paid source), and files other engines already publish
Keeps   money-markets-bank/v1/ (private)   each source's last good copy, and the numpy this engine computes with (one pinned file, checked every time)
Writes  data/money-markets.json            the page
        data/money-markets/h/<id>.json     one line of history each
        data/money-markets/phone.json      the phone screen
Once a day; starts nothing."""
import hashlib
import io
import os
import shutil
import sys
import urllib.request
import zipfile

NUMPY = "numpy-2.3.5-cp312-cp312-manylinux_2_27_aarch64.manylinux_2_28_aarch64.whl"
SHA = "8b973c57ff8e184109db042c842423ff4f60446239bd585a5131cc47f06f789d"
URL = "https://files.pythonhosted.org/packages/74/78/fcd41e5a0ce4f3f7b003da85825acddae6d7ecb60cf25194741b036ca7d6/" + NUMPY
BUCKET, HELD = "justhodl-dashboard-live", "money-markets-bank/v1/lib/" + NUMPY


def web(url):
    with urllib.request.urlopen(url, timeout=60) as f:
        return f.read()


def numbers(s3, at="/tmp/mk-numpy", sha=SHA, ask=web):
    """numpy unpacked at `at`: from the private bank, or once from the Python package index; only the exact file named above is ever opened"""
    if os.path.isdir(at):
        return at
    good = lambda b: hashlib.sha256(b).hexdigest() == sha  # noqa: E731
    try:
        b = s3.get_object(Bucket=BUCKET, Key=HELD)["Body"].read()
    except Exception:  # noqa: BLE001 the first run has none yet
        b = b""
    if not good(b):
        b = ask(URL)
        if not good(b):
            raise RuntimeError("numpy came back as another file than the one pinned")
        s3.put_object(Bucket=BUCKET, Key=HELD, Body=b, ContentType="application/octet-stream", CacheControl="no-store")
    shutil.rmtree(at + ".part", ignore_errors=True)
    zipfile.ZipFile(io.BytesIO(b)).extractall(at + ".part")
    os.replace(at + ".part", at)
    return at


def lambda_handler(event, context):
    import mk_store as S
    sys.path.insert(0, numbers(S.s3()))
    import mk_run
    doc = mk_run.main()
    return {"ok": True, "generated_at": doc["generated_at"], "as_of": doc["as_of"], "rows": len(doc["rows"]), "state": doc["now"]["state"]}
