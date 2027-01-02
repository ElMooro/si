"""ops 19502 - Hottest themes 1.2.0: wait for the deploy, run the two new files alone ({"only": "moves"}), read them back (Khalid, 2026-12-30
16:38 and 16:47 UTC). Counts are public; the lists are sealed."""
from pathlib import Path
import gzip
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEIzCCAougAwIBAgIUe1R6ATm81G5yGAHBV+VSvw+MH2MwDQYJKoZIhvcNAQEL
BQAwITEfMB0GA1UEAwwWb3BzLXNlYWxlZC10aGVtZS1tb3ZlczAeFw0yNjEyMzAx
NjQyMDZaFw0yNzAyMDgxNjQyMDZaMCExHzAdBgNVBAMMFm9wcy1zZWFsZWQtdGhl
bWUtbW92ZXMwggGiMA0GCSqGSIb3DQEBAQUAA4IBjwAwggGKAoIBgQDM3MUc5czs
u2pewOncb/iepVnBM37n8hJPG0aXSsZ1OE4rQGacvOanmH+EPUMkUFEizkHWTPd7
N11FDToTGapvR+APatrc0pd7FGSjAngDvMrsSZyfMwl7402O85s6JmN0kdZ97UBw
WUpdO1XHAUu4/ydmB2cdMCrvrPUWobbEVgVUM43Sg+v47XGHXS+0zYAcTMukbxTC
hzZOu80WbpO1f12KAXekeJDQ5+EGEGmStCgmkJMkYDo/2Ggj8OFCRj8U/TP8M0j1
T90UAex7Y+DENH8V3fts/bbdq6ThNPBEkWnmqBsKVdHlL5TqFXf8iNGGrTjDelsC
RnV6VaMRfDBonPF6pDlM/6sN2ZMWd14g+I9DTdhvJBep4zkrSTy7v2nATFk0CqCq
BvEI5wPWPEQHGagTKuUwRGF9RpiFFWC4VtkfSq7yeg8mmXYBDeZaYQRx5A6yRfSq
VDRJIKXXaDLZ+54hXnvshJkLMEH2XayQsz3dXtImTLGmyo08iflg9rkCAwEAAaNT
MFEwHQYDVR0OBBYEFEMWuWy35x3Mk0dxxTFH03UPKbheMB8GA1UdIwQYMBaAFEMW
uWy35x3Mk0dxxTFH03UPKbheMA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZIhvcNAQEL
BQADggGBAFR0U5RgGgg6FNc4jVMCU+lQ+eoCxr3LRjA6tc8hr//bqZ0a6Ipk6kqA
8sSOyt56bNkWmuwz3yWz5sK1Hj6vhWteuGz2JPzHK6y/PfPdrpqTzgkPhNjEPabt
mEoh4PC6K0yLaLmDgyf8t21CkTDyEorUbHeVLLAPdVCCuBBtrKxBcIBBe2pY/K0Y
oPNiR68oYZtpY9VOVI86lBqrx0jV6Oo5os48741Rm9Jfh/4cbXNx+H6VhlLp1mcL
9cxgMWMfr0wBdLoPYIP5zGP7wZdfR1FRVXa/1J+iwYY/jcbYnJrzEbx/BYA+iZVN
3U5vVjUNhwwcA7pCKIAPaWEB7ig96G8SF8hOnvLdW/Wjw3Fg5rBPdsEFgkZ5ndhU
M9duF20SeI33865U/qzaKWWlQZ+RUGPXrbL/a1weYLPDiHS8K1nh+/O8FeRwr4t9
NN6MYfN74iTHykEQ5g+RUmiB7jBnrj2HGraNCODq+1gdSUQDiafekxwhlWtoVo6L
TRzYRaqEng==
-----END CERTIFICATE-----
"""
B, FN = "justhodl-dashboard-live", "justhodl-theme-heat"
s3 = boto3.client("s3")
lam = boto3.client("lambda", config=Config(read_timeout=880, retries={"max_attempts": 0}))


def get(key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def has_it():
    import io
    import urllib.request
    import zipfile
    f = lam.get_function(FunctionName=FN)
    if f["Configuration"].get("LastUpdateStatus") != "Successful":
        return False
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
    want = {n: (ROOT / "aws/lambdas/justhodl-theme-heat/source" / n).read_bytes() for n in ("lambda_function.py", "th_moves.py")}
    return all(n in z.namelist() and z.read(n) == b for n, b in want.items())


with report("ops_19502_theme_moves_run") as r:
    t0 = time.time()
    while not has_it():
        if time.time() - t0 > 1500:
            r.fail("the new code is not deployed")
            sys.exit(1)
        time.sleep(20)
    r.log("deployed after %d s" % (time.time() - t0))
    a = lam.invoke(FunctionName=FN, Payload=json.dumps({"only": "moves"}).encode(), LogType="Tail")
    import base64
    tail = base64.b64decode(a.get("LogResult", "")).decode(errors="replace")
    body = a["Payload"].read().decode()
    r.log("answer: " + body[:900])
    r.log("REPORT: " + " ".join(x for x in tail.splitlines() if x.startswith("REPORT")))
    if a.get("FunctionError"):
        r.log(tail[-1500:])
        r.fail("the run failed")
        sys.exit(1)
    mv, hot, doc = get("data/theme-heat/moves.json"), get("data/theme-heat/hot-stocks.json"), get("data/theme-heat.json")
    r.log("moves.json %d bytes, hot-stocks.json %d bytes" % tuple(s3.head_object(Bucket=B, Key=k)["ContentLength"] for k in ("data/theme-heat/moves.json", "data/theme-heat/hot-stocks.json")))
    none = {k: sum(1 for x in mv["rows"].values() if x[i + 1] is None) for i, k in enumerate("dwmqy")}
    r.log("rows %d, missing by window %s, windows start %s, check %s" % (len(mv["rows"]), none, mv["at"], mv["check"]))
    r.log("no company value: %d; no name: %d" % (sum(1 for x in mv["rows"].values() if x[6] is None), sum(1 for x in mv["rows"].values() if not x[0])))
    r.log("stocks per theme: " + ", ".join("%s %d/%d" % (i, len(t["stocks"]), len(t["funds"])) for i, t in mv["themes"].items()))
    r.log("hot: eligible %d, list %d, with no theme %d, first day %s" % (hot["eligible"], len(hot["list"]), sum(1 for t in hot["list"] if not hot["rows"][t][-1]), hot["first_day"]))
    show = {}
    for th in doc["themes"]:
        m = mv["themes"][th["id"]]
        for w, i in (("d", 1), ("m", 3), ("y", 5)):
            xs = sorted((t for t in m["stocks"] if mv["rows"][t][i] is not None), key=lambda t: -mv["rows"][t][i])
            show[th["id"] + " " + w] = [[t, mv["rows"][t][i]] for t in xs[:4]] + ["..."] + [[t, mv["rows"][t][i]] for t in xs[-4:]]
    blanks = {t: x for t, x in mv["rows"].items() if x[8]}
    old = {x["t"]: x for x in get("data/theme-heat/stocks.json")["stocks"]}
    out = {"show": show, "blanks": blanks, "hot": [[t] + hot["rows"][t] for t in hot["list"]], "through": hot["through"], "by": hot["by_theme"],
           "noname": [t for t, x in mv["rows"].items() if not x[0]], "nocap": [t for t, x in mv["rows"].items() if x[6] is None][:200], "bench": mv["bench"]}
    r.lines.append("<!-- SEALED")
    r.lines.append(seal(json.dumps(out), CERT))
    r.lines.append("SEALED-END -->")
    r.ok("both files read back")
