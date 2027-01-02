"""ops 19501 - read-only: the closes behind Hottest themes' winners and losers held against a second source (Khalid, 2026-12-30 16:38 UTC).
The strength desk's table (daily bank of every US listing) against the private Sharadar bank on the same days, for every stock the theme funds
hold; the few names where the page's own bars differ; the one-day jumps no split explains; the names the table leaves out. Writes nothing.
Counts are public, figures sealed (licensed rows)."""
from pathlib import Path
import gzip
import json
import statistics
import sys
import urllib.parse
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-theme-heat/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402,F401
import polygon_bankfirst as P  # noqa: E402
import sharadar_pit as SP  # noqa: E402
from sealed_report import seal  # noqa: E402
from th_catalog import THEMES  # noqa: E402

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
B = "justhodl-dashboard-live"
s3 = boto3.client("s3")


def get(key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def canon(t):
    return str(t or "").upper().strip().replace("-", ".")


with report("ops_19501_theme_moves_second_source") as r:
    out = {}
    wide = get("data/strength-wide.json")
    W = {x[0]: dict(zip(wide["cols"], x)) for x in wide["rows"]}
    spy = P.bars("SPY", sessions=300, complete_only=False)
    days = [b["date"] for b in spy]
    i = days.index(wide["as_of"])
    at = {k: days[i - n] for k, n in (("now", 0), ("d", 1), ("w", 5), ("m", 21), ("q", 63), ("y", 252))}
    r.kv(as_of=wide["as_of"], days=at)
    SH = {k: {**SP.prices_on(d, "sep"), **SP.prices_on(d, "sfp")} for k, d in at.items()}
    r.kv(second_source_rows={k: len(v) for k, v in SH.items()})
    names = set()
    for t in THEMES:
        names |= {canon(b) for b in t["basket"]} | set(t["etfs"])
        for f in t["etfs"]:
            try:
                L = get("data/warm/etf-universe/holdings/%s.json.gz" % f)
            except Exception:  # noqa: BLE001
                continue
            names |= {canon(x[0]) for x in L["rows"] if x[6] and x[0] and x[5] == "US stocks"}
    bh = wide["benchmark"]["h_ret"]
    diffs, n = [], {k: [0, 0, 0] for k in "dwmq"}
    for t in sorted(names):
        w = W.get(t)
        if not w:
            continue
        a = (SH["now"].get(t) or SH["now"].get(t.replace(".", "-")) or {}).get("close")
        for k, col in (("d", "x1"), ("w", "x5"), ("m", "x21"), ("q", "x63")):
            b = (SH[k].get(t) or SH[k].get(t.replace(".", "-")) or {}).get("close")
            if a and b and w[col] is not None:
                x, y = w[col] + bh[k], (a / b - 1) * 100
                n[k][0] += 1
                n[k][1] += abs(x - y) <= 0.05
                n[k][2] += abs(x - y) > 1
                if abs(x - y) > 0.3:
                    diffs.append([round(x - y, 2), t, k, round(x, 2), round(y, 2), w["why"]])
    r.kv(compared_equal_over_1_point=n)
    out["diffs"] = sorted(diffs, key=lambda d: -abs(d[0]))[:120]
    look = {}
    for t in ("MOD", "AMT", "RTX", "MDT", "QBTS", "SPWR", "LU", "CABA", "MPLT"):
        eod = P.bars(t, sessions=300, complete_only=False)
        q = "https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=%s&range=max&interval=1d" % urllib.parse.quote(t)
        px = json.loads(urllib.request.urlopen(urllib.request.Request(q, headers={"User-Agent": "JustHodlOps/1.0"}), timeout=60).read())
        pr = {}
        import datetime as D
        for b in px.get("bars") or px.get("data") or []:
            tt = (b.get("time") or b.get("t")) if isinstance(b, dict) else b[0]
            c = (b.get("close") or b.get("c")) if isinstance(b, dict) else b[4]
            pr[D.datetime.utcfromtimestamp(tt / 1000 if tt > 1e11 else tt).strftime("%Y-%m-%d") if isinstance(tt, (int, float)) else str(tt)[:10]] = c
        e = {b["date"]: b["c"] for b in eod}
        look[t] = {"source": px.get("source"), "at": {k: [d, e.get(d), pr.get(d), (SH[k].get(t) or {}).get("close"), (SH[k].get(t) or {}).get("closeunadj"), (SH[k].get(t) or {}).get("closeadj")] for k, d in at.items()},
                   "steps": [[d, e[d], pr.get(d)] for d in sorted(e)[-130:] if pr.get(d) and abs(e[d] / pr[d] - 1) > 0.002][:12]}
        jd = (W.get(t) or {}).get("jd")
        if jd and jd in e:
            ks = [b["date"] for b in eod]
            j = ks.index(jd)
            dv = [b["c"] * (b.get("v") or 0) for b in eod]
            look[t]["jump"] = {"day": jd, "closes": [e[k] for k in ks[max(0, j - 3):j + 3]], "dollars": round(dv[j]), "usual": round(statistics.median(dv[max(0, j - 20):j]))}
    out["look"] = look
    miss = sorted(t for t in names if t not in W)
    out["missing"] = {t: ([len(b), b[-1]["date"], b[-1]["c"], b[-1].get("v")] if (b := P.bars(t, complete_only=False)) else None) for t in miss}
    r.kv(not_in_table=len(miss), of_them_with_bars_to_the_last_day=sum(1 for v in out["missing"].values() if v and v[1] == wide["as_of"]))
    # how often a big one-day step inside the year's window would sit behind the year figure
    r.lines.append("<!-- SEALED")
    r.lines.append(seal(json.dumps({"out": out}), CERT))
    r.lines.append("SEALED-END -->")
    r.ok("read")
