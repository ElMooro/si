"""ops 15000 - read-only: inputs for the hedge fund tools batch 4 study (Khalid, 2026-12-22: "Do deep research and add any
tools taht hedge funds and institutional investors use that arent in my system yet").

Reads free public files only:
  * Kenneth R. French Data Library (Dartmouth), monthly: Fama/French 5 factors 2x3, momentum, short- and long-term
    reversal, developed-markets 5 factors + momentum, 10 industry portfolios
  * Cboe index history CSVs: COR3M (3-month implied correlation), VVIX, VIX
  * the factor model engine's cached French daily files (factor-model-bank/v1/kf.json.gz), read only

Writes aws/ops/reports/15000-inst-inputs.json.gz. Changes nothing in the account. Exits 1 only when nothing could be read.
"""
import gzip
import io
import json
import sys
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_15000_inst_tools_inputs"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research; factor study)"}
KF = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/"
FILES = {
    "ff5": "F-F_Research_Data_5_Factors_2x3_CSV.zip",
    "mom": "F-F_Momentum_Factor_CSV.zip",
    "str": "F-F_ST_Reversal_Factor_CSV.zip",
    "ltr": "F-F_LT_Reversal_Factor_CSV.zip",
    "dev5": "Developed_5_Factors_CSV.zip",
    "devmom": "Developed_Mom_Factor_CSV.zip",
    "ind10": "10_Industry_Portfolios_CSV.zip",
}
CBOE = {
    "COR3M": "https://cdn.cboe.com/api/global/us_indices/daily_prices/COR3M_History.csv",
    "VVIX": "https://cdn.cboe.com/api/global/us_indices/daily_prices/VVIX_History.csv",
    "VIX": "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv",
}


def get(u, timeout=90):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
        return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def parse_monthly(text):
    """First block of monthly rows (YYYYMM, values) with its header; percent values kept as given."""
    cols, rows, started = None, [], False
    for line in text.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if not started:
            if len(parts) > 1 and parts[0] == "" and any(parts[1:]):
                cols = parts[1:]
                started = True
            continue
        if len(parts) < 2 or not parts[0].isdigit():
            if rows:
                break
            continue
        if len(parts[0]) != 6:
            break
        try:
            rows.append([parts[0]] + [float(x) for x in parts[1:len(cols) + 1]])
        except ValueError:
            continue
    return cols, rows


def main():
    out = {"note": "Inputs for hedge fund tools batch 4, read by ops 15000.", "kf": {}, "cboe": {}, "errors": {}}
    with report(NAME) as r:
        r.section("1. French monthly files")
        for k, name in FILES.items():
            st, raw = get(KF + name)
            if st != 200:
                out["errors"][k] = st
                r.warn("%s: HTTP %s" % (k, st))
                continue
            try:
                z = zipfile.ZipFile(io.BytesIO(raw))
                text = z.read(z.namelist()[0]).decode("latin-1")
                cols, rows = parse_monthly(text)
                out["kf"][k] = {"cols": cols, "rows": rows}
                r.kv(**{k: "%d rows %s..%s" % (len(rows), rows[0][0] if rows else "", rows[-1][0] if rows else "")})
            except Exception as e:  # noqa: BLE001
                out["errors"][k] = type(e).__name__
        r.section("2. Cboe")
        for k, u in CBOE.items():
            st, raw = get(u)
            if st != 200:
                out["errors"][k] = st
                continue
            lines = raw.decode("latin-1").splitlines()
            out["cboe"][k] = lines
            r.kv(**{k: "%d lines, last %s" % (len(lines), lines[-1][:40] if lines else "")})
        r.section("3. factor model cache")
        try:
            raw = boto3.client("s3").get_object(Bucket=BUCKET, Key="factor-model-bank/v1/kf.json.gz")["Body"].read()
            kf = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            out["kf_daily_keys"] = list((kf.get("files") or {}).keys())
            r.kv(kf_daily=",".join(out["kf_daily_keys"]))
        except Exception as e:  # noqa: BLE001
            out["errors"]["kf_daily"] = type(e).__name__
        if not out["kf"] and not out["cboe"]:
            r.fail("nothing read: %s" % json.dumps(out["errors"]))
            sys.exit(1)
        p = ROOT / "aws" / "ops" / "reports" / "15000-inst-inputs.json.gz"
        p.write_bytes(gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9))
        r.kv(errors=json.dumps(out["errors"]))
        r.ok("inputs written to aws/ops/reports/15000-inst-inputs.json.gz")


if __name__ == "__main__":
    main()
