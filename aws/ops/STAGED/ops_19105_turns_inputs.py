"""ops 19105 - read-only: inputs for the top, bottom and reversal study (Khalid, 2026-12-28: "keep working on adding proven
trend reversal detection tools and top tools and bottom tools to my system that it doesnt have").

1. Market breadth since 1997 from his private Sharadar bank (survivorship-free): for every trading day, over the S&P 500
   members of that day and over every US stock: advancers, decliners, up volume, down volume, how many sit above their
   50- and 200-day averages, and how many made a new 52-week closing high or low. Only these daily COUNTS leave the bank
   (no licensed row, price or name), and only into this private report for the study.
2. Market-wide series the chart already reads through the data proxy: Dow transports, VIX, 3-month VIX, Russell 2000,
   copper, gold (Yahoo bars) and FRED yield curve, Fed target, VIX history.
3. Free sentiment files, if they answer a cloud machine: AAII survey, Cboe put/call history, FINRA margin debt.

Embedded as one gzip+base64 DATA block (a direct run commits only the markdown report). Writes nothing, changes nothing.
Exits 1 only if the breadth could not be built at all."""
import base64
import gzip
import io
import json
import sys
import time
import urllib.error
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402,F401  (the site's sign-in door, for the data proxy)
import sharadar_bank as B  # noqa: E402

NAME = "ops_19105_turns_inputs"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}
YAHOO = ["^DJT", "^VIX", "^VIX3M", "^RUT", "HG=F", "GC=F", "^NYA", "^GSPC"]
FRED = ["T10Y2Y", "T10Y3M", "DFEDTAR", "DFEDTARU", "VIXCLS", "BAMLH0A0HYM2", "NFCI", "DGS10"]
OUTSIDE = {
    "aaii": "https://www.aaii.com/files/surveys/sentiment.xls",
    "cboe_pc_old": "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/totalpc.csv",
    "cboe_pc_eq": "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/equitypc.csv",
    "finra_margin": "https://www.finra.org/sites/default/files/2021-03/margin-statistics.xlsx",
}


def get(u, timeout=90, hdr=None):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=hdr or UA), timeout=timeout)
        return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def members_by_day(doc, days):
    """S&P 500 members on each day, walking the changes back from today's list once."""
    cur = set(doc.get("current") or [])
    ch = sorted(doc.get("changes") or [], key=lambda x: x[0], reverse=True)
    out, j = {}, 0
    for d in sorted(days, reverse=True):
        while j < len(ch) and ch[j][0] > d:
            _, action, t = ch[j][0], ch[j][1], ch[j][2]
            if action == "added":
                cur.discard(t)
            elif action == "removed":
                cur.add(t)
            j += 1
        out[d] = frozenset(cur)
    return out


def breadth(r):
    s3 = B.s3c()
    keys = []
    for y in range(1997, 2027):
        tok = None
        while True:
            kw = {"Bucket": B.BUCKET, "Prefix": "sharadar-bank/sep/d/%d/" % y}
            if tok:
                kw["ContinuationToken"] = tok
            resp = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in resp.get("Contents") or []]
            if not resp.get("IsTruncated"):
                break
            tok = resp.get("NextContinuationToken")
    keys.sort()
    days = [k.rsplit("/", 1)[1][:10] for k in keys]
    r.log("Sharadar day files: %d (%s .. %s)" % (len(days), days[0] if days else "-", days[-1] if days else "-"))
    if not days:
        return None
    sp = B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}
    mem = members_by_day(sp, days)

    def load(k):
        for attempt in range(4):
            try:
                body = s3.get_object(Bucket=B.BUCKET, Key=k)["Body"].read()
                return json.loads(gzip.decompress(body))
            except Exception:  # noqa: BLE001
                time.sleep(1 + attempt)
        return None

    hist = {}          # ticker -> deque of last 252 closeadj
    s50, s200 = {}, {}
    prev = {}
    rows = []
    t0 = time.time()
    with ThreadPoolExecutor(24) as ex:
        for n, (d, doc) in enumerate(zip(days, ex.map(load, keys))):
            if doc is None:
                rows.append([d] + [None] * 18)
                continue
            m = mem[d]
            c = [0] * 18   # S&P: n adv dec upv dnv a50 n50 a200 n200 nh nl | all: n adv dec upv dnv nh nl
            for t, v in doc.items():
                ca, vol = v[5], v[4]
                if not isinstance(ca, (int, float)) or ca <= 0:
                    continue
                q = hist.get(t)
                if q is None:
                    q = hist[t] = deque(maxlen=252)
                    s50[t] = 0.0
                    s200[t] = 0.0
                p = prev.get(t)
                inm = t in m
                vol = vol if isinstance(vol, (int, float)) and vol > 0 else 0
                if p is not None:
                    up, dn = ca > p, ca < p
                    c[11] += 1
                    c[12] += up
                    c[13] += dn
                    if up:
                        c[14] += vol * ca / 1e6
                    elif dn:
                        c[15] += vol * ca / 1e6
                    if inm:
                        c[0] += 1
                        c[1] += up
                        c[2] += dn
                        if up:
                            c[3] += vol * ca / 1e6
                        elif dn:
                            c[4] += vol * ca / 1e6
                if len(q) >= 251:
                    hi, lo = max(q), min(q)
                    if ca > hi:
                        c[16] += 1
                        if inm:
                            c[9] += 1
                    elif ca < lo:
                        c[17] += 1
                        if inm:
                            c[10] += 1
                # rolling sums (closeadj); old values leave the windows
                if len(q) >= 50:
                    s50[t] -= q[-50]
                if len(q) >= 200:
                    s200[t] -= q[-200]
                q.append(ca)
                s50[t] += ca
                s200[t] += ca
                if inm:
                    if len(q) >= 50:
                        c[6] += 1
                        c[5] += ca > s50[t] / 50
                    if len(q) >= 200:
                        c[8] += 1
                        c[7] += ca > s200[t] / 200
                prev[t] = ca
            # tickers not traded today keep their last close (a halt is not a fall)
            rows.append([d] + [round(x, 1) if isinstance(x, float) else x for x in c])
            if n % 1000 == 0:
                r.log("breadth %s: %d days, %.0f s" % (d, n, time.time() - t0))
    return {"cols": ["day", "sp_n", "sp_adv", "sp_dec", "sp_upv", "sp_dnv", "sp_a50", "sp_n50", "sp_a200", "sp_n200",
                     "sp_nh", "sp_nl", "all_n", "all_adv", "all_dec", "all_upv", "all_dnv", "all_nh", "all_nl"],
            "rows": rows}


def main():
    out = {"breadth": None, "yahoo": {}, "fred": {}, "outside": {}}
    with report(NAME) as r:
        r.heading("Top, bottom and reversal study inputs")
        try:
            out["breadth"] = breadth(r)
        except Exception as e:  # noqa: BLE001
            r.log("breadth failed: %s %s" % (type(e).__name__, e))
        for s in YAHOO:
            st, body = 0, b""
            for attempt in range(3):
                st, body = get(PX + "/yf-ohlc?symbol=%s&range=max" % urllib.request.quote(s))
                if st == 200:
                    break
                time.sleep(2 + 3 * attempt)
            n = 0
            if st == 200:
                try:
                    j = json.loads(body)
                    bars = j.get("bars") or j.get("data") or j
                    if isinstance(bars, dict):
                        keys = list(bars)[:6]
                        r.log("%s shape %s" % (s, keys))
                        bars = bars.get("bars") or []
                    rows = []
                    for b in bars:
                        t = b.get("time") or b.get("t") or b.get("date")
                        rows.append([t, b.get("open", b.get("o")), b.get("high", b.get("h")), b.get("low", b.get("l")),
                                     b.get("close", b.get("c")), b.get("volume", b.get("v"))])
                    out["yahoo"][s] = rows
                    n = len(rows)
                except Exception as e:  # noqa: BLE001
                    r.log("%s parse %s: %s" % (s, e, body[:200]))
            r.log("yahoo %s: HTTP %s, %d bars%s" % (s, st, n, (" %s..%s" % (out["yahoo"][s][0][0], out["yahoo"][s][-1][0])) if n else ""))
        for s in FRED:
            st, body = get(PX + "/fred?series=%s&obs=20000" % s)
            n = 0
            if st == 200:
                try:
                    bars = json.loads(body).get("bars") or []
                    out["fred"][s] = [[b["date"], b["value"]] for b in bars if isinstance(b.get("value"), (int, float))]
                    n = len(out["fred"][s])
                except Exception as e:  # noqa: BLE001
                    r.log("fred %s parse %s" % (s, e))
            r.log("fred %s: HTTP %s, %d rows" % (s, st, n))
        for k, u in OUTSIDE.items():
            st, body = get(u, timeout=60)
            ok = st == 200 and len(body) > 2000
            r.log("outside %s: HTTP %s, %d bytes" % (k, st, len(body)))
            if ok:
                out["outside"][k] = base64.b64encode(body).decode()
        blob = base64.b64encode(gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode())).decode()
        b = out["breadth"]
        r.kv(breadth_days=len(b["rows"]) if b else 0, yahoo=len(out["yahoo"]), fred=len(out["fred"]),
             outside=",".join(out["outside"]) or "none", b64_bytes=len(blob))
        if b:
            for row in b["rows"][-3:] + b["rows"][:1] + [b["rows"][len(b["rows"]) // 2]]:
                r.log("sample %s" % row)
        r.lines.append("<!-- DATA turns-inputs %d" % len(blob))
        for i in range(0, len(blob), 3000):
            r.lines.append(blob[i:i + 3000])
        r.lines.append("DATA-END -->")
        if not b:
            r.fail("breadth could not be built")
            sys.exit(1)
        r.ok("breadth %d days, %d Yahoo, %d FRED series" % (len(b["rows"]), len(out["yahoo"]), len(out["fred"])))
    sys.exit(0)


if __name__ == "__main__":
    main()
