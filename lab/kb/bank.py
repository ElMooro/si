"""Once a month, after the private Sharadar bank's reload (khalid-bases-record.yml): every US stock and fund since 1997, the ones that are gone
included, from days into months; how each behaved in every fall of the S&P 500; the share counts of the industry funds since their first day.
Private files only (khalid-base-bank/v1/); prints counts."""
import json
import multiprocessing as mp
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.join(ROOT, "scripts", "khalid_ind"), os.path.join(ROOT, "aws", "shared"),
                os.path.join(ROOT, "aws", "lambdas", "justhodl-where-to-hide", "source"), os.path.join(ROOT, "aws", "lambdas", "justhodl-etf-bank", "source")]
import numpy as np  # noqa: E402

import copp_gate  # noqa: E402
import industry_etf_catalog as C  # noqa: E402
import kb_cond as Q  # noqa: E402
import kb_core as K  # noqa: E402
import kb_double as W2  # noqa: E402
import kb_tape as M  # noqa: E402
from kb_store import BANK, Store  # noqa: E402

G, T0 = {}, time.time()


def say(*a):
    print(*a, "%ds" % (time.time() - T0), flush=True)


def one(t):
    import tape
    first, z = G["names"][t]
    z = M.steady(z)
    n = len(z["c"])
    r = M.months_of(z, G["month"][first:first + n], tape.faults(z["a"]))
    num, m = G["num"][first:first + n], G["month"][first:first + n]
    r["g"] = M.own_copp(num, z["c"], m)
    r["dw"], r["dm"] = W2.months(num, z["c"], m)
    return t, r, M.falls(z["a"], z["d"], first, G["spans"])


def build(s, kind, spans):
    import bisect

    import tape
    days, names = tape.load(kind=kind, procs=4)
    say(kind, len(names), "names", len(days), "days")
    months = sorted({d[:7] for d in days})
    ix = {m: i for i, m in enumerate(months)}

    def at(d):
        return bisect.bisect_right(days, d) - 1
    G.update(names=names, month=np.array([ix[d[:7]] for d in days]), num=np.array([copp_gate.day_number(d) for d in days]), spans=[(at(c["d"]), at(c["low"])) if c["d"] >= days[0] else (10 ** 9, 10 ** 9) for c in spans])
    with mp.get_context("fork").Pool(4) as p:
        got = p.map(one, sorted(names), chunksize=64)
    ep = np.stack([e for _, _, e in got])
    full = M.pack([(t, r) for t, r, _ in got], months, days[-1])
    full["ep"] = ep
    say(kind, "whole record MB %.1f" % (s.put_npz(BANK + "full-%s.npz" % kind, full) / 1e6))
    live = [i for i, (t, r, _) in enumerate(got) if names[t][0] + len(names[t][1]["c"]) >= len(days) - 10]
    bank = M.pack([(got[i][0], got[i][1]) for i in live], months, days[-1])
    bank["ep"] = ep[live]
    say(kind, len(live), "still trading, MB %.1f" % (s.put_npz(BANK + "bank-%s.npz" % kind, bank) / 1e6))
    return full


def http(u):
    import gzip
    import urllib.request
    err = None
    for k in range(3):
        try:
            q = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept": "*/*", "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(q, timeout=90) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(2 * (k + 1))
    raise err


SCREEN = ("https://www.ishares.com/us/product-screener/product-screener-v3.1.jsn?dcrPath=/templatedata/config/product-screener-v3/data/en/us-ishares/"
          "ishares-product-screener-backend-config&siteEntryPassthrough=true")
BOOK = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v1/get-fund-document?appSubType=ISHARES&appType=PRODUCT_PAGE"
        "&component=fundDownload&locale=en_US&portfolioId=%s&targetSite=us-ishares&userType=individual")
NAVS = "https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/navhist-us-en-%s.xlsx"


def funds(s):
    """every day's shares outstanding of the industry and sector funds since each fund's first day, from BlackRock's and State Street's own files"""
    from concurrent.futures import ThreadPoolExecutor

    import eb_parse as E
    want, out = set(C.all_etfs()), {}
    cat = E.ishares_screener(http(SCREEN).decode("utf-8", "replace"))

    def ask(t):
        try:
            rows = E.ishares_workbook(http(BOOK % cat[t]["pid"]))["history"] if t in cat else E.ssga_history(http(NAVS % t.lower()), t)[1]
            return t, sorted([r[0], r[1], r[2]] for r in rows)
        except Exception:  # noqa: BLE001 another issuer's fund, or no answer: the share counts the site keeps itself since 2025 are used
            return t, []
    with ThreadPoolExecutor(4) as ex:
        for t, h in ex.map(ask, sorted(want)):
            if h:
                out[t] = h
    old = s.js(BANK + "funds.json.gz", True) or {}
    for t, v in old.items():
        v = v.get("h") if isinstance(v, dict) else v
        if t not in out and v:
            out[t] = v
    s.put(BANK + "funds.json.gz", out, private=True)
    say("funds with their own share counts", len(out), "of", len(want))


def main(parts):
    import wh_core as W
    s = Store()
    spx = sorted((r[0], r[1]) for r in s.js("market-cycle-bank/v1/live-SPX.json.gz")["rows"] if r[1])
    spans = [{k: c[k] for k in ("name", "d", "low", "fall", "back", "open")} for c in W.crises(spx, "1997-01-01", Q.FALL)]
    if "sep" in parts:
        build(s, "sep", spans)
    if "sfp" in parts:
        f = build(s, "sfp", spans)
        i = [str(x) for x in f["names"]].index("SPY")
        s.put(BANK + "falls.json.gz", {"spans": spans, "spy": [[None if not np.isfinite(v) else float(v) for v in r] for r in f["ep"][i]], "spx": [[d, p] for d, p in spx]}, private=True)
        say(len(spans), "falls of the S&P 500")
    if "funds" in parts:
        funds(s)


if __name__ == "__main__":
    main(sys.argv[1:] or ["sep", "sfp", "funds"])
