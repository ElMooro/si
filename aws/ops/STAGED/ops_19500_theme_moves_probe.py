"""ops 19500 - read-only look before the winners and losers are added to Hottest themes (Khalid, 2026-12-30 16:38 UTC: "when i click on any
theme on this map it should show me the stocks and etfs affected the most either positively or negatively").

  1. which US-listed stocks each theme's own funds hold (the ETF universe's full lines) and how many of them the strength desk's whole-market
     table measures, what is missing and why, whether its closes and returns equal the ones the page shows today;
  2. what a press on a tile does today, on a laptop and a phone: where the page goes, what shows, cut names, the key's colours.
Writes nothing, starts nothing. Figures and pictures are sealed (some rows are licensed): the public report holds counts only."""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import boto3

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/lambdas/justhodl-theme-heat/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402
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
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval
B = "justhodl-dashboard-live"
s3 = boto3.client("s3")


def get(key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def canon(t):
    return str(t or "").upper().strip().replace("-", ".")


with report("ops_19500_theme_moves_probe") as r:
    out, shots = {}, {}
    doc, stocks, etfs = get("data/theme-heat.json"), get("data/theme-heat/stocks.json"), get("data/theme-heat/etfs.json")
    wide = get("data/strength-wide.json")
    W = {x[0]: dict(zip(wide["cols"], x)) for x in wide["rows"]}
    r.kv(theme_heat=doc["version"], theme_as_of=doc["as_of"], seconds=doc.get("elapsed_seconds"), symbols=doc["coverage"]["symbols"], of=doc["coverage"]["of"],
         missing=len(doc["coverage"]["missing"]), strength=wide["version"], strength_as_of=wide["as_of"], measured=len(W), cols=len(wide["cols"]))
    out["coverage"] = doc["coverage"]
    out["bench"] = {"theme": doc["benchmark"], "strength": wide["benchmark"], "n": wide["universe"]}
    funds = sorted({e for t in THEMES for e in t["etfs"]})

    def lines(f):
        try:
            return f, get("data/warm/etf-universe/holdings/%s.json.gz" % f)
        except Exception as e:  # noqa: BLE001
            return f, {"error": type(e).__name__}
    with ThreadPoolExecutor(8) as pool:
        L = dict(pool.map(lines, funds))
    r.kv(funds=len(funds), funds_without_lines=[f for f in funds if L[f].get("error")], funds_not_in_strength=[f for f in funds if f not in W])
    out["funds"] = {f: {"n": len(L[f].get("rows") or []), "as_of": L[f].get("as_of"), "us": sum(1 for x in L[f].get("rows") or [] if x[6]), "err": L[f].get("error"), "why": (W.get(f) or {}).get("why")} for f in funds}
    per, allm = {}, set()
    for t in THEMES:
        m = {}
        for f in t["etfs"]:
            for x in L[f].get("rows") or []:
                if x[6] and x[0] and x[5] == "US stocks":
                    m[canon(x[0])] = max(m.get(canon(x[0]), 0), x[2] or 0)
        bas = {canon(b) for b in t["basket"]}
        extra = bas - set(m)
        names = set(m) | bas
        allm |= names
        per[t["id"]] = {"held": len(m), "basket_only": sorted(extra), "measured": sum(1 for n in names if n in W), "names": len(names),
                        "not_measured": sorted(n for n in names if n not in W)[:60]}
    r.kv(all_names=len(allm), all_measured=sum(1 for n in allm if n in W))
    r.log("names per theme (measured): %s" % json.dumps({k: [v["names"], v["measured"]] for k, v in per.items()}))
    out["themes"] = per
    aside = {}
    for n in sorted(allm):
        if n in W and W[n]["why"]:
            aside.setdefault(W[n]["why"], []).append([n, W[n]["name"], W[n]["jd"], W[n]["c"], W[n]["x1"], W[n]["x5"], W[n]["x21"], W[n]["x63"], W[n]["mcap"]])
    out["aside"] = aside
    r.kv(set_aside={k: len(v) for k, v in aside.items()})
    small = [n for n in allm if n in W and (W[n]["mcap"] or 0) < 3e8]
    r.kv(under_300m=len(small))
    bh = wide["benchmark"]["h_ret"]
    diffs = []
    for x in stocks["stocks"] + etfs["etfs"]:
        w = W.get(canon(x["t"]))
        if not w:
            continue
        for k, col, h in (("1m", "x21", "m"), ("3m", "x63", "q")):
            a, b = x["ret"].get(k), w.get(col)
            if a is not None and b is not None:
                diffs.append([round(a - (b + bh[h]), 2), x["t"], k, a, round(b + bh[h], 2)])
    diffs.sort(key=lambda d: -abs(d[0]))
    r.kv(compared=len(diffs), over_half_point=sum(1 for d in diffs if abs(d[0]) > 0.5), over_2_points=sum(1 for d in diffs if abs(d[0]) > 2))
    out["diffs"] = diffs[:60]
    out["wide"] = {n: [W[n][c] for c in ("name", "kind", "c", "pc", "x1", "x5", "x21", "x63", "x126", "mcap", "adv", "why", "n")] for n in sorted(allm | set(funds)) if n in W}
    out["corp"] = doc["coverage"].get("corporate_actions")
    # ---- a press today
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, w, h in (("laptop", 1440, 720), ("phone", 390, 844)):
            kw = {"viewport": {"width": w, "height": h}}
            if w < 640:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto("https://justhodl.ai/theme-heat.html?n=%d" % time.time(), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-th-ready')"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(3000)
            page.evaluate("() => document.getElementById('s-map').scrollIntoView({block:'start'})")
            page.wait_for_timeout(1200)
            shots[name + "-map"] = page.screenshot(type="jpeg", quality=70)
            before = safe_eval(page, """() => { const cells = [...document.querySelectorAll('#th-map .th-cell')]; const lg = document.querySelector('.th-legend span');
              return {y: scrollY, cells: cells.length, cut: cells.filter(c => { const b = c.querySelector('b'); return b && b.scrollWidth > b.clientWidth + 1; }).length, nolabel: cells.filter(c => !c.querySelector('b')).length,
                legend: lg ? getComputedStyle(lg).backgroundImage : '', first: cells[0] && getComputedStyle(cells[0]).backgroundColor, last: cells.length && getComputedStyle(cells[cells.length-1]).backgroundColor, inw: innerWidth, inh: innerHeight}; }""")
            sel = "#th-map .th-cell[data-key='retail']"
            (page.tap if w < 640 else page.click)(sel, timeout=8000)
            page.wait_for_timeout(2500)
            after = safe_eval(page, """() => { const t = document.getElementById('th-d-title').getBoundingClientRect(), s = document.getElementById('th-d-stocks').getBoundingClientRect(), f = document.getElementById('th-d-etfs').getBoundingClientRect();
              return {y: scrollY, title: document.getElementById('th-d-title').textContent, title_top: t.top, funds_top: f.top, stocks_top: s.top, rows: document.querySelectorAll('#th-d-stocks tbody tr').length}; }""")
            shots[name + "-after-press"] = page.screenshot(type="jpeg", quality=70)
            r.kv(**{name: json.dumps({"before": before, "after": after, "errors": errs[:3]})[:1500]})
            ctx.close()
        br.close()
    sealed = seal(json.dumps({"out": out, "shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}), CERT)
    r.lines.append("<!-- SEALED")
    r.lines.append(sealed)
    r.lines.append("SEALED-END -->")
    r.ok("read")
