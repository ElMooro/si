from common import *
L = "VWEHX VUSTX VFITX VFISX VBMFX VWITX VWAHX VIPSX VGSIX VGENX VGHCX VEURX VPACX VEIEX VFINX NAESX VIVAX VIGRX FSPTX FSELX FSCSX FBIOX FSPHX FSRBX FIDSX FSRPX FSHOX FSAIX FSDAX FSENX FNARX FSAGX FSUTX FSDPX FSCHX FSCPX FDFAX FSPCX FSTCX FBMPX FSAVX FSRFX FSLBX FDCPX FRESX PRHYX FAGIX FCVSX VCVSX PREMX FNMIX SPHIX SAMHX FFRHX EIBLX LFRAX CPREX PFF AWF HYT ^SP500-40 ^GSPC ^NDX ^RUT GCUSD EWJ XCCC BKLN PRPFX".split()
def h(s):
    r = fmp("historical-price-eod/dividend-adjusted", symbol=s, **{"from": "1985-01-01", "to": "2026-12-31"}); 
    if not isinstance(r, list) or not r: r2 = fmp("historical-price-eod/light", symbol=s, **{"from": "1985-01-01", "to": "2026-12-31"}); return s, "light", len(r2) if isinstance(r2, list) else r2, (r2[-1], r2[0]) if isinstance(r2, list) and r2 else None
    return s, "adj", len(r), r[-1], r[0]
with ThreadPoolExecutor(8) as ex:
    for x in ex.map(h, L): print(*x)
def y(s):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=%s&range=max&interval=1mo" % s, headers={"User-Agent": UA}), timeout=40) as r: d = json.loads(r.read()); return s, len(d.get("bars") or []), str((d.get("bars") or [None])[0]), {k: v for k, v in d.items() if k not in ("bars",)}
    except Exception as e: return s, str(e)[:100]
import jh_pass
for x in map(y, ("VWEHX", "FSELX", "SPHIX")): print(*x)
for k in ("data/etf-holdings/s/CCC.json", "data/etf-holdings/s/CCCS.json"): save(k)
