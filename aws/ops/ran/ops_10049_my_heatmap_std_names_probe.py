"""ops 10049 - read-only probe for Khalid's 2026-12-17 23:54 UTC ask (My heat map: every metric in his system addable). The shared
standard-names table (jh-std-names.js) lists 177 names whose only ids are feed tags (TVC:DE05Y, CRYPTOCAP:TOTAL, FX:...) that the heat map
cannot price itself. symdir 1.10.2 says /series?id=<standard name> serves each from its freshest real source; this asks the data proxy for
every one of them and records rows, last date and unit, so the page only offers the ones that fill."""
import json
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
NAME = "ops_10049_my_heatmap_std_names_probe"
IDS = json.loads('["FTSEMIB","XU100","DE05Y","GB30Y","JP05Y","FR02Y","FR05Y","FR30Y","IT05Y","IT30Y","ES02Y","ES05Y","ES30Y","AU30Y","CN02Y","CN05Y","CN30Y","IN02Y","IN05Y","IN30Y","KR02Y","KR05Y","KR30Y","BR02Y","BR05Y","BR30Y","MX02Y","MX05Y","MX30Y","CH02Y","CH05Y","CH30Y","NL02Y","NL05Y","NL30Y","PT02Y","PT05Y","PT30Y","GR02Y","GR05Y","GR30Y","AT02Y","AT05Y","AT10Y","AT30Y","BE02Y","BE05Y","BE10Y","BE30Y","IE02Y","IE05Y","IE10Y","IE30Y","SE02Y","SE05Y","SE10Y","SE30Y","NO02Y","NO05Y","NO10Y","NO30Y","DK02Y","DK05Y","DK10Y","DK30Y","NZ02Y","NZ05Y","NZ10Y","NZ30Y","ZA02Y","ZA05Y","ZA10Y","ZA30Y","TR02Y","TR05Y","TR10Y","TR30Y","ID02Y","ID05Y","ID10Y","ID30Y","SG02Y","SG05Y","SG10Y","SG30Y","HK02Y","HK05Y","HK10Y","HK30Y","PL02Y","PL05Y","PL10Y","PL30Y","CL02Y","CL05Y","CL10Y","CL30Y","CO02Y","CO05Y","CO10Y","CO30Y","RU02Y","RU05Y","RU10Y","RU30Y","TW02Y","TW05Y","TW10Y","TW30Y","FI02Y","FI05Y","FI10Y","FI30Y","CZ02Y","CZ05Y","CZ10Y","CZ30Y","HU02Y","HU05Y","HU10Y","HU30Y","IL02Y","IL05Y","IL10Y","IL30Y","TH02Y","TH05Y","TH10Y","TH30Y","MY02Y","MY05Y","MY10Y","MY30Y","PH02Y","PH05Y","PH10Y","PH30Y","VN02Y","VN05Y","VN10Y","VN30Y","PE02Y","PE05Y","PE10Y","PE30Y","NG02Y","NG05Y","NG10Y","NG30Y","EG02Y","EG05Y","EG10Y","EG30Y","SA02Y","SA05Y","SA10Y","SA30Y","BTPBUND","EURO","YEN","POUND","SWISSIE","AUSSIE","KIWI","LOONIE","YUAN","BTC.D","ETH.D","STABLE.C.D","TOTALDEFI","TOTALDEFI.D","TOTALES","TOTAL2ES","TOTAL3ES","TOTAL","TOTAL2","TOTAL3"]')
CHECK = ["US10Y", "DXY", "HYYTW", "ES1!"]


def get(sid):
    url = PROXY + "/series?id=" + urllib.parse.quote(sid, safe="")
    t0 = time.time()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Origin": "https://justhodl.ai"})
        with urllib.request.urlopen(req, timeout=45) as res:
            j = json.loads(res.read().decode("utf-8", "replace"))
            obs = j.get("obs") or []
            last = obs[-1] if obs else None
            return sid, res.status, len(obs), (last[0] if last else None), (last[1] if last else None), j.get("unit"), j.get("provider"), round(time.time() - t0, 1)
    except urllib.error.HTTPError as e:
        return sid, e.code, 0, None, None, None, None, round(time.time() - t0, 1)
    except Exception as e:  # noqa: BLE001
        return sid, str(e)[:60], 0, None, None, None, None, round(time.time() - t0, 1)


with report(NAME) as r:
    r.section("standard names the heat map cannot price on its own")
    with ThreadPoolExecutor(8) as ex:
        rows = list(ex.map(get, CHECK + IDS))
    good, empty = [], []
    for sid, st, n, d, v, u, p, s in rows:
        (good if n >= 20 else empty).append(sid)
        r.log("%s %s n=%s last=%s %s unit=%s provider=%s %ss" % (sid, st, n, d, v, u, p, s))
    r.kv(asked=len(rows), fill=len(good), empty=len(empty))
    r.log("FILL " + json.dumps(good))
    r.log("EMPTY " + json.dumps(empty))
    r.ok("probe recorded (read only)")
