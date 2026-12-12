#!/usr/bin/env python3
"""ops 7660 - READ ONLY: which national stock indexes FMP serves and how far back, for a world indices monitor.

Khalid, 2026-12-12: "Add world indices monitor and under watch you should add one visual that tells me how advanced
indices, emerging markets, front tier markets, hong kong, s korea, japan markets are doing and then one indice that
combines all of them... I like to monitor global indices breadth"

1. FMP's index list: every index whose name points to a frontier or extra market (names and symbols only)
2. each candidate symbol: first and last day of daily closes from 1990 on, row count
3. currency pairs for dollar views: first day
Nothing is written. No key is logged. Records what it finds and ends green; fails only when it cannot run.
"""
from pathlib import Path
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7660_world_indices_depth"
DESK = ["^GSPC", "^GSPTSE", "^MXX", "^BVSP", "^MERV", "^IPSA", "^FTSE", "^GDAXI", "^FCHI", "FTSEMIB.MI", "^IBEX", "^AEX", "^SSMI", "^OMXS30",
        "^OMXC20", "^OSEAX", "^OMXH25", "^BFX", "^ATX", "^ISEQ", "PSI20.LS", "^PSI20", "WIG20.WA", "XU100.IS", "IMOEX.ME", "^TA125.TA", "^TASI.SR",
        "^CASE30", "^JN0U.JO", "^J203.JO", "^N225", "000001.SS", "399001.SZ", "000300.SS", "^HSI", "^TWII", "^KS11", "^NSEI", "^BSESN", "^JKSE", "^KLSE",
        "^STI", "^SET.BK", "PSEI.PS", "^PSEI", "^AXJO", "^AORD", "^NZ50", "^HSCE", "^N300", "^KQ11", "^KS200", "^TOPX", "^HSTECH", "^STOXX50E", "^STOXX",
        "^NDX", "^RUT", "^XAX", "^BUK100P", "^N100", "^OMXIPI", "^PX", "^BUX", "^BETI", "^SOFIX", "^CRBEX", "^SBITOP", "^OMXTGI", "^OMXRGI", "^OMXVGI",
        "^MASI", "^KSE", "^KSE100", "^NSE20", "^NGSEINDEX", "^VNINDEX", "VNINDEX.VN", "^CSE", "^DSEX", "^MSM30", "^BHSEASI", "^KWSE", "^DFMGI", "^ADI",
        "^GNRI.QA", "^TUNINDEX", "^SEMDEX", "^BVLG", "^SPBLPGPT", "^COLCAP", "^IBC", "^MERVAL", "^KZX", "^NOMUC", "^JALSH", "^SPCDNX"]
FUNDS = ["ACWI", "URTH", "EFA", "VEA", "EEM", "VWO", "FM", "FRN", "FRDM", "AAXJ", "VT", "EWJ", "EWH", "EWY", "MCHI", "FXI", "IEFA", "IEMG"]
PAIRS = ["USDJPY", "USDHKD", "USDKRW", "EURUSD", "GBPUSD", "USDCNY", "USDINR", "USDBRL", "USDMXN", "USDTWD", "USDZAR", "USDTRY", "USDPKR", "USDNGN",
         "USDVND", "USDKES", "USDEGP", "USDARS", "USDMAD", "USDRON", "USDKZT", "USDLKR", "USDBDT"]
WORDS = re.compile(r"pakistan|karachi|nigeria|kenya|nairobi|vietnam|ho chi|sri lanka|colombo|bangladesh|dhaka|morocco|casablanca|romania|bucharest|"
                   r"kazakh|tunis|mauritius|jordan|amman|oman|muscat|bahrain|kuwait|croatia|zagreb|serbia|belgrade|sloven|ljubljana|bulgaria|sofia|"
                   r"estonia|tallinn|latvia|riga|lithuania|vilnius|iceland|ghana|botswana|zambia|uganda|tanzania|ukraine|argentin|merval|egypt|"
                   r"peru|lima|colombia|chile|santiago|philippine|topix|kosdaq|kospi 200|hang seng|china enterprises|frontier|msci|world|emerging", re.I)


def get(path, key):
    url = "https://financialmodelingprep.com%s%sapikey=%s" % (path, "&" if "?" in path else "?", urllib.parse.quote(key))
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=60) as resp:
        return json.loads(resp.read())


def depth(sym, key):
    try:
        d = get("/stable/historical-price-eod/light?symbol=%s&from=1990-01-01" % urllib.parse.quote(sym), key)
    except Exception as e:  # noqa: BLE001
        return "error %s" % type(e).__name__
    if not isinstance(d, list) or not d:
        return "none (%s)" % str(d)[:80]
    ds = sorted(x.get("date") for x in d if x.get("date"))
    return "%s .. %s, %d rows" % (ds[0], ds[-1], len(ds))


def main():
    from managed_secret import managed_secret
    from ops_report import report
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        if not key:
            r.fail("no FMP key found")
            return 1
        r.section("1. FMP index list, names pointing to extra markets")
        extra = []
        try:
            lst = get("/stable/index-list", key)
            r.kv(indexes=len(lst))
            for x in lst:
                if WORDS.search(str(x.get("name", ""))) or WORDS.search(str(x.get("exchange", ""))):
                    extra.append(x.get("symbol"))
                    r.log("%s | %s | %s | %s" % (x.get("symbol"), x.get("name"), x.get("exchange"), x.get("currency")))
        except Exception as e:  # noqa: BLE001
            r.warn("index list failed: %s" % type(e).__name__)
        r.section("2. daily closes, from 1990")
        seen = set()
        for s in DESK + [x for x in extra if x] + FUNDS:
            if s in seen:
                continue
            seen.add(s)
            r.log("%s: %s" % (s, depth(s, key)))
            time.sleep(0.25)
        r.section("3. currency pairs")
        for p in PAIRS:
            r.log("%s: %s" % (p, depth(p, key)))
            time.sleep(0.25)
        r.ok("probe finished")
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
