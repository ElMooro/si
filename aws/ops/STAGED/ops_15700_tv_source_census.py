"""ops 15700 - READ-ONLY.  Where TradingView's data comes from (Khalid Dec 22 23:13 UTC: "Look up where tradingview get
their free sources from and any missing ones to my system").  Two public reads, names only, no prices:
1. its data coverage page: every exchange / index / crypto venue it lists;
2. its public symbol search, one country at a time: every ECONOMICS code with the publisher it credits (source2)."""
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
      "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/"}
CC = ("US EU CN JP DE GB FR IT CA BR IN RU KR AU ES MX ID NL SA TR CH TW SE PL BE AR TH AT NO AE IL ZA HK DK SG MY PH CL CO FI EG IE PT GR CZ "
      "RO PE NZ VN UA HU QA KW MA SK KZ PK DZ BD NG KE EC LK DO GT OM AO PR UY CR LU BG PA HR BY TN LB JO BH SI LT LV EE RS IS CY MT PY BO "
      "SV HN NI JM TT HT CU VE GY SR BZ BS BB BM KY AW CW GH CI SN CM UG TZ ET ZM ZW MZ BW NA MU MG RW MW ML BF NE TD CF CG CD GA GQ BJ TG GN "
      "GW SL LR GM MR CV ST SC KM DJ SO ER SD SS LY BI LS SZ GE AM AZ UZ TM KG TJ MN KH LA MM NP BT MV BN TL PG FJ SB VU WS TO KI AF IQ IR SY "
      "YE PS MO MD MK AL BA ME XK FO GL LI AD MC SM IM NC PF KP G20 WW").split()


def clean(v):
    return v.replace("<em>", "").replace("</em>", "") if isinstance(v, str) else v


def get(url, tries=4):
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as h:
                return h.status, h.read().decode("utf-8", "replace")
        except Exception as ex:  # noqa: BLE001
            code = getattr(ex, "code", None)
            if code in (429, 403, 502, 503) and k < tries - 1:
                time.sleep(6 * (k + 1))
                continue
            return code or repr(ex)[:80], ""
    return None, ""


def main():
    import importlib.util as iu
    from collections import Counter
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    t0 = time.time()
    with report("ops_15700_tv_source_census") as r:
        st, html = get("https://www.tradingview.com/data-coverage/")
        r.log("data coverage page: %s, %d chars" % (st, len(html)))
        text = re.sub(r"<(script|style)\b.*?</\1>", " ", html, flags=re.S)
        text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "|", text))
        text = re.sub(r"(\|\s*)+", "|", text)
        A.embed(r, "coverage", {"text": text[:400000], "scripts": [s[:200000] for s in re.findall(r"<script[^>]*application/(?:prs\.init-data\+|ld\+)?json[^>]*>(.*?)</script>", html, flags=re.S)][:12]})
        out, notes, stop = {}, {}, False
        for n, cc in enumerate(CC):
            start, pages = 0, 0
            while pages < 14 and not stop:
                url = "https://symbol-search.tradingview.com/symbol_search/v3/?" + urllib.parse.urlencode(
                    {"text": "", "exchange": "ECONOMICS", "country": cc, "hl": 0, "lang": "en", "search_type": "economic", "domain": "production", "start": start})
                st, body = get(url)
                pages += 1
                try:
                    d = json.loads(body)
                except Exception:  # noqa: BLE001
                    notes[cc] = "answer %s" % st
                    break
                syms = d.get("symbols") if isinstance(d, dict) else d
                left = d.get("symbols_remaining") if isinstance(d, dict) else None
                if n == 0 and pages == 1:
                    r.log("shape: %s; first row %s" % (list(d) if isinstance(d, dict) else type(d).__name__, json.dumps((syms or [None])[0])[:700]))
                new = 0
                for s in syms or []:
                    sym = clean(s.get("symbol", ""))
                    src = s.get("source2") or {}
                    if sym and sym not in out:
                        out[sym] = [clean(s.get("description")), s.get("country"), src.get("id"), src.get("description") or src.get("name")]
                        new += 1
                time.sleep(0.45)
                if not syms or not left or not new:
                    notes.setdefault(cc, left)
                    break
                start += len(syms)
            if time.time() - t0 > 45 * 60:
                notes["stopped_at"] = cc
                break
        r.kv(economic_codes=len(out), countries=len({v[1] for v in out.values()}), publishers=len({v[3] for v in out.values() if v[3]}), without_source=sum(1 for v in out.values() if not v[3]), elapsed_s=int(time.time() - t0))
        r.log("notes: %s" % json.dumps({k: v for k, v in notes.items() if v})[:1500])
        r.log("publishers: %s" % Counter(v[3] for v in out.values()).most_common(80))
        A.embed(r, "econ", out)
        r.ok("%d economic codes with their publisher" % len(out))


if __name__ == "__main__":
    main()
