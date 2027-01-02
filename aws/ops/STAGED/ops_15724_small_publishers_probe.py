"""ops 15724 - READ-ONLY.  The smaller official publishers behind TradingView's economic data: which answer a plain keyless
request, and what the African national data pages (opendataforafrica.org, run with the African Development Bank) hold.
One request per address, no retries, no key."""
import importlib.util as iu
import json
import pathlib
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFR = ("algeria angola benin botswana burkinafaso burundi cameroon capeverde car chad comoros congo cotedivoire djibouti drcongo egypt "
       "equatorialguinea eritrea ethiopia gabon gambia ghana guinea guineabissau kenya lesotho liberia libya madagascar malawi mali "
       "mauritania mauritius morocco mozambique namibia niger nigeria rwanda saotomeandprincipe senegal seychelles sierraleone somalia "
       "southafrica southsudan sudan swaziland eswatini tanzania togo tunisia uganda zambia zimbabwe dataportal").split()
UA = {"User-Agent": "Mozilla/5.0 (compatible; personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}


def get(u, cap=3_000_000, t=35):
    with urllib.request.urlopen(urllib.request.Request(u.replace(" ", "%20"), headers=UA), timeout=t) as r:
        return r.status, (r.headers.get("Content-Type") or "")[:50], r.read(cap), r.geturl()


def one(kv):
    k, u = kv
    try:
        s, ct, b, fin = get(u)
        t = b.decode("utf-8", "replace")
        return k, {"s": s, "ct": ct, "n": len(b), "u": fin if fin != u else "", "h": t[:(300000 if k == "dbn-providers" or k.startswith("dsbb") else 5000)]}
    except Exception as ex:  # noqa: BLE001
        return k, {"s": getattr(ex, "code", None) or type(ex).__name__, "e": str(ex)[:160]}


def afr(c):
    try:
        s, ct, b, fin = get("https://%s.opendataforafrica.org/api/1.0/meta/dataset" % c, 20_000_000, 60)
        d = json.loads(b)
        keep = []
        for x in d:
            keep.append([x.get("id"), x.get("name"), (x.get("source") or {}).get("name") if isinstance(x.get("source"), dict) else x.get("source"),
                         x.get("publicationDate"), x.get("lastUpdatedOn") or x.get("updatedOn"), x.get("nextReleaseDate"), x.get("type")])
        return c, {"n": len(d), "d": keep, "first": d[0] if d else None, "u": fin}
    except Exception as ex:  # noqa: BLE001
        return c, {"n": 0, "e": (str(getattr(ex, "code", "")) + " " + str(ex))[:160]}


def main():
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    urls = json.loads((ROOT / "aws/ops/STAGED/ops_15724_free_publishers.json").read_text())
    with report("ops_15724_small_publishers_probe") as r:
        t0 = time.time()
        with ThreadPoolExecutor(32) as ex:
            out = dict(ex.map(one, urls.items()))
        with ThreadPoolExecutor(6) as ex:
            af = dict(ex.map(afr, AFR))
        ok = [k for k, v in out.items() if v["s"] == 200]
        r.kv(asked=len(out), answered=len(ok), african_pages=sum(1 for v in af.values() if v["n"]), seconds=round(time.time() - t0))
        for k, v in out.items():
            r.log("%-16s %s %s %s" % (k, v["s"], v.get("n", ""), v.get("ct") or v.get("e", "")[:110]))
        for k, v in af.items():
            r.log("africa %-20s %s %s" % (k, v["n"], v.get("e", "")))
        A.embed(r, "pub", out)
        A.embed(r, "afr", af)
        r.ok("%d of %d answer; %d African pages list data sets" % (len(ok), len(out), sum(1 for v in af.values() if v["n"])))


if __name__ == "__main__":
    main()
