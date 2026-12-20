"""ops 10368 - READ-ONLY.  Structure probe for mapping the blank ECONOMICS watchlist rows to free official sources:
IMF SDMX dataflows (id, version, name) and the INDICATOR / dimension code lists of the flows that carry money base,
central bank assets, rates, reserves, trade, prices, production and labour; OECD dataflow list; BIS dataflow list.
Embeds names and codes only."""
import json
import pathlib
import re
import sys
import urllib.request
import xml.etree.ElementTree as ET

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)"
IMF = "https://api.imf.org/external/sdmx/2.1"
WANT = re.compile(r"^(MFS|IRFCL|ITG|IMTS|CPI|PI$|PPI|LS$|QNEA|ANEA|NEA|BOP|ER$|EER|GFS|FSI|IIP|CDIS|PCPS|DOT|HPDD|WEO$)")


def get(url, accept=None, timeout=90):
    req = urllib.request.Request(url, headers={"User-Agent": UA, **({"Accept": accept} if accept else {})})
    with urllib.request.urlopen(req, timeout=timeout) as h:
        return h.read()


def ln(tag):
    return tag.rsplit("}", 1)[-1]


def name_of(el):
    for c in el:
        if ln(c.tag) == "Name" and (c.get("{http://www.w3.org/XML/1998/namespace}lang") in (None, "en")):
            return (c.text or "").strip()
    return ""


def main():
    import importlib.util as iu
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    out = {"imf_flows": {}, "imf_codes": {}, "oecd_flows": {}, "bis_flows": {}, "tv": {}, "errors": {}}
    with report("ops_10368_econ_structures") as r:
        ids = json.loads((ROOT / "aws/ops/STAGED/ops_10367_econ_rows.json").read_text())
        for i in range(0, len(ids), 200):                     # TradingView's own current value and title per row
            body = json.dumps({"symbols": {"tickers": ids[i:i + 200], "query": {"types": []}},
                               "columns": ["close", "description", "currency", "type"]}).encode()
            for mk in ("economics2", "global"):
                try:
                    req = urllib.request.Request("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                        "User-Agent": UA, "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/",
                        "Content-Type": "application/json"})
                    with urllib.request.urlopen(req, timeout=60) as h:
                        d = json.loads(h.read())
                    for row in d.get("data") or []:
                        out["tv"].setdefault(row["s"], row["d"])
                except Exception as ex:  # noqa: BLE001
                    out["errors"]["tv_" + mk] = repr(ex)[:200]
        r.kv(tv_rows=len(out["tv"]))
        try:
            root = ET.fromstring(get(IMF + "/dataflow/IMF.STA/all/latest"))
            for el in root.iter():
                if ln(el.tag) == "Dataflow":
                    out["imf_flows"][el.get("id")] = [el.get("version"), name_of(el)]
        except Exception as ex:  # noqa: BLE001
            out["errors"]["imf_flows"] = repr(ex)[:300]
        r.kv(imf_flows=len(out["imf_flows"]))
        for fid, (ver, nm) in sorted(out["imf_flows"].items()):
            if not WANT.match(fid):
                continue
            try:
                root = ET.fromstring(get("%s/dataflow/IMF.STA/%s/%s?references=descendants" % (IMF, fid, ver), timeout=120))
                dims, cls = [], {}
                for el in root.iter():
                    t = ln(el.tag)
                    if t == "Dimension":
                        dims.append(el.get("id"))
                    elif t == "Codelist":
                        cid = el.get("id")
                        codes = {c.get("id"): name_of(c) for c in el if ln(c.tag) == "Code"}
                        if cid and not cid.startswith(("CL_COUNTRY", "CL_AREA")) and len(codes) < 6000:
                            cls[cid] = codes
                out["imf_codes"][fid] = {"ver": ver, "name": nm, "dims": dims, "codelists": cls}
                r.log("%s %s dims=%s codelists=%s" % (fid, ver, dims, {k: len(v) for k, v in cls.items()}))
            except Exception as ex:  # noqa: BLE001
                out["errors"][fid] = repr(ex)[:300]
        try:
            root = ET.fromstring(get("https://sdmx.oecd.org/public/rest/dataflow/all/all/latest", timeout=120))
            for el in root.iter():
                if ln(el.tag) == "Dataflow":
                    out["oecd_flows"]["%s,%s,%s" % (el.get("agencyID"), el.get("id"), el.get("version"))] = name_of(el)
        except Exception as ex:  # noqa: BLE001
            out["errors"]["oecd"] = repr(ex)[:300]
        try:
            root = ET.fromstring(get("https://stats.bis.org/api/v1/dataflow/BIS/all/latest", timeout=90))
            for el in root.iter():
                if ln(el.tag) == "Dataflow":
                    out["bis_flows"][el.get("id")] = name_of(el)
        except Exception as ex:  # noqa: BLE001
            out["errors"]["bis"] = repr(ex)[:300]
        r.kv(imf_detail=len(out["imf_codes"]), oecd_flows=len(out["oecd_flows"]), bis_flows=len(out["bis_flows"]), errors=len(out["errors"]))
        r.log("errors: %s" % json.dumps(out["errors"])[:1500])
        A.embed(r, "st", out)
        r.ok("structures read")


if __name__ == "__main__":
    main()
