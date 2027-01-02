"""ops 10328 - READ-ONLY: the IMF SDMX codelists (code -> English name) behind the flows ops 10325 read.

ops 10325 matched no IMF series because every series name came out as its bare codes (CPI | _T | IX | M): the
codelist lookup from the dataflow structure found no names.  This op prints, per flow, each dimension's codelist
reference, the codelist ids the structure carries, and every code with its English name (pack "codelists"), so the
measure test can be written against real names or exact codes.  Writes nothing.
"""
import importlib.util
import json
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, str(ROOT / rel))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


FLOWS = ["MFS_IR", "MFS_CBS", "MFS_DC", "MFS_ODC", "IL", "CPI", "PPI", "PI", "LS", "ITG"]
LANG = "{http://www.w3.org/XML/1998/namespace}lang"


def main():
    from ops_report import report
    P20 = _load("ops10320", "aws/ops/STAGED/ops_10320_econ_free_sources_probe.py")
    A = P20.M.A
    IMF = P20.IMF
    with report("ops_10328_imf_codelists") as r:
        root = ET.fromstring(P20.get(IMF + "/dataflow/IMF.STA", 120))
        ver = {}
        for el in root.iter():
            if P20.tag(el) == "Dataflow" and el.get("id") and "VINTAGE" not in el.get("id"):
                ver.setdefault(el.get("id"), el.get("version"))
        out = {}
        for fid in FLOWS:
            if fid not in ver:
                r.warn("%s: no such flow" % fid)
                continue
            raw = P20.get("%s/dataflow/IMF.STA/%s/%s?references=all" % (IMF, fid, ver[fid]), 150)
            st = ET.fromstring(raw)
            cls, dims, concepts = {}, {}, {}
            for el in st.iter():
                t = P20.tag(el)
                if t == "Codelist":
                    codes = {}
                    for c in el.iter():
                        if P20.tag(c) == "Code" and c.get("id"):
                            nm = ""
                            for x in c:
                                if P20.tag(x) == "Name" and x.get(LANG, "en").startswith("en"):
                                    nm = (x.text or "").strip()
                                    break
                            codes[c.get("id")] = nm
                    cls["%s:%s(%s)" % (el.get("agencyID"), el.get("id"), el.get("version"))] = codes
                elif t in ("Dimension", "TimeDimension") and el.get("id"):
                    refs = []
                    for x in el.iter():
                        if P20.tag(x) == "Ref":
                            refs.append({k: x.get(k) for k in ("class", "id", "agencyID", "version", "maintainableParentID")})
                        if P20.tag(x) == "URN":
                            refs.append({"urn": (x.text or "")[:200]})
                    dims[el.get("id")] = {"pos": el.get("position"), "refs": refs}
            out[fid] = {"ver": ver[fid], "bytes": len(raw), "dims": dims,
                        "codelists": {k: v for k, v in cls.items()}}
            r.section(fid)
            r.log("version %s, %d bytes, %d codelists: %s" % (ver[fid], len(raw), len(cls),
                  {k: len(v) for k, v in cls.items()}))
            for d, v in dims.items():
                r.log("dim %-14s pos=%s refs=%s" % (d, v["pos"], json.dumps(v["refs"])[:300]))
            for k, v in cls.items():
                if 2 < len(v) < 2000 and "COUNTRY" not in k and "AREA" not in k:
                    named = sum(1 for n in v.values() if n)
                    r.log("%s: %d codes, %d named, e.g. %s" % (k, len(v), named, list(v.items())[:6]))
        A.embed(r, "codelists", out)
        r.ok("codelists read for %d flows" % len(out))


if __name__ == "__main__":
    main()
