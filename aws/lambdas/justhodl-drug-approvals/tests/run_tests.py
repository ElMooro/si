"""tests for da_build (pure)"""
from datetime import date
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import da_build as B  # noqa: E402

MEM = {"PFE", "LLY", "MRK"} | {str(i) for i in range(450)}
APPS = [
    {"application_number": "NDA200001", "sponsor_name": "LILLY", "products": [{"brand_name": "ZEPBOUND", "active_ingredients": [{"name": "TIRZEPATIDE"}]}],
     "openfda": {"pharm_class_epc": ["GLP-1 Receptor Agonist [EPC]"]},
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20261105", "submission_class_code": "TYPE 1", "review_priority": "PRIORITY"},
                     {"submission_type": "SUPPL", "submission_status": "AP", "submission_status_date": "20261201", "submission_class_code": "EFFICACY"},
                     {"submission_type": "SUPPL", "submission_status": "AP", "submission_status_date": "20261202", "submission_class_code": "LABELING"}]},
    {"application_number": "BLA761001", "sponsor_name": "WYETH PHARMS", "products": [{"brand_name": "BIGMAB"}], "openfda": {"generic_name": ["bigmab-xyz"]},
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20251020", "review_priority": "STANDARD"}]},
    {"application_number": "BLA761002", "sponsor_name": "SANDOZ", "products": [{"brand_name": "COPYMAB"}],
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20261110", "submission_class_code": "BIOSIMILAR"}]},
    {"application_number": "ANDA210000", "sponsor_name": "TEVA", "products": [{"brand_name": "GENERIC", "active_ingredients": [{"name": "X"}]}],
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20261115"},
                     {"submission_type": "ORIG", "submission_status": "TA", "submission_status_date": "20261116"}]},
    {"application_number": "BLA125320", "sponsor_name": "AMGEN", "products": [{"brand_name": "PROLIA", "active_ingredients": [{"name": "DENOSUMAB"}]}],
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20100601"}]},
    {"application_number": "BLA761471", "sponsor_name": "DR REDDYS", "products": [{"brand_name": "SYBDENSI", "active_ingredients": [{"name": "DENOSUMAB-BCFI"}]}],
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20261204"}]},
    {"application_number": "BLA761499", "sponsor_name": "AMGEN", "products": [{"brand_name": "PROLIA FAST", "active_ingredients": [{"name": "DENOSUMAB AND HYALURONIDASE-ABCD"}]}],
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20261205"}]},
    {"application_number": "NDA100001", "sponsor_name": "MERCK KGAA", "products": [{"brand_name": "OLD"}],
     "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "19900101", "submission_class_code": "TYPE 1"}]},
]
TODAY = date(2026, 12, 30)


def t_kinds_and_owners():
    assert B.ticker_of("WYETH PHARMS", MEM) == "PFE" and B.ticker_of("MERCK KGAA", MEM) == "" and B.ticker_of("MERCK SHARP DOHME", MEM) == "MRK"
    assert B.ticker_of("ABBVIE", MEM) == ""                    # not in this members list
    evs = B.events(APPS, MEM)
    kinds = [(e["date"], e["kind"]) for e in evs]
    assert kinds == [("1990-01-01", "novel"), ("2010-06-01", "novel"), ("2025-10-20", "novel"), ("2026-11-05", "novel"), ("2026-11-10", "biosimilar"),
                     ("2026-11-15", "generic"), ("2026-12-01", "new_use"), ("2026-12-04", "biosimilar")], kinds   # Sybdensi copies Prolia; Amgen's own new form left out
    assert B.base_name("Giredestrant Tartrate") == "giredestrant" and B.base_name("Denosumab-bcfi") == "denosumab"
    dup = [{"application_number": "NDA1", "sponsor_name": "X", "products": [{"brand_name": "A", "active_ingredients": [{"name": "MOLX TARTRATE"}]}],
            "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20261116", "submission_class_code": "TYPE 1"}]},
           {"application_number": "NDA2", "sponsor_name": "X", "products": [{"brand_name": "A", "active_ingredients": [{"name": "MOLX"}]}],
            "submissions": [{"submission_type": "ORIG", "submission_status": "AP", "submission_status_date": "20261123", "submission_class_code": "TYPE 1"}]}]
    assert [e["app"] for e in B.events(dup, MEM)] == ["NDA1"] and B.base_name("AMIVANTAMAB AND HYALURONIDASE-LPUJ") == "amivantamab"
    z = [e for e in evs if e["brand"] == "Zepbound"][0]
    assert z["ticker"] == "LLY" and z["ingredient"] == "Tirzepatide" and z["cls"] == "GLP-1 Receptor Agonist" and z["priority"]
    assert [e for e in evs if e["brand"] == "Bigmab"][0]["ingredient"] == "Bigmab-Xyz"


def t_years_months_companies():
    evs = B.events(APPS, MEM)
    ys = B.years(evs, TODAY)
    assert ys[0][0] == 1985 and ys[-1][0] == 2026
    y26 = ys[-1]
    assert y26[1:7] == [1, 0, 100.0, 1, 1, 2] and y26[7] == 0, y26          # 2025 had one (a biologic); two biosimilars in 2026
    assert ys[-2][1:3] == [1, 1]
    assert B.to_date(evs, TODAY) == (1, 1)
    m = B.months(evs, TODAY, n=3)
    assert m == [["2026-10", 0, 0, 0], ["2026-11", 1, 0, 1], ["2026-12", 0, 1, 0]], m
    co = B.companies(evs, TODAY, MEM)
    assert [c["t"] for c in co] == ["LLY", "PFE"] and co[0]["novel_1y"] == 1 and co[0]["uses_1y"] == 1 and co[0]["last_brand"] == "Zepbound"
    assert co[1]["novel_1y"] == 0 and co[1]["novel_5y"] == 1
    rec = B.recent(evs, TODAY)
    assert [r[2] for r in rec] == ["Sybdensi", "Zepbound", "Copymab", "Zepbound"], rec   # new use, biosimilar, new medicine; the generic left out
    assert B.classes(evs, TODAY) == [("GLP-1 Receptor Agonist", 1)]


def t_read():
    evs = B.events(APPS, MEM)
    doc = {"ytd": B.to_date(evs, TODAY), "years": B.years(evs, TODAY), "companies": B.companies(evs, TODAY, MEM)}
    t = B.read_line(doc)
    assert "approved 1 new medicines in 2026 so far (1 by the same day of 2025)" in t and "Eli Lilly leads" in t, t


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("t_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
