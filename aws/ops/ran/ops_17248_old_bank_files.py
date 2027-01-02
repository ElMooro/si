"""ops 17248 - the old, big files of ten data banks go to S3 Intelligent-Tiering the way ops 17221 did it for the research files (Khalid, 2026-12-25: "Cut the justhodl aws cost"):
files of 128 KB or more that were written over 60 days ago.  Same address, same millisecond reading, no fee for reading, nothing deleted; a file that is read moves back by itself.
Costs a cent per 1,000 files once (it stops above 50 cents).  Undo: --undo."""
from pathlib import Path
import runpy
import sys

A = runpy.run_path(str(next(p for d in ("STAGED", "ran") for p in (Path(__file__).resolve().parents[1] / d).glob("ops_17221_*.py"))), run_name="ops17221")
F = A["main"].__globals__
F.update(FOLDERS=["data/index/eurostat/", "data/warm/gdelt-full/", "data/warm/bls-full/", "data/search/index/", "data/warm/statcan/", "index/eurostat/t1/", "data/warm/eurostat/", "data/warm/sec-midas/",
                  "data/warm/census-econ/", "data/warm/sec-dera/"], MOST_USD=0.5, KEY="backups/lifecycle/before-ops-17248.json")
F["rule"] = lambda folder: {"ID": "old-bank-tiering-" + folder.strip("/").replace("/", "-"), "Status": "Enabled", "Filter": {"And": {"Prefix": folder, "ObjectSizeGreaterThan": F["SMALL"]}},
                            "Transitions": [{"Days": F["DAYS"], "StorageClass": "INTELLIGENT_TIERING"}]}

if __name__ == "__main__":
    import ops_report
    real = ops_report.report
    ops_report.report = lambda name, *a, **k: real(name.replace("ops_17221_old_research_files", "ops_17248_old_bank_files"), *a, **k)
    raise SystemExit(A["main"]())
