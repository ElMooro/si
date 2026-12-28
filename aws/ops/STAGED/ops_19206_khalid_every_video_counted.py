"""ops 19206 - read only: does the reader of Khalid's brain notes (scripts/khalid_ind/lens.py + shelf.py) see every video written out for his
brain, not only the newest that travel with his notes? Counts only: no title, no word of a note, nothing written."""
from collections import Counter
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "ops" / "checks"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "market_ai"), str(ROOT / "scripts" / "khalid_ind")]
from ops_report import report  # noqa: E402

with report("ops_19206_khalid_every_video_counted") as r:
    try:
        import lens
        import load as L
        import shelf
        t0 = time.time()
        mat, seen, why = lens.material()
        ready, wait, total, whole = shelf.video_notes()
        w = lens.waiting(mat, L.private(lens.STATE))
        for k, v in seen.items():
            r.log("%s: %s" % (k, v))
        r.log("video notes ready %d, waiting for their check %d, videos in all %d, every one seen: %s" % (len(ready), wait, total, whole))
        r.log("for this reader: %s; pieces %s" % (dict(Counter(m[1] for m in mat)), {k: sum(len(m[2]) for m in mat if m[1] == k) for k in ("note", "video")}))
        r.log("still to read: %s; %.0f s" % (dict(Counter(m[1] for m in w)), time.time() - t0))
        if why or not whole or seen["videos"] != total or len({m[0] for m in mat}) != len(mat):
            r.fail("not every video is seen once")
            sys.exit(1)
        r.ok("every video is seen once")
    except SystemExit:
        raise
    except Exception as ex:  # noqa: BLE001
        r.fail("could not look (%s)" % type(ex).__name__)
        sys.exit(1)
