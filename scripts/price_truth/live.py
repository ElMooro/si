"""Lab only: is the corrected sentence on the live site?"""
import sys
import urllib.request
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/shared"))
import jh_pass  # noqa: E402,F401
for u in ("https://justhodl.ai/jh-best-trades.js", "https://justhodl.ai/data/best-trades.json"):
    b = urllib.request.urlopen(urllib.request.Request(u), timeout=40).read().decode("utf-8", "replace")
    print(u.rsplit("/", 1)[1], len(b), "corrected sentence:", "choosing with hindsight" in b, "flag:", '"rule_is_best_early":false' in b.replace(" ", ""))
