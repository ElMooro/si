"""Lab only: is the corrected sentence on the live site?"""
import sys
import urllib.request
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/shared"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/ops/checks"))
import door_browser as D  # noqa: E402
CK = "%s=%s" % (D.NAME, D.cookie_value())
for u in ("https://justhodl.ai/jh-best-trades.js", "https://justhodl.ai/data/best-trades.json"):
    b = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (JustHodl check)", "Cookie": CK, **D.headers_for(u)}), timeout=40).read().decode("utf-8", "replace")
    print(u.rsplit("/", 1)[1], len(b), "corrected sentence:", "choosing with hindsight" in b, "flag:", '"rule_is_best_early":false' in b.replace(" ", ""))
