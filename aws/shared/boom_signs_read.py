"""boom_signs_read - what the industry booms and busts scores (scripts/boom_signs, data/boom-signs/stocks.json, each trading day) say about one stock or fund.

Khalid, 2026-12-30: "engines and pages that would give us and edge and intel to predict which stocks would.boom".
What held up in the test is the warning: stocks of the worst-scored fifth of industries did worse than the others since 2011. The good side is only
context. A document older than a week counts as none, so an engine that reads this never stops because of it."""
from datetime import datetime, timezone
import json

KEY = "data/boom-signs/stocks.json"
BAD, GOOD, OLD_DAYS = 20, 80, 7


def load(client, bucket="justhodl-dashboard-live", now=None):
    try:
        d = json.loads(client.get_object(Bucket=bucket, Key=KEY)["Body"].read())
        age = (now or datetime.now(timezone.utc)) - datetime.fromisoformat(d["generated_at"].replace("Z", "+00:00"))
        return d if age.days < OLD_DAYS and d.get("industries") and d.get("t") else None
    except Exception:  # noqa: BLE001 - a missing score is no reason to stop
        return None


def of(d, ticker):
    """{"industry", "score", "was", "read"} of a stock, or of a fund that holds one or more of the industries; None when not scored"""
    if not d or not ticker:
        return None
    t = str(ticker).upper()
    k = [d["t"][t]] if t in d["t"] else (d.get("funds") or {}).get(t) or []
    rows = [d["industries"][i] for i in k if isinstance(i, int) and 0 <= i < len(d["industries"])]
    if not rows:
        return None
    s = round(sum(r[1] for r in rows) / len(rows))
    was = [r[2] for r in rows if isinstance(r[2], (int, float))]
    return {"industry": " and ".join(r[0] for r in rows[:2]), "score": s, "was": round(sum(was) / len(was)) if was else None, "read": "bust" if s < BAD else "boom" if s > GOOD else "between"}


def warning(d, ticker):
    """one sentence against a name when its industry's signs are among the worst, else None"""
    r = of(d, ticker)
    if not r or r["read"] != "bust":
        return None
    q = (d.get("test") or {}).get("since") or {}
    held = isinstance(q.get("gap"), (int, float)) and q["gap"] < 0 and (q.get("t") or 0) <= -2       # said only while it is more than luck
    return "Its industry, %s, has some of the worst signs of all (%d of 100).%s" % (
        r["industry"], r["score"], " Since 2011 stocks of such industries did %.1f points worse over six months." % abs(100 * q["gap"]) if held else "")
