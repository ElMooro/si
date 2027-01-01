"""The owner's economic calendar on the phone: asked live when he opens it, so a figure is there minutes after it is out.
The calendar's provider allows the owner alone, so these answers go to him and to nobody else on the feed (cf_core only_owner).
The daily engine's document (data/econ-calendar.json) stays the app's fallback; this only makes the same rows fresh."""
import json
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

SRC = "https://financialmodelingprep.com/stable/economic-calendar"
WHERE = {"US": "US", "USA": "US", "EA": "EA", "EMU": "EA", "EU": "EA", "EUR": "EA", "DE": "DE", "CN": "CN", "GB": "GB", "UK": "GB", "JP": "JP", "CA": "CA"}
BACK, AHEAD = 8, 36          # the provider knows about five weeks; one answer holds them all, so looking further asks nothing more
FRESH = 90                 # seconds one answer is good for: a release lands within two minutes, and the provider is asked rarely


def trim(raw):
    """[date time UTC, country, name, impact 3|2|1, before, expected, actual, unit], oldest first, each once."""
    out, seen = [], set()
    for r in raw if isinstance(raw, list) else []:
        if not isinstance(r, dict):
            continue
        c, name, d = WHERE.get(str(r.get("country") or "").strip().upper()), str(r.get("event") or "").strip()[:90], str(r.get("date") or "")[:16]
        i = {"high": 3, "medium": 2, "low": 1}.get(str(r.get("impact") or "").strip().lower(), 0)
        if not c or not name or len(d) < 10 or i < (1 if c == "US" else 2) or (c, name, d) in seen:
            continue
        seen.add((c, name, d))
        out.append([d, c, name, i, r.get("previous"), r.get("estimate"), r.get("actual"), r.get("unit") or None])
    return sorted(out, key=lambda x: (x[0], x[1] != "US", -x[3], x[2]))


def fetch(key, now, get=None):
    day = datetime.fromtimestamp(now, timezone.utc).date()
    url = SRC + "?" + urllib.parse.urlencode({"from": day - timedelta(days=BACK), "to": day + timedelta(days=AHEAD), "apikey": key})
    if get:
        raw = get(url)
    else:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "justhodl-community/1.0"}), timeout=15) as r:
            raw = json.loads(r.read(20_000_000))
    rows = trim(raw)
    if not rows:
        raise ValueError("an empty calendar")
    return {"at": int(now * 1000), "rows": rows}
