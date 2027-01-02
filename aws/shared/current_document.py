"""A document an engine reads must still be written by someone.

A retired engine's last file stays in the bucket for ever. Read without looking at its date it keeps voting: on Dec 22 2026
stock picks priced on Aug 4 were still in the ideas list, the sizing engines and the signal ledger. `current` hands back the
document only while its own date is recent, and an empty one (what every reader already takes as "not there") otherwise."""
import re
from datetime import date, datetime, timezone

STAMPS = ("generated_at", "generated", "as_of", "updated_at", "asof", "timestamp", "run_at")
MAX_DAYS = 10


def written_on(doc):
    """The day the document says it was written, or None."""
    if not isinstance(doc, dict):
        return None
    for k in STAMPS:
        m = re.match(r"(20\d\d-\d\d-\d\d)", str(doc.get(k) or ""))
        if m:
            try:
                return date.fromisoformat(m[1])
            except ValueError:
                continue
    return None


def current(key, doc, max_days=MAX_DAYS, today=None):
    """`doc` while it is current (or carries no date at all), {} once its writer has stopped."""
    day = written_on(doc)
    today = today or datetime.now(timezone.utc).date()
    if day is not None and (today - day).days > max_days:
        print("[current-document] %s was last written on %s: not used" % (key, day))
        return {}
    return doc
