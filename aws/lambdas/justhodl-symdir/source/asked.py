"""One short line per request: which door, how long, what kind of caller (2026-12-24: this engine is most of the Lambda bill, and
nothing said who asks).  The caller's kind only: no address and no id asked for."""


def note(event, seconds):
    try:
        event = event or {}
        h = event.get("headers") or {}
        ua = (h.get("user-agent") or "").lower()
        kind = "engine" if not h else ("app" if "electron" in ua or "justhodl" in ua else "browser check" if "headless" in ua else
                                       "browser" if "mozilla" in ua else ua.split("/")[0][:16] or "no name")
        path = event.get("rawPath") or "mode:%s" % event.get("mode")
        ids = ((event.get("queryStringParameters") or {}).get("ids") or "").count(",") + 1
        print("[asked] %s ms=%d ids=%d by=%s" % (path[:24], seconds * 1000, ids, kind))
    except Exception:  # noqa: BLE001 - counting must never cost an answer
        pass
