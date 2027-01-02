"""ops 16011 - the sign-in lock rehearsed on every page again, after the page folding and the new Sharadar, Who is buying,
AI and calendar pages of Dec 24. The look of ops 16004 with every page and a time limit. GET only, findings sealed, the door
stays off."""
from pathlib import Path
import importlib.util
import os
import sys
import threading
import traceback

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_16004", HERE / "ops_16004_sign_in_lock_every_page.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
m.ONLY = []
LIMIT = 1200


def main():
    import sealed_report
    import door_browser as door
    door.mask()
    end = {}

    def look():
        try:
            end["bad"] = bool(m.work(door))
        except Exception:  # noqa: BLE001
            end["bad"] = True
            m.say("stopped", traceback.format_exc()[-1500:])
    with m.report("ops_16011_sign_in_lock_every_page_again") as rep:
        rep.heading("16011 - every page again, signed in, with the lock rehearsed")
        t = threading.Thread(target=look, daemon=True)
        t.start()
        t.join(LIMIT)
        if "bad" not in end:
            m.say("stopped at the limit of", LIMIT, "seconds")
        rep.lines.append("```\n" + sealed_report.seal("\n".join(m.out)) + "```\n")
        rep.log("rehearsed, findings sealed, the door is still off")
    sys.stdout.flush()
    os._exit(1 if end.get("bad", True) else 0)


if __name__ == "__main__":
    main()
    sys.exit(1)
