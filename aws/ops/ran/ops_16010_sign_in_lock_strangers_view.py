"""ops 16010 - what a stranger's browser gets with the sign-in lock rehearsed, on the Workers that are live now.

The first part of ops 16004 alone, with no browser started: plain GETs, findings sealed, the door stays off."""
from pathlib import Path
import importlib.util
import sys
import traceback

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_16004", HERE / "ops_16004_sign_in_lock_every_page.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def main():
    import sealed_report
    import door_browser as door
    door.mask()
    with m.report("ops_16010_sign_in_lock_strangers_view") as rep:
        rep.heading("16010 - a stranger's view, with the lock rehearsed")
        try:
            bad = bool(m.outside(door))
        except Exception:
            bad = True
            m.say("stopped", traceback.format_exc()[-1500:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(m.out)) + "```\n")
        rep.log("rehearsed, findings sealed, the door is still off")
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
