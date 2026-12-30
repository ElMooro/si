"""ops 16048 - read-only: the stranger watch's own count of engines and gateways over the days since Dec 29, 2026, twice: as it is, and as if nothing could be shown to be another
project's (then the same answers must raise the alarm). Prints counts only."""
from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import stranger_watch as w  # noqa: E402
from ops_report import report  # noqa: E402


class Unknown:
    def gateway(self, name):
        return "could not be read"
    engine = gateway


def main():
    since, until = datetime(2026, 12, 29, tzinfo=timezone.utc), datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    with report("ops_16048_watch_counts_only_ours") as rep:
        for what, reach in (("as it is", w.reaching()), ("nothing shown to be apart", Unknown())):
            a = w.address_window(since, until, {}, reach)
            rep.log("%s: gateways answered %d in %d places, refused %d; engines answered %d, refused %d; left out %d places with %d answers" % (
                what, sum(x[0] for x in a["gates"]), len(a["gates"]), a["refused_gates"], sum(x[0] for x in a["engines"]), a["refused_engines"], len(a["apart"]), sum(a["apart"].values())))


if __name__ == "__main__":
    main()
