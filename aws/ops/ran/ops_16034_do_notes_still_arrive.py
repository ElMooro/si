"""ops 16034 - read-only: when TradingView notes and chart bars last arrived from the owner's browser extension. Dates only, sealed."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402


def main():
    s3, out = boto3.client("s3", "us-east-1"), []
    with report("ops_16034_do_notes_still_arrive") as rep:
        for k in ("data/tradingview-notes.json", "data/tv-sources.json", "data/tradingview.json"):
            try:
                h = s3.head_object(Bucket="justhodl-dashboard-live", Key=k)
                out.append("%s %s %d" % (k, h["LastModified"], h["ContentLength"]))
            except Exception as e:  # noqa: BLE001
                out.append("%s %s" % (k, type(e).__name__))
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, sealed")


if __name__ == "__main__":
    main()
