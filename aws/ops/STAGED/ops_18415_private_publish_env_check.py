"""ops 18415 (read only) - failing-engines task, Dec 27: the risk sizer is still refused (HTTP 401) on its private file PUT
while a GET with the same secret is answered. Prints, for the risk sizer, the portfolio snapshot and two engines that publish
fine, the NAMES of their settings and the host (only) of PRIVATE_ARTIFACT_PROXY. No value of any secret is printed."""
from pathlib import Path
import sys
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_18415_private_publish_env_check") as r:
        r.heading("ops 18415 - private publisher settings (names only)")
        for fn in ("justhodl-risk-sizer", "justhodl-portfolio-snapshot", "justhodl-portfolio-sizer", "justhodl-watchlist", "justhodl-vol-regime"):
            c = lam.get_function_configuration(FunctionName=fn)
            env = (c.get("Environment") or {}).get("Variables") or {}
            proxy = env.get("PRIVATE_ARTIFACT_PROXY")
            r.log("%s names=%s proxy_host=%s vpc=%s layers=%d" % (fn, ",".join(sorted(env)), urlsplit(proxy).netloc if proxy else None,
                                                             bool((c.get("VpcConfig") or {}).get("SubnetIds")), len(c.get("Layers") or [])))


if __name__ == "__main__":
    main()
