"""ops 16031 - read-only: every address that reaches justhodl-symdir, and what a stranger gets at each. Findings sealed; nothing is changed or released."""
from pathlib import Path
import http.client
import json
import sys
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402

FN = "justhodl-symdir"
lam, v2, v1, ssm, events = (boto3.client(s, "us-east-1") for s in ("lambda", "apigatewayv2", "apigateway", "ssm", "events"))


def ask(url, headers=None):
    u = urlsplit(url)
    c = http.client.HTTPSConnection(u.netloc, timeout=30)
    try:
        c.request("GET", (u.path or "/") + ("?" + u.query if u.query else ""), headers={"User-Agent": "Mozilla/5.0", **(headers or {})})
        r = c.getresponse()
        return r.status, r.read()[:160]
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, b""
    finally:
        c.close()


def main():
    out, urls = [], []
    def step(name, f):
        try:
            f()
        except Exception as e:  # noqa: BLE001
            out.append("could not look: %s %s %s" % (name, type(e).__name__, str(e)[:160]))
    def config():
        c = lam.get_function_configuration(FunctionName=FN)
        out.append("handler %s | held at %s" % (c["Handler"], lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")))
        for x in lam.list_function_url_configs(FunctionName=FN)["FunctionUrlConfigs"]:
            urls.append(x["FunctionUrl"]); out.append("url %s auth %s" % (x["FunctionArn"].split(":", 6)[-1], x["AuthType"]))
        for a in lam.list_aliases(FunctionName=FN)["Aliases"]:
            out.append("alias %s" % a["Name"])
    def policy():
        for s in json.loads(lam.get_policy(FunctionName=FN)["Policy"])["Statement"]:
            out.append("may start it: %s %s %s" % (s["Sid"], json.dumps(s["Principal"]), json.dumps(s.get("Condition", {}))[:200]))
    def gates():
        for a in v2.get_apis(MaxResults="500")["Items"]:
            if any(FN in i.get("IntegrationUri", "") for i in v2.get_integrations(ApiId=a["ApiId"], MaxResults="500")["Items"]):
                out.append("gateway v2 " + a["ApiId"]); urls.append(a["ApiEndpoint"].replace("wss", "https"))
        for a in v1.get_rest_apis(limit=500)["items"]:
            for r in v1.get_resources(restApiId=a["id"], limit=500, embed=["methods"])["items"]:
                if FN in json.dumps(r.get("resourceMethods", {}), default=str):
                    out.append("gateway v1 %s %s" % (a["id"], r["path"]))
    with report("ops_16031_symdir_addresses") as rep:
        for name, f in (("config", config), ("policy", policy), ("gateways", gates)):
            step(name, f)
        step("mode", lambda: out.append("engines' switch " + ssm.get_parameter(Name="/justhodl/door/mode")["Parameter"]["Value"]))
        for u in urls:
            for h in ({}, {"Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}):
                out.append("stranger, its own address, %s: %s" % ("as our page" if h else "plain", ask(u + "?q=SPY", h)))
        for base in ("https://justhodl-data-proxy.raafouis.workers.dev", "https://api.justhodl.ai", "https://justhodl.ai/_door/p", "https://00s.co/_door/p"):
            for p in ("/symdir?q=SPY", "/series?id=fred:DGS10", "/symsearch?q=SPY", "/quote?s=SPY"):
                out.append("stranger %s%s: %s" % (base, p, ask(base + p)))
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")


if __name__ == "__main__":
    main()
