"""ops 16008 - ops 16005 again with the guard that also logs what kind of caller it would refuse (still only watching).

Puts aws/shared/door_guard.py in front of each engine below: its live package is taken as it is, two small shared files
are added to it, and the entry point becomes door_guard.<module>. The engine's own code is not changed or rebuilt. The
guard starts in "watch": it answers everybody and notes who would be refused. Three engines go first; the rest follow only
when those three answer exactly as before. `UNDO = True` puts every entry point back.
Findings are committed encrypted (checks/sealed_report.py)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import io
import os
import sys
import traceback
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

UNDO = False
ENGINES = {
    "alphavantage-market-agent": "lambda_alphavantage_agent",
    "alphavantage-technical-analysis": "lambda_function",
    "bea-economic-agent": "lambda_bea_agent",
    "benzinga-news-agent": "lambda_function",
    "bls-labor-agent": "lambda_bls_agent",
    "bond-indices-agent": "lambda_function",
    "census-economic-agent": "lambda_census_agent",
    "cftc-futures-positioning-agent": "lambda_function",
    "chatgpt-agent-api": "lambda_function",
    "coinmarketcap-agent": "advanced_coinmarketcap_agent",
    "dollar-strength-agent": "lambda_dollar_agent",
    "enhanced-repo-agent": "update_repo_agent",
    "fedliquidityapi": "lambda_function",
    "fmp-fundamentals-agent": "lambda_function",
    "fred-ice-bofa-api": "lambda_function",
    "global-liquidity-agent-v2": "global_liquidity_fixed",
    "google-trends-agent": "lambda_function_enhanced",
    "justhodl-a2a-bus": "lambda_function",
    "justhodl-ai": "lambda_function",
    "justhodl-ai-chat": "massive_door",
    "justhodl-ask": "lambda_function",
    "justhodl-chart-data": "lambda_function",
    "justhodl-edgar-insiders": "lambda_function",
    "justhodl-edge-engine": "lambda_function",
    "justhodl-equity-research": "lambda_function",
    "justhodl-financial-secretary": "massive_door",
    "justhodl-fred-proxy": "lambda_function",
    "justhodl-fundamental-graphs": "lambda_function",
    "justhodl-investor-agents": "lambda_function",
    "justhodl-ka-metrics": "lambda_function",
    "justhodl-khalid-metrics": "lambda_function",
    "justhodl-news-sentiment": "lambda_function",
    "justhodl-options-flow": "lambda_function",
    "justhodl-portfolio-admin": "lambda_function",
    "justhodl-push-api": "lambda_function",
    "justhodl-research-critique": "lambda_function",
    "justhodl-stock-ai-research": "lambda_function",
    "justhodl-stock-analyzer": "massive_door",
    "justhodl-stock-screener": "lambda_function",
    "justhodl-stress-simulator": "lambda_function",
    "justhodl-symdir": "lists_door",
    "justhodl-tax-plan": "lambda_function",
    "justhodl-trade-journal": "lambda_function",
    "justhodl-ultimate-orchestrator": "lambda_function",
    "justhodl-valuations-agent": "lambda_function",
    "justhodl-watchlist": "lambda_function",
    "justhodl-wealth-plan": "lambda_function",
    "justhodl-wl-series-api": "lambda_function",
    "macro-financial-intelligence": "lambda_function",
    "manufacturing-global-agent": "lambda_manufacturing_agent",
    "news-sentiment-agent": "lambda_news_agent",
    "openbb-websocket-broadcast": "lambda_function",
    "openbb-websocket-handler": "lambda_function",
    "securities-banking-agent": "lambda_securities_agent",
    "treasury-api": "lambda_function",
    "volatility-monitor-agent": "lambda_volatility_agent",
    "xccy-basis-agent": "lambda_function",
}
R = "us-east-1"
lam = boto3.client("lambda", region_name=R, config=Config(max_pool_connections=20, read_timeout=70, retries={"max_attempts": 8, "mode": "adaptive"}))
FILES = {n: (ROOT / "aws/shared" / n).read_bytes() for n in ("door_guard.py", "jh_pass.py")}


def packed(raw):
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(raw)) as old, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as new:
        for i in old.infolist():
            if i.filename not in FILES:
                new.writestr(i, old.read(i.filename), compress_type=zipfile.ZIP_DEFLATED)
        for n, body in FILES.items():
            i = zipfile.ZipInfo(n, (2026, 12, 23, 0, 0, 0))
            i.external_attr = 0o644 << 16
            new.writestr(i, body, compress_type=zipfile.ZIP_DEFLATED)
    return out.getvalue()


def one(item):
    name, module = item
    try:
        got = lam.get_function(FunctionName=name)
        now, want = got["Configuration"]["Handler"], ("" if UNDO else "door_guard.") + module + ("" if not UNDO else ".lambda_handler")
        with urllib.request.urlopen(got["Code"]["Location"], timeout=60) as f:
            held = zipfile.ZipFile(io.BytesIO(f.read()))
        if now == want and (UNDO or all(n in held.namelist() and held.read(n) == b for n, b in FILES.items())):
            return name, "already"
        if not UNDO:
            if now not in (want, module + ".lambda_handler"):
                return name, "LEFT: entry point is " + now
            with urllib.request.urlopen(got["Code"]["Location"], timeout=60) as f:
                raw = f.read()
            names = zipfile.ZipFile(io.BytesIO(raw)).namelist()
            if module + ".py" not in names:
                return name, "LEFT: no %s.py in its package" % module
            lam.update_function_code(FunctionName=name, ZipFile=packed(raw), RevisionId=got["Configuration"]["RevisionId"])
            lam.get_waiter("function_updated_v2").wait(FunctionName=name)
        lam.update_function_configuration(FunctionName=name, Handler=want)
        lam.get_waiter("function_updated_v2").wait(FunctionName=name)
        # Started once from inside: the package must load. An unknown event is each engine's own to refuse.
        r = lam.invoke(FunctionName=name, InvocationType="DryRun")
        return name, "done %s" % r["StatusCode"]
    except Exception as e:
        return name, "FAILED %s %s" % (type(e).__name__, str(e)[:160])


def asked(url):
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl-door-check"})
    try:
        with urllib.request.build_opener().open(req, timeout=40) as f:
            return f.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception as e:
        return type(e).__name__


def main():
    import sealed_report
    out, bad = [], True
    with report("ops_16008_sign_in_lock_guard_says_who") as rep:
        rep.heading("16008 - engines ask who is calling (watching only)")
        try:
            ssm = boto3.client("ssm", region_name=R)
            try:
                mode = ssm.get_parameter(Name="/justhodl/door/mode")["Parameter"]["Value"]
            except ssm.exceptions.ParameterNotFound:
                mode = "watch"
                ssm.put_parameter(Name="/justhodl/door/mode", Value=mode, Type="String", Description="The site's sign-in door at the engines' own addresses: off, watch or on")
            out.append("mode " + mode)
            urls = {}
            for n in ENGINES:
                try:
                    urls[n] = lam.get_function_url_config(FunctionName=n)["FunctionUrl"]
                except lam.exceptions.ResourceNotFoundException:
                    pass
            with ThreadPoolExecutor(8) as ex:
                before = dict(zip(urls, ex.map(asked, urls.values())))
                first = [n for n in urls if before[n] == 200][:3]
                done = dict(ex.map(one, [(n, ENGINES[n]) for n in first]))
                after = {n: asked(urls[n]) for n in first}
                if all(after[n] == before[n] and not done[n].startswith("FAILED") for n in first):
                    done.update(ex.map(one, [(n, m) for n, m in ENGINES.items() if n not in done]))
                    after = dict(zip(urls, ex.map(asked, urls.values())))
                else:
                    out.append("STOPPED after the first three")
            for n in ENGINES:
                out.append("%s: %s | asked before %s, after %s%s" % (n, done.get(n, "not touched"), before.get(n), after.get(n), "" if before.get(n) == after.get(n) else "   <-- differs"))
            # 502 = the package does not start, 401 = the guard refuses while it should only watch: put that engine back at once
            for n in [n for n in after if after[n] in (401, 500, 502) and before[n] not in (after[n], 401, 500, 502) and done[n].startswith("done")]:
                lam.update_function_configuration(FunctionName=n, Handler=ENGINES[n] + ".lambda_handler")
                out.append("PUT BACK " + n)
            bad = any(v.startswith("FAILED") for v in done.values()) or any("PUT BACK" in x or "STOPPED" in x for x in out)
        except Exception:
            out.append("stopped " + traceback.format_exc()[-1200:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed; the guard only watches")
    sys.stdout.flush()
    if bad:
        sys.exit(1)
    os._exit(0)                                                          # 16005 had finished and its process stayed for 20 minutes


if __name__ == "__main__":
    import urllib.error
    main()
