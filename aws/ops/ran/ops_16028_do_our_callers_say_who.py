"""ops 16028 - the two older engines that ask the others (ultimate-orchestrator, chatgpt-agent-api) run once each, fresh from their
repair; the door on the asked engines only watches and writes down who it would refuse. Nothing is changed. Findings sealed."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import importlib.util
import json
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[0] / "checks"))
spec = importlib.util.spec_from_file_location("ops_16009", HERE / "ops_16009_sign_in_lock_who_asks.py")
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
import sealed_report  # noqa: E402

bad = 0
with m.report("ops_16028_do_our_callers_say_who") as rep:
    lam = m.boto3.client("lambda", region_name="us-east-1", config=m.Config(read_timeout=100, retries={"max_attempts": 0}))
    out, t = [], time.time()
    for fn in ("justhodl-ultimate-orchestrator", "chatgpt-agent-api"):
        c = lam.get_function_configuration(FunctionName=fn)
        r = lam.invoke(FunctionName=fn, Payload=json.dumps({"httpMethod": "GET", "headers": {"x-jh-pass": m.sys.modules["jh_pass"].value("pass")} if "jh_pass" in m.sys.modules else {}, "queryStringParameters": {}}).encode())
        out.append("%s modified %s answered %s %s" % (fn, c["LastModified"], r.get("FunctionError"), r["Payload"].read(300)))
    time.sleep(35)
    m.HOURS = (time.time() - t + 2) / 3600
    with ThreadPoolExecutor(8) as ex:
        for n, c in ex.map(m.engine, m.ENGINES):
            hit = {k: v for k, v in c.items() if "Python-urllib" in k or "not read" in k}
            if hit:
                bad += 1
                out.append("%s %s" % (n, hit))
    rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
    rep.log("engines that would have refused one of ours: %d" % bad)
sys.exit(1 if bad else 0)
