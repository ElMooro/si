"""ops 16027 - the way back in: a code by e-mail goes out to the owner's own address, and a wrong code opens nothing. No code is read
or printed here. http.client only (jh_pass would add our pass)."""
from pathlib import Path
import importlib.util
import json
import secrets
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[0]))
from ops_report import report  # noqa: E402

spec = importlib.util.spec_from_file_location("ops_16018", HERE / "ops_16018_no_sign_in_app_strangers.py")
s = importlib.util.module_from_spec(spec)
spec.loader.exec_module(s)
bad = 0
with report("ops_16027_backup_code_goes_out") as rep:
    app = {"X-JH-App": secrets.token_urlsafe(32)}
    st, b, _ = s.ask(s.SITE + "/_door/code/send", app, {})
    j = json.loads(b or b"{}") if st == 200 else {}
    bad += st != 200 or not j.get("id")
    rep.log("a code by e-mail: %s, %s" % (st, "sent" if j.get("id") else "NOT sent"))
    st, b, k = s.ask(s.SITE + "/_door/code/check", app, {"id": j.get("id"), "code": "ABCDEFGH"})
    bad += st != 401 or bool(k)
    rep.log("a wrong code: %s, %s" % (st, "a cookie came back" if k else "nothing came back"))
sys.exit(1 if bad else 0)
