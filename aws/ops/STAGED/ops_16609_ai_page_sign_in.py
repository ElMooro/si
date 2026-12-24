"""ops 16609 (Khalid, Dec 24 04:22 UTC, "Repair it"): the AI page's sign-in check reaches the sign-in service again. Reads only, no
action is sent: nothing here can start a paid job."""
import json
import pathlib
import sys
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    from ops_report import report
    import private_artifact as PA
    tok, bad = PA.service_headers(), []                                   # never printed
    fake = "Bearer " + "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJub2JvZHkifQ.bm90LWEtc2lnbmF0dXJl"   # nobody's

    def ask(url, head):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=dict({"User-Agent": "Mozilla/5.0 justhodl-ops", "Origin": "https://justhodl.ai"}, **head)), timeout=60) as h:
                return h.status, h.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    with report("ops_16609_ai_page_sign_in") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(text)
            if not ok:
                bad.append(text)
        one, two = "https://api.justhodl.ai/ai/status", "https://justhodl-data-proxy.raafouis.workers.dev/ai/status"
        c, _ = ask(one, {"Authorization": fake})
        check(c == 401, "a made-up sign-in is checked and refused: %s (503 = the check itself is broken)" % c)
        c, _ = ask(one, {})
        check(c == 401, "a stranger is refused: %s" % c)
        c, _ = ask(two, {"Authorization": fake})
        check(c == 401, "the second address refuses a made-up sign-in: %s" % c)
        c, b = ask(two, tok)
        check(c == 200 and isinstance(json.loads(b or b"null"), dict), "the engine answers our own service with its status: %s (%d bytes)" % (c, len(b)))
        c, b = ask("https://justhodl.ai/ai.html", {})
        check(c == 200 and b"X-Request-Nonce" in b and b"before you press again" in b, "the page sends each press once: %s" % c)
        r.kv(problems=len(bad))
        if bad:
            sys.exit(1)


main()
