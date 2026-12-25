"""ops 16017 - ops 16016 again without our own pass: jh_pass adds it to every urllib question to our addresses, so 16016 asked as
ourselves there. Here each question goes out by http.client with only the headers named. GET only, findings sealed, the door
stays off."""
from pathlib import Path
from urllib.parse import urlsplit
import http.client
import importlib.util

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("ops_16016", HERE / "ops_16016_sign_in_lock_phone_and_second_address.py")
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)


def ask(url, headers=None):
    u, last = urlsplit(url), "no answer"
    for _ in range(2):
        c = http.client.HTTPSConnection(u.netloc, timeout=45)
        try:
            c.request("GET", (u.path or "/") + ("?" + u.query if u.query else ""), headers={"User-Agent": "Mozilla/5.0 JustHodl-ops", "Accept": "text/html,*/*", **(headers or {})})
            r = c.getresponse()
            return r.status, len(r.read())
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
        finally:
            c.close()
    return last, 0


p.ask = ask
_report = p.m.report
p.m.report = lambda name: _report("ops_16017_sign_in_lock_phone_without_our_pass")
if __name__ == "__main__":
    p.main()
