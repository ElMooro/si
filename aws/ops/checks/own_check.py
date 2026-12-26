"""The mark our own checks carry when they ask as a stranger, so the watch on strangers (scripts/stranger_watch.py) doesn't take them for one.

    from own_check import headers
    connection.request("GET", path, headers=headers(url))        # beside whatever else the check sends

It opens nothing: the lock doesn't know it. It is made from the service secret and good for one day, and the watch believes it only from a GitHub
runner or our own Amazon region. A check that carries it reports what it was given itself."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "shared"))
NAME = "X-JH-Check"
OURS = re.compile(r"^https://(?:(?:www\.|api\.)?justhodl\.ai|(?:www\.)?00s\.co|justhodl-(?:data|ai|yahoo)-proxy\.raafouis\.workers\.dev)(?=[/?#]|$)", re.I)


def use(day):
    return "check:" + day.strftime("%Y-%m-%d")


def days(now, back=8):
    return [now + timedelta(days=1 - n) for n in range(back + 2)]


def headers(url):
    if not OURS.match(str(url)):
        return {}
    import jh_pass
    got = jh_pass.value(use(datetime.now(timezone.utc)))
    return {NAME: got} if got else {}
