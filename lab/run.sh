set -e
OUT="$1"
case "$(cat lab/job)" in *pull*) python3 lab/pull.py "$OUT" ;; esac
case "$(cat lab/job)" in *page*) python3 -m pip install -q playwright pillow; python3 lab/page.py "$OUT" ;; esac
case "$(cat lab/job)" in *live*) python3 -m pip install -q playwright pillow; python3 lab/live.py "$OUT" ;; esac
