set -e
OUT="$1"
case "$(cat lab/job)" in *docs*) python3 lab/docs.py lab/docs.txt "$OUT" ;; esac

case "$(cat lab/job)" in *engine*) python3 lab/engine.py "$OUT" ;; esac
case "$(cat lab/job)" in *probe*) python3 lab/probe.py "$OUT" ;; esac
case "$(cat lab/job)" in *live*) python3 lab/live.py "$OUT" ;; esac
case "$(cat lab/job)" in *look*) python3 -m pip install -q playwright; python3 lab/look.py "$OUT" ;; esac
