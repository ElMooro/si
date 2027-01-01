set -e
OUT="$1"
case "$(cat lab/job)" in
  *pull*) python3 lab/pull.py "$OUT" ;;
esac
case "$(cat lab/job)" in
  *look*) python3 -m pip install -q playwright; python3 lab/look.py "$OUT" ;;
esac
case "$(cat lab/job)" in
  *py*) python3 -m pip install -q playwright; python3 lab/do.py "$OUT" ;;
esac
case "$(cat lab/job)" in
  *page*) python3 -m pip install -q playwright; python3 lab/page.py "$OUT" ;;
esac
case "$(cat lab/job)" in
  *live*) python3 -m pip install -q playwright; python3 lab/live3.py "$OUT" ;;
esac
