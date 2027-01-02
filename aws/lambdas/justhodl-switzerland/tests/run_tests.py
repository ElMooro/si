"""Three-month changes go by the calendar, whatever the series' own rhythm (2026-12-23)."""
import importlib.util, os, sys
from datetime import date, timedelta
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
spec = importlib.util.spec_from_file_location("swiss", os.path.join(HERE, "..", "source", "lambda_function.py"))
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)

monthly = [["%d-%02d-01" % (2010 + i // 12, i % 12 + 1), 100.0 + i] for i in range(150)]
assert m.stats(monthly, 63)["chg_3m"] == round((249 / 246 - 1) * 100, 2)
assert m.stats([[d[:7], v] for d, v in monthly], 63)["chg_3m"] == round((249 / 246 - 1) * 100, 2)
daily = [[(date(2026, 1, 1) + timedelta(days=i)).isoformat(), 1.0 + i] for i in range(300)]
last = date(2026, 1, 1) + timedelta(days=299)
then = (date(last.year, last.month - 3, last.day) - date(2026, 1, 1)).days
assert m.stats(daily, 63)["chg_3m"] == round((300.0 / (1 + then) - 1) * 100, 2)
assert m.stats(monthly[-3:], 63)["chg_3m"] is None
print("ok three-month changes by the calendar")
