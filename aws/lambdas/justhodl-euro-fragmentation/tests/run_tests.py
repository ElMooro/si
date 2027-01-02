"""Network-free production macro donor builders and capacity handler regressions."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[3]/"shared/tests"))
from macro_donor_test_support import run

if __name__=="__main__":
    from ciss_vintage_test_support import load, TODAY, NOW
    from datetime import timedelta
    from unittest.mock import patch
    engine=load('justhodl-euro-fragmentation')
    with patch.object(engine,'_get',side_effect=AssertionError('Current cache should avoid rate-limited API')):
        completed=(NOW.date().replace(day=1)-timedelta(days=1)).isoformat()
        assert engine.fred('IRLTLT01DEM156N',cached=[{'date':TODAY,'value':99},{'date':completed,'value':0}]) == [(completed,0)]
    with patch.object(engine,'_get',return_value=b'{"observations": [{"date":"2026-08-01","value":"3.2"}]}') as live:
        assert engine.fred('IRLTLT01DEM156N',cached=[{'date':'2000-01-01','value':8}])[0][1] == 3.2
        assert live.call_count==1
    # A country whose FRED copy is a month late takes the month the platform holds from the ECB.
    rows=[('2026-10-01',4.68),('2026-09-01',4.36)]
    stored={'points':[['2026-10',4.7],['2026-11',4.497],['2026-12',4.4]]}
    from datetime import datetime, timezone
    joined=engine.add_newer_months(rows,stored,datetime(2026,12,23,tzinfo=timezone.utc))
    assert joined==[('2026-11-01',4.497)]+rows, joined
    assert engine.add_newer_months(rows,None,NOW)==rows and engine.add_newer_months([],stored,NOW)==[]
    from ciss_vintage_test_support import run as run_ciss
    run_ciss()
    run()
