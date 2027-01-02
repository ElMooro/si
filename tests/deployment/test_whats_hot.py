"""What's hot (Khalid, 2027-01-01 19:55 UTC: "In both desktop and mobile app you should highlist hottest themes, hottest etfs, hottest stocks.
Etfs and stocks with biggest inflows and outflows. Stocks and etfs and themes witn biggest mentions")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = ('aws', 'lambdas', 'justhodl-whats-hot', 'source')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, *SRC[:3], 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '16 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_only_gdelt_starts_nothing_and_never_writes_another_engines_document():
    src, press = text(*SRC, 'lambda_function.py'), text(*SRC, 'wh_press.py')
    assert set(re.findall(r'https?://[a-z0-9.\-]+', press)) == {'http://data.gdeltproject.org'} and 'urllib' not in src
    for part in ('wh_build.py', 'wh_names.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now', 'time.time'):
            assert word not in text(*SRC, part), (part, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'log_signal', 'place_order'):
        assert word not in (src + press).lower(), word
    assert re.findall(r'\n\s+put\(c, (\w+),', src) == ['OUT', 'HIST'] and 'OUT, HIST = "data/whats-hot.json", "data/whats-hot/history.json"' in src
    assert 'BANK = "whats-hot-bank/v1/"' in src and 'whats-hot-bank' not in text('whats-hot.html') + text('jh-whats-hot.js')


def test_schedule_runs_once_a_day_after_the_lists_it_reads():
    cfg = json.loads(text(*SRC[:3], 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = {x['name']: x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules']}
    row = rows[sch['schedule_name']]
    assert row['expr'] == sch['cron'] and row['state'] == 'ENABLED' and row['targets'][0]['arn'].endswith(':function:justhodl-whats-hot')

    def minute(cron):
        m, h = re.match(r'cron\((\d+) (\d+) \* \* \? \*\)', cron).groups()
        return int(h) * 60 + int(m)
    assert minute(row['expr']) >= minute(rows['justhodl-theme-heat-daily']['expr']) + 15


def test_page_front_block_icon_and_go_commands_are_wired():
    page, js, home = text('whats-hot.html'), text('jh-whats-hot.js'), text('index.html')
    assert 'content="justhodl-whats-hot"' in page and '/data/whats-hot.json' in js and '/data/whats-hot/history.json' in js
    for i in set(re.findall(r'(?:\$|chips)\("([a-z-]+)"', js)):
        assert 'id="%s"' % i in page, i
    assert home.index('id="hd-hot"') < home.index('id="hd-banner"') < home.index('id="hd-grid"') and '/jh-whats-hot.js' in home
    assert text('jh-tool-cats.js') == text('desktop', 'src', 'shared', 'toolcats.js') and '"t-hot"' in text('jh-tool-cats.js')
    go = text('jh-chart-bbgo.js')
    assert 'id: "HOT"' in go and 'id: "HOTIO"' in go and 'id: "HOTSAY"' in go and '/whats-hot.html' in text('desktop', 'registry.json')


def test_the_page_says_what_is_counted_and_that_hot_is_no_reason_to_buy():
    js = text('jh-whats-hot.js')
    for words in ('Hot is not a reason to buy', 'A stock has no inflow of its own', 'Talk on X isn', 'A usual week', 'because every share bought is a share sold'):
        assert words in js, words
