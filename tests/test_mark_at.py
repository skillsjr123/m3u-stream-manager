"""
Marking a problem at a chosen date and time (2026-12-14). Not everyone gets to
Troubleshoot within the hour; a day later is common.

Covers:
  1. a mark at a chosen time, sent in UTC, is stored in local time
  2. future, more than a week back, and garbage times are refused
  3. the old minutes_ago form still works
  4. marks are listed by when the problem happened, not when it was marked
  5. a time older than the proxy's log gets a warning
  (also: an export window with no proxy lines no longer crashes)
  6. the export summary says the mark was made later, and notes a short log
  7. the timeline and ffmpeg log say when the mark is outside them
"""
import asyncio, json, os, sys
from datetime import datetime, timedelta, timezone
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


class Req:
    def __init__(self, body=None):
        self._b = body
        self.headers = {'X-Requested-With': 'm3u-dashboard'}
        self.host = '127.0.0.1:8080'
        self.match_info = {}

    async def json(self):
        return self._b


async def post(p, body):
    r = await p.handle_report_post(Req(body))
    return r.status, json.loads(r.text)


async def main():
    ok = []
    if os.path.exists('problem_reports.json'):
        os.remove('problem_reports.json')
    p = make_proxy()
    p._reports = []
    now = datetime.now()
    m.LOG_FILE = 'mark_at_test.log'
    with open(m.LOG_FILE, 'w', encoding='utf-8') as f:
        f.write(f"{(now - timedelta(hours=30)):%Y-%m-%d %H:%M:%S},000 - INFO - oldest line\n")

    print("\nTest 1: a chosen date and time")
    when = (now - timedelta(days=1, hours=2)).replace(second=0, microsecond=0)
    utc = when.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')
    st, data = await post(p, {'at': utc, 'note': 'NBC 4 froze yesterday'})
    ok.append(report(f"accepted (HTTP {st})", st == 200))
    ok.append(report(f"stored in local time ({data.get('report', {}).get('time')})",
                     data.get('report', {}).get('time') == when.astimezone().isoformat(timespec='seconds')))
    ok.append(report("no log warning when the log reaches that far", data.get('warning') is None))

    print("\nTest 2: refused times")
    st, data = await post(p, {'at': (now + timedelta(hours=1)).isoformat()})
    ok.append(report(f"future refused ({data.get('error')})", st == 400))
    st, data = await post(p, {'at': (now - timedelta(days=8)).isoformat()})
    ok.append(report(f"8 days back refused ({data.get('error')})", st == 400))
    st, data = await post(p, {'at': 'last tuesday'})
    ok.append(report("garbage refused", st == 400))
    st, data = await post(p, {'at': (now + timedelta(seconds=30)).isoformat()})
    ok.append(report("a few seconds of clock difference is allowed and clamped to now",
                     st == 200 and datetime.fromisoformat(data['report']['time']) <= datetime.now().astimezone()))

    print("\nTest 3: minutes_ago still works")
    st, data = await post(p, {'minutes_ago': 15, 'note': 'quick one'})
    ok.append(report("accepted", st == 200))

    print("\nTest 4: order")
    times = [r['time'] for r in data['reports']]
    ok.append(report("newest problem first, the backdated one last",
                     times == sorted(times, reverse=True) and data['reports'][-1]['note'] == 'NBC 4 froze yesterday'))

    print("\nTest 5: older than the log")
    st, data = await post(p, {'at': (now - timedelta(days=2)).isoformat()})
    ok.append(report(f"warned: {data.get('warning')}", st == 200 and data.get('warning')
                     and 'only goes back to' in data['warning']))
    ok.append(report("payload says how far the log goes back", bool(data.get('log_since'))))

    print("\nTest 6: export summary")
    center = when
    bundle = await p._build_support_bundle(center, center - timedelta(minutes=30),
                                           center + timedelta(minutes=30), False)
    summ = '\n'.join(bundle['files']['SUMMARY.txt'])
    ok.append(report("mark shown with how much later it was marked",
                     'NBC 4 froze yesterday' in summ and 'marked 1 day 2 h later' in summ))
    ok.append(report("an empty proxy log window is said in words, not a crash",
                     bundle['files']['proxy_log.txt'][0].startswith('(The proxy logged nothing between')))
    bundle2 = await p._build_support_bundle(now - timedelta(days=2), now - timedelta(days=2, minutes=30),
                                            now - timedelta(days=2) + timedelta(minutes=30), False)
    ok.append(report("a window older than the log is noted",
                     any("only goes back to" in n for n in bundle2['notes'])))

    print("\nTest 7: timeline and ffmpeg outside the mark")
    lines = [f"{(now - timedelta(hours=3, seconds=10 * k)):%Y-%m-%d %H:%M:%S}.000 Debug SessionManager: "
             f"Playback progress (TimeUpdate) reported by app Roku SG 4.1.80 on TV Room playing FOX 2. "
             f"Position: {k * 10000} ms. PlaySessionId: ABCDEF123456-0. IsPaused: False" for k in range(10, 0, -1)]
    tl, _ = m.emby_timeline(lines, now, {'FOX 2'}, m.Redactor())
    ok.append(report("timeline says no session near the mark",
                     any(l.startswith('No play session within') for l in tl)))
    ff = '\n'.join(['2026-12-13 20:00:00.000'] + [f"20:00:{s:02d}.000 frame={s} fps=30" for s in range(0, 50, 5)])
    out = m.ffmpeg_extract(ff, m.Redactor(), center=datetime(2026, 12, 13, 23, 0))
    ok.append(report("ffmpeg log says the mark is outside it",
                     any('no progress within' in l for l in out)))

    for f in (m.LOG_FILE, 'problem_reports.json', 'down_channels.json'):
        if os.path.exists(f):
            os.remove(f)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
