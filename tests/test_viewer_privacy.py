"""
Viewer privacy: what a viewer session may receive from /status and /api/reports.
Admins (and requests with sign-in off) get the full payload; viewers get first
names and device type only, and nothing that identifies an account, a device,
an app, an address or where someone is.
Run from this folder:  python test_viewer_privacy.py
"""
import asyncio, json, os, sys
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy
# Reuse test_viewers' fake media server without running its suite.
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'test_viewers.py'), encoding='utf-8')
     .read().split('\nasync def main')[0])

VIEWER = {'name': 'kids.tv', 'role': 'viewer'}
ADMIN = {'name': 'demo.admin', 'role': 'admin'}


class Req(dict):
    def __init__(self, user, body=None):
        super().__init__(user=user)
        self._b = body
        self.headers = {'X-Requested-With': 'm3u-dashboard'}
        self.host = '127.0.0.1:8080'
        self.match_info = {}

    async def json(self):
        return self._b


FORBIDDEN = ['1.2.3.4', '192.168.1.50', '172.17.0.1', 'Roku Streambar', 'Living Room TV',
             'Bedroom Fire Stick', 'Kitchen Tablet', 'Roku SG', 'AndroidTv', 'BenJamin', 'JimRRIS',
             'emby_url', 'client_ip', 'source_priority', '"remote"', 'transcode_reasons', 'device_name',
             'user_name', 'channel_serves', '"sources"', 'play_method']


async def main():
    ok = []
    print("\nP1: first names and device types")
    fn, dt = getattr(m, 'first_name', None), getattr(m, 'device_type', None)
    ok.append(report("first_name exists", callable(fn)))
    ok.append(report("device_type exists", callable(dt)))
    if callable(fn) and callable(dt):
        ok.append(report("jim.harris -> Jim, BenJamin -> Benjamin",
                         fn('jim.harris') == 'Jim' and fn('BenJamin') == 'Benjamin'))
        ok.append(report("punctuation-only or empty -> Someone", fn('__') == 'Someone' and fn('') == 'Someone'
                         and fn(None) == 'Someone'))
        ok.append(report("mary-ann smith -> Mary", fn('mary-ann smith') == 'Mary'))
        ok.append(report(f"an email-shaped login gives only the first name ({fn('jim@harris.net')})",
                         fn('jim@harris.net') == 'Jim' and fn('@home') == 'Home'))
        cases = [(('iPhone 15', 'Emby for iOS'), 'phone'), (('Kitchen Tablet', ''), 'tablet'),
                 (('DESKTOP-AB12', 'Emby Web'), 'computer'), (('Bedroom Fire Stick', 'AndroidTv'), 'TV'),
                 (('Roku Streambar - YL00AE676522', 'Roku SG'), 'TV'), (('Living Room TV', ''), 'TV'),
                 (('Thing', ''), 'a device'), ((None, None), 'a device'), (('iPad', ''), 'tablet'),
                 (('Pixel 8', 'Emby for Android'), 'phone')]
        bad = [(a, want, dt(*a)) for a, want in cases if dt(*a) != want]
        ok.append(report(f"device types ({bad})", not bad))

    m.FailoverTuning.cache_refresh_stagger = 0
    p = make_proxy()
    await p.refresh_channel_cache()
    runner, port = await start_fake_emby()
    p.emby_url = f'http://127.0.0.1:{port}'
    p.emby_api_key = 'testkey-viewers-123'
    try:
        stream = m.ActiveStream(channel_name='FOX 2 METRO', source=p.sources[1], client_ip='172.17.0.1')
        p.active_streams['172.17.0.1:FOX 2 METRO'] = stream
        await p.poll_emby_sessions()

        print("\nP2: /status by role")
        full = json.loads((await p.handle_status(None)).text)
        admin = json.loads((await p.handle_status(Req(ADMIN))).text)
        ok.append(report("admin gets the same payload as sign-in off", admin == full))
        ok.append(report("admin still sees user and device names",
                         'BenJamin' in json.dumps(admin) and 'Living Room TV' in json.dumps(admin)))
        raw = (await p.handle_status(Req(VIEWER))).text
        viewer = json.loads(raw)
        leaked = [f for f in FORBIDDEN if f in raw]
        ok.append(report(f"viewer status carries none of the private fields (found: {leaked})", not leaked))
        ok.append(report("viewer status is marked as the viewer version", viewer.get('viewer') is True))
        by = {s['channel']: s for s in viewer.get('streams', [])}
        fox2 = by.get('FOX 2 METRO', {}).get('viewers', [])
        ok.append(report(f"FOX 2 watchers are first name and device type ({fox2})",
                         [(v.get('name'), v.get('device')) for v in fox2]
                         == [('Benjamin', 'TV'), ('Grandma', 'TV'), ('Jimrris', 'TV')]))
        ok.append(report("paused flag kept for the viewer card", any(v.get('is_paused') for v in fox2)))
        fox17 = by.get('FOX 17 GRAND RAPIDS', {})
        ok.append(report("discovered stream: Kitchen Tablet becomes a tablet, no address",
                         fox17.get('discovered') is True
                         and [(v.get('name'), v.get('device')) for v in fox17.get('viewers', [])]
                         == [('Grandma', 'tablet')]))
        ok.append(report("viewer keeps the harmless facts the Guide shows",
                         all(k in viewer for k in ('watch_cap_seconds', 'daily_reset', 'cached_channels',
                                                   'emby_sessions_count'))))
        ok.append(report("viewer streams keep the seconds since the last playlist load",
                         all('last_reload_seconds_ago' in st for st in viewer.get('streams', []))))
        ok.append(report("viewer keeps the counts the home page needs",
                         all(k in viewer for k in ('active_streams', 'total_sources', 'available_sources',
                                                   'provider_down_channels', 'down_channels'))))

        print("\nP3: /api/reports by role")
        p._reports = [{'time': '2026-12-15T20:41:00', 'marked': '2026-12-15T20:44:00', 'note': 'TSN 1 froze'}]
        a = json.loads((await p.handle_reports_get(Req(ADMIN))).text)
        ok.append(report("admin reports unchanged (marked time kept)", bool(a['reports'][0].get('marked'))))
        v = json.loads((await p.handle_reports_get(Req(VIEWER))).text)
        ok.append(report("viewer marks carry time and note only",
                         v['reports'] and all(set(r) == {'time', 'note'} for r in v['reports'])))
        ok.append(report("viewer reports omit the media server flag", 'emby' not in v))
        m.LOG_FILE = 'privacy_test.log'
        open(m.LOG_FILE, 'w').close()
        p._save_reports = lambda: None
        r = await p.handle_report_post(Req(VIEWER, {'minutes_ago': 1, 'note': 'stuck'}))
        body = json.loads(r.text)
        ok.append(report("viewer's own mark is accepted", r.status == 200 and body.get('ok')))
        ok.append(report("POST answer to a viewer is the viewer version",
                         all(set(x) == {'time', 'note'} for x in body.get('reports', [])) and 'emby' not in body
                         and set(body.get('report', {})) == {'time', 'note'}))
    finally:
        await runner.cleanup()
        if os.path.exists('privacy_test.log'):
            os.remove('privacy_test.log')

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
