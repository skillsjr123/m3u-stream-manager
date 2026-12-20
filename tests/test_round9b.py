"""
Round 9, part 2: findings from the pre-deployment server sweep.
- One failing step does not stop the background loop for good.
- Provider code history copes with a hand-edited or odd provider_codes.json.
- A channel-list refresh that fails keeps the last good list; two at once fetch once.
- A wrong current password while signed in counts towards the lockout, and the lockout holds.
- Down marks for channels that left the lineup, or that are over a week old, are dropped.
- /stream/ for a channel that is not in the lineup is refused before any provider fetch.
- Odd input to /seg/ and /api/reports is refused, not a crash.
- The cross-site check accepts the host a trusted reverse proxy forwards.
- The playlist-key warning list does not grow forever.
- Provider code history is saved at shutdown.
Run from this folder:  python test_round9b.py
"""
import asyncio, ipaddress, json, os, sys, tempfile, time
from tempclean import remove_at_exit
import importlib
from datetime import datetime, timedelta
from aiohttp.test_utils import TestServer, TestClient, make_mocked_request

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r9btest'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

results = []
H = {'X-Requested-With': 'm3u-dashboard', 'Content-Type': 'application/json'}
PW = 'correct horse battery'


class Grab(__import__('logging').Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


LOG = Grab()
__import__('logging').getLogger().addHandler(LOG)


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


async def post(c, path, body=None, headers=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=headers or H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


async def loop_checks(p):
    print("\nThe background loop")
    calls = []

    def boom(*a, **k):
        raise KeyError('widespread')

    async def noop():
        return None

    async def cleanup():
        calls.append('cleanup')

    p.code_stats.evaluate = boom
    p.poll_emby_sessions = noop
    p.cleanup_stale_streams = cleanup
    p.cleanup_old_failures = noop
    p.retest_down_channels = noop
    real = m.FailoverTuning.poll_interval
    m.FailoverTuning.poll_interval = 0.01
    task = asyncio.create_task(p.periodic_tasks(None))
    await asyncio.sleep(0.3)
    m.FailoverTuning.poll_interval = real
    report("a step that raises does not end the loop", not task.done())
    report(f"the other steps keep running ({len(calls)} cleanups)", len(calls) >= 3)
    task.cancel()
    try:
        await task
    except (asyncio.CancelledError, Exception):
        pass
    # A daily reset that fails is tried again soon, not skipped for a day.
    real_reset = p.reset_account_usage

    def bad_reset(*a, **k):
        raise RuntimeError('reset failed')
    p.reset_account_usage = bad_reset
    p.next_daily_reset = m.utcnow() - timedelta(seconds=1)
    await p._periodic_step(1)
    p.reset_account_usage = real_reset
    wait = (p.next_daily_reset - m.utcnow()).total_seconds() if p.next_daily_reset else -1
    report(f"a daily reset that fails is tried again within minutes ({wait:.0f}s)", 0 < wait <= 600)


def code_stats_checks():
    print("\nProvider code history")
    path = os.path.join(TMP, 'codes.json')
    s = m.ProviderCodeStats(path)
    s.codes = {'502': {'count': 1}}                 # an older entry without the judging counters
    s.pending = [(time.time() - 3600, '502', 'ACCT0001')]
    try:
        s.evaluate()
        report("an entry without its counters is judged, not a crash", s.codes['502'].get('unclear', 0)
               + s.codes['502'].get('isolated', 0) + s.codes['502'].get('widespread', 0) == 1)
    except Exception as e:
        report(f"an entry without its counters is judged, not a crash ({type(e).__name__})", False)
    open(path, 'w').write('[1, 2, 3]')
    try:
        t = m.ProviderCodeStats(path)
        t.load()
        report("a file that is a list, not an object, starts fresh", t.codes == {})
    except Exception as e:
        report(f"a file that is a list, not an object, starts fresh ({type(e).__name__})", False)


async def cache_checks(p):
    print("\nThe channel list refresh")
    m.FailoverTuning.cache_refresh_stagger = 0
    p.channel_list.clear()
    p.channel_list.update({'FOX 2 METRO': {'name': 'FOX 2 METRO'}, 'NBC 4 METRO': {'name': 'NBC 4 METRO'}})
    p.channel_cache.clear()
    p.channel_cache[1] = {'FOX 2 METRO': 'http://x/1', 'NBC 4 METRO': 'http://x/2'}
    p.cache_time = None

    async def down(url):
        return None
    p.fetch_m3u_content = down
    await p.refresh_channel_cache()
    report(f"every source failing keeps the last good list ({len(p.channel_list)} channels)",
           len(p.channel_list) == 2 and p.channel_cache.get(1))
    # A failed refresh that itself took over a minute (timeouts across many
    # sources) still waits about a minute before the next try.
    shift = [timedelta(0)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + shift[0]

    async def slow_down(url):
        shift[0] += timedelta(seconds=20)
        return None
    real_dt = m.datetime
    m.datetime = Clock
    try:
        p.fetch_m3u_content = slow_down
        p.cache_time = None
        await p.refresh_channel_cache()
        left = p.cache_expiry - (Clock.now(m.timezone.utc) - p.cache_time).total_seconds()
    finally:
        m.datetime = real_dt
    report(f"a slow failed refresh still waits before the next try ({left:.0f}s left)", left > 30)
    fetched = []

    async def slow(url):
        fetched.append(url)
        await asyncio.sleep(0.02)
        return '#EXTM3U\n#EXTINF:-1 tvg-name="FOX 2 METRO",FOX 2 METRO\nhttp://x/1\n'
    p.fetch_m3u_content = slow
    p.cache_time = None
    await asyncio.gather(p.refresh_channel_cache(), p.refresh_channel_cache())
    report(f"two refreshes at once fetch each source once ({len(fetched)} fetches, {len(p.sources)} sources)",
           len(fetched) == len(p.sources))
    report("and the list is there afterwards", 'FOX 2 METRO' in p.channel_list)
    # A provider answer cut short (40 of 900 channels) does not shrink the lineup at once.
    p.channel_list.clear()
    p.channel_list.update({f'CH {i}': {'name': f'CH {i}'} for i in range(10)})

    async def short(url):
        return '#EXTM3U\n#EXTINF:-1 tvg-name="CH 1",CH 1\nhttp://x/1\n'
    p.fetch_m3u_content = short
    p.cache_time = None
    await p.refresh_channel_cache()
    report(f"a lineup that suddenly shrinks by over half is not taken at once ({len(p.channel_list)} channels)",
           len(p.channel_list) == 10)
    p.cache_time = None
    await p.refresh_channel_cache()
    report(f"...but the same short lineup on the next refresh is taken ({len(p.channel_list)} channels)",
           len(p.channel_list) == 1)
    # A lineup that really did shrink still wobbles by a channel or two.
    p.channel_list.clear()
    p.channel_list.update({f'CH {i}': {'name': f'CH {i}'} for i in range(100)})
    sizes = iter([10, 12])

    async def wobble(url, n=None):
        k = wobble.n
        return '#EXTM3U\n' + ''.join(f'#EXTINF:-1 tvg-name="CH {i}",CH {i}\nhttp://x/{i}\n' for i in range(k))
    for k in sizes:
        wobble.n = k
        p.fetch_m3u_content = wobble
        p.cache_time = None
        await p.refresh_channel_cache()
    report(f"a shorter lineup that moves by a few channels on the next refresh is taken ({len(p.channel_list)} channels)",
           len(p.channel_list) == 12)


async def down_mark_checks(p):
    print("\nDown marks")
    now = m.utcnow()
    p.channel_list.clear()
    p.channel_list.update({'FOX 2 METRO': {}, 'NBC 4 METRO': {}})
    p.provider_down_channels.clear()
    p.provider_down_channels.update({
        'GONE CHANNEL': (now - timedelta(hours=1), now - timedelta(hours=1)),
        'NBC 4 METRO': (now - timedelta(days=8), now - timedelta(hours=1)),
        'FOX 2 METRO': (now - timedelta(hours=2), now - timedelta(hours=1)),
    })
    tested = []

    async def health(name):
        tested.append(name)
        return False
    p.test_channel_health = health
    p._in_portal_backoff = lambda: False
    await p.retest_down_channels()
    report(f"a channel no longer in the lineup loses its mark untested ({sorted(p.provider_down_channels)})",
           'GONE CHANNEL' not in p.provider_down_channels and 'GONE CHANNEL' not in tested)
    report("a mark over a week old is dropped", 'NBC 4 METRO' not in p.provider_down_channels)
    report("a recent mark in the lineup stays and is tested", 'FOX 2 METRO' in p.provider_down_channels and 'FOX 2 METRO' in tested)
    report("a dropped mark is not logged as the channel being back online",
           not any('GONE CHANNEL' in l and 'back online' in l for l in LOG.lines))
    p.provider_down_channels.clear()


async def http_checks(p, c):
    print("\nRequests")
    p.channel_list.clear()
    p.channel_list.update({'FOX 2 METRO': {'name': 'FOX 2 METRO'}})
    fetched = []

    async def count(url):
        fetched.append(url)
        return None
    p.fetch_m3u_content = count
    p.cache_time = m.utcnow()
    r = await c.get('/stream/NOT%20A%20CHANNEL.m3u8', allow_redirects=False)
    report(f"/stream/ for a channel not in the lineup is refused ({r.status}) with no provider fetch ({len(fetched)})",
           r.status == 404 and not fetched)
    r = await c.get('/seg/abc.%C3%A9.ts')
    report(f"a /seg/ link with a non-ASCII signature is refused, not a crash ({r.status})", r.status in (400, 404, 410))
    r, j = await post(c, '/api/reports', {'note': 'x', 'at': '0001-01-01T00:00:00+14:00'})
    report(f"a report time out of range is refused, not a crash ({r.status})", r.status == 400)
    # Behind a trusted reverse proxy that forwards the host it was asked for.
    p._trusted_nets = [ipaddress.ip_network('127.0.0.0/8')]
    hdr = dict(H, Origin='https://tv.example.org', **{'X-Forwarded-Host': 'tv.example.org'})
    r, j = await post(c, '/api/auth/state', headers=hdr)
    r, j = await post(c, '/api/settings', {'changes': {}}, headers=hdr)
    report(f"a POST through a trusted proxy that forwards its host is not refused as cross-site ({r.status} {j.get('error', '')})",
           'Cross-site' not in str(j.get('error', '')))
    p._trusted_nets = []
    r, j = await post(c, '/api/settings', {'changes': {}}, headers=hdr)
    report(f"...but the same forwarded host from an untrusted peer is ({r.status})", 'Cross-site' in str(j.get('error', '')))
    bad = dict(H, Origin='https://evil.example')
    r, j = await post(c, '/api/settings', {'changes': {}}, headers=bad)
    report("a POST from another site is still refused", r.status == 403)


async def password_lock_checks(c):
    print("\nPassword checks while signed in")
    for _ in range(m.LoginThrottle.LIMIT):
        await post(c, '/api/auth/password', {'password': 'wrong guess', 'new_password': 'another long password 1'})
    r, j = await post(c, '/api/auth/password', {'password': PW, 'new_password': 'another long password 1'})
    report(f"after {m.LoginThrottle.LIMIT} wrong guesses the right password is locked out too ({r.status})", r.status == 429)


def key_warned_checks(p):
    print("\nPlaylist key warnings")
    old = time.time() - 3600
    p._key_warned.clear()
    p._key_warned.update({f'10.0.{i // 250}.{i % 250}': old for i in range(5000)})
    p._warn_bad_key(make_mocked_request('GET', '/playlist.m3u'))
    report(f"old entries are pruned ({len(p._key_warned)} left)", len(p._key_warned) < 100)


async def email_test_checks(p):
    print("\nEmail test with sign-in off")
    sent = []

    async def send(to, subject, text):
        sent.append(text)
        return None

    async def body(request):
        return {'to': 'avery@example.com'}
    p.mail_enabled, p.mail_smtp_host, p.mail_username = True, 'smtp.example.com', 'avery@example.com'
    p.send_mail = send
    p._json_body = body
    req = make_mocked_request('POST', '/api/email/test')
    req['user'] = None
    try:
        r = await p.handle_email_test(req)
        report(f"the test email goes out when nobody is signed in ({r.status})", r.status == 200 and sent)
    except Exception as e:
        report(f"the test email goes out when nobody is signed in ({type(e).__name__})", False)


async def shutdown_checks(p):
    print("\nShutdown")
    path = os.path.join(TMP, 'provider_codes.json')
    p.code_stats.path = path
    p.code_stats.codes = {'502': {'count': 1}}
    p.code_stats.dirty = True
    p.code_stats.last_save = time.time()
    app = {'periodic_task': asyncio.create_task(asyncio.sleep(0))}
    await asyncio.sleep(0)
    await p.cleanup_background_tasks(app)
    report("provider code history is written at shutdown", os.path.exists(path))
    app = {'periodic_task': asyncio.create_task(asyncio.sleep(3600))}

    async def died():
        raise RuntimeError('a step failed')
    app = {'periodic_task': asyncio.create_task(died())}
    await asyncio.sleep(0)
    try:
        await p.cleanup_background_tasks(app)
        report("shutdown copes with a background task that ended in an error", True)
    except Exception as e:
        report(f"shutdown copes with a background task that ended in an error ({type(e).__name__})", False)


async def main():
    code_stats_checks()
    p = make_proxy()
    await loop_checks(p)
    p = make_proxy()
    await cache_checks(p)
    await down_mark_checks(p)
    key_warned_checks(p)
    await email_test_checks(p)
    await shutdown_checks(p)
    p = make_proxy()
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    try:
        setup = open(m.AuthMixin.SETUP_FILE).read().strip()
        await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
        await post(c, '/api/auth/onboard/done')
        await http_checks(p, c)
        await password_lock_checks(c)
    finally:
        await c.close()
    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
