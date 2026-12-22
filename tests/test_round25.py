"""
1.1.1: what the December 2026 review found. Streams without a media server to
ask, one account per channel, sign-in, the export's privacy, and shutdown.

Run from this folder:  python test_round25.py
"""
import asyncio, configparser, contextlib, io, json, os, re, sys, tempfile, time
from datetime import timedelta
sys.argv = ['t']
import importlib
from tempclean import remove_at_exit
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r25test'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
import test_serve

HERE = os.path.dirname(os.path.abspath(__file__))
HTML = open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8').read()
H = {'X-Requested-With': 'm3u-dashboard', 'Content-Type': 'application/json'}
PW, PW2 = 'correct horse battery', 'another long password'
CH = 'BIG TEN NETWORK HD'
GOOD = '#EXTM3U\n#EXT-X-TARGETDURATION:8\n#EXT-X-MEDIA-SEQUENCE:5\n#EXTINF:8,\nhttp://203.0.113.80/hlsr/t/5.ts\n'
results = []


def report(label, ok, extra=''):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}" + (f"   {extra}" if extra and not ok else ''))
    results.append(bool(ok))
    return bool(ok)


async def check(label, fn):
    """One check; an exception is a failure, not the end of the run."""
    try:
        r = fn()
        if asyncio.iscoroutine(r):
            r = await asyncio.wait_for(r, 25)
        ok, extra = r if isinstance(r, tuple) else (r, '')
    except Exception as e:
        ok, extra = False, f'{type(e).__name__}: {e}'
    report(label, ok, extra)


def proxy(accounts=12):
    p = test_serve.make_proxy()
    p.__dict__.pop('_emby_judges', None)        # the real rule here
    del p.sources[accounts:]
    p.channel_list.update({c: {} for c in (CH, 'A', 'B', 'C')})
    return p


class Req:
    def __init__(self):
        self.headers, self.query, self.match_info = {}, {}, {}
        self.remote, self.host, self.scheme, self.path = '127.0.0.1', '127.0.0.1:8080', 'http', '/'

    def get(self, k, d=None):
        return d


def playing(p, name, src, age=0):
    """A channel playing on an account, as handle_hls_playlist leaves it."""
    key = f'127.0.0.1:{name}'
    sv = m.ChannelServe(name)
    sv.stream_key, sv.source = key, src
    p.channel_serves[name] = sv
    st = src.add_stream(key, name, '127.0.0.1')
    st.start_time = m.utcnow() - timedelta(seconds=age)
    st.touch(reset_missing=False)
    p.active_streams[key] = st
    return sv


# --- streaming ---------------------------------------------------------------
async def streaming():
    print("\nTest 1: a stream is not ended because Emby can't be asked")

    async def survives(setup):
        p = proxy()
        setup(p)
        playing(p, CH, p.sources[0], age=600)
        await p.cleanup_stale_streams()
        return f'127.0.0.1:{CH}' in p.active_streams

    def nokey(p):
        p.emby_api_key = ''

    def never(p):
        p.emby_sessions_time = None

    def silent(p):
        p.emby_sessions_time = m.utcnow() - timedelta(minutes=5)
        p._emby_since = m.utcnow() - timedelta(hours=1)

    def back(p):
        p.emby_sessions_time = m.utcnow()
        p._emby_since = m.utcnow() - timedelta(seconds=5)

    def well(p):
        p.emby_sessions_time = m.utcnow()
        p._emby_since = m.utcnow() - timedelta(hours=1)
    await check("no media server set up", lambda: survives(nokey))
    await check("a key that never worked", lambda: survives(never))
    await check("Emby stopped answering 5 minutes ago", lambda: survives(silent))
    await check("Emby only just came back", lambda: survives(back))

    async def cleaned():
        return not await survives(well)
    await check("still cleaned up when Emby answers and does not list it", cleaned)

    print("\nTest 2: one account, one channel")

    async def two_failovers():
        p = proxy(3)
        a, b = playing(p, 'A', p.sources[0]), playing(p, 'B', p.sources[1])

        async def resolve(ch, src, serve=None):
            await asyncio.sleep(0.02)
            return f'http://203.0.113.80/live/{src.priority}.m3u8?token=x'

        async def fetch(edge, source=None, channel=None):
            await asyncio.sleep(0.02)
            return 200, GOOD
        p._resolve_edge_url, p._fetch_playlist = resolve, fetch
        await asyncio.gather(p._failover_probe(a), p._failover_probe(b))
        held = {s.priority: sorted(st.channel_name for st in s.active_streams.values()) for s in p.sources}
        return all(len(v) <= 1 for v in held.values()) and all(
            getattr(s, 'reserved_by', None) is None for s in p.sources), held
    await check("two channels failing over at once never share the spare", two_failovers)

    async def asked(busy, n):
        p = proxy(3)
        for i in range(busy):
            playing(p, 'ABC'[i], p.sources[i])
        got = []

        async def fresh(ch, src):
            got.append(src.priority)
            return None
        p.fetch_fresh_channel_url = fresh
        out = [await p.test_channel_health(CH) for _ in range(n)]
        return got, out

    async def busy_two():
        got, _ = await asked(2, 3)
        return got == [3, 3, 3], got
    await check("a check on a down channel only asks accounts that are free", busy_two)

    async def busy_all():
        got, out = await asked(3, 1)
        return got == [] and out == [None], (got, out)
    await check("and asks nobody, and says nothing, when none is", busy_all)

    print("\nTest 3: a second request while the channel starts")

    async def starting():
        p = proxy()
        m.FailoverTuning.lock_wait_seconds = 0.05
        playing(p, CH, p.sources[0])

        async def body(serve):
            await asyncio.sleep(0.4)
            serve.record_good(GOOD)
            return GOOD
        p._get_playlist_body = body
        one = asyncio.create_task(p._serve_channel_playlist(CH, Req(), f'127.0.0.1:{CH}'))
        await asyncio.sleep(0.05)
        two = await p._serve_channel_playlist(CH, Req(), f'127.0.0.1:{CH}')
        one = await one
        return one.text == GOOD and two.text == GOOD and not p.serve_failures, (one.text[:60], two.text[:60])
    await check("both get the channel, and no failure is counted", starting)

    async def held():
        p = proxy()
        m.FailoverTuning.lock_wait_seconds = 0.05
        sv = playing(p, CH, p.sources[0])
        sv.record_good(GOOD)
        since = sv.refusal_hold_since = m.utcnow() - timedelta(seconds=30)
        async with sv.lock:
            r = await p._serve_channel_playlist(CH, Req(), f'127.0.0.1:{CH}')
        return r.text == GOOD and sv.refusal_hold_since == since
    await check("a reload that only passed on the old playlist does not end a hold", held)

    print("\nTest 4: playlists")

    async def cached():
        p = proxy()
        p.channel_cache[1] = {CH: 'http://203.0.113.80/live/u/p/1.m3u8'}

        async def down(url):
            return None
        p.fetch_m3u_content = down
        return await p.fetch_fresh_channel_url(CH, p.sources[0]) == 'http://203.0.113.80/live/u/p/1.m3u8'
    await check("a list that can't be read falls back to the last good link", cached)

    async def latin():
        path = os.path.join(TMP, 'latin.m3u')
        with open(path, 'wb') as f:
            f.write('#EXTM3U\n#EXTINF:-1 tvg-name="CAF\u00c9",x\nhttp://203.0.113.80/1\n'.encode('latin-1'))
        p = proxy()
        return len(p.parse_m3u_channels(await p.fetch_m3u_content(path) or '')) == 1
    await check("one odd character does not drop the whole list", latin)

    def nosources():
        path = os.path.join(TMP, 'none.ini')
        with open(path, 'w') as f:
            f.write('[server]\nport = 8080\n')
        return m.M3UHLSRedirectProxy(path).sources == []
    await check("a config.ini without [sources] starts", nosources)

    def badnumber():
        c = configparser.ConfigParser()
        c.read_string('[failover]\nplaylist_timeout = 6.5\nserve_down_after = 4\n')
        was = m.FailoverTuning.playlist_timeout, m.FailoverTuning.serve_down_after
        try:
            m.FailoverTuning.load(c)
            return m.FailoverTuning.playlist_timeout == was[0] and m.FailoverTuning.serve_down_after == 4
        finally:
            m.FailoverTuning.playlist_timeout, m.FailoverTuning.serve_down_after = was
    await check("a [failover] value that is not a whole number keeps the default", badnumber)


# --- sign-in -----------------------------------------------------------------
def wipe():
    for f in os.listdir(TMP):
        if f.startswith(('auth.json', 'setup_code', 'password_reset')):
            os.remove(os.path.join(TMP, f))


async def client_for(p):
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    return c


async def post(c, path, body=None, cookie=None):
    h = dict(H)
    c.session.cookie_jar.clear()
    if cookie is not None:
        h['Cookie'] = cookie
    r = await c.post(path, data=json.dumps(body or {}), headers=h)
    try:
        j = await r.json()
    except Exception:
        j = {}
    ck = r.headers.get('Set-Cookie', '').split(';')[0]
    c.session.cookie_jar.clear()
    return r.status, j, ck


async def signed_in():
    """A new install with the admin 'avery' signed in: (proxy, client, cookie)."""
    wipe()
    p = proxy()
    c = await client_for(p)
    code = open(m.AuthMixin.SETUP_FILE).read().strip()
    st, _, ck = await post(c, '/api/auth/setup', {'code': code, 'name': 'avery', 'password': PW})
    assert st == 200, st
    await post(c, '/api/auth/onboard/done', cookie=ck)
    return p, c, ck


async def two_step_on(c, ck):
    _, j, _ = await post(c, '/api/auth/2fa/start', {'password': PW}, cookie=ck)
    st, _, _ = await post(c, '/api/auth/2fa/confirm',
                          {'code': m.totp_code(j['secret'], int(time.time()) // 30)}, cookie=ck)
    assert st == 200, st


async def reset_code(c):
    await post(c, '/api/auth/forgot', {'name': 'avery'})
    return re.search(r"'avery': (\S+)", open(m.AuthMixin.RESET_FILE).read()).group(1)


async def sign_in():
    print("\nTest 5: a damaged accounts file")
    path = m.AuthMixin.AUTH_FILE

    async def from_copy():
        p, c, ck = await signed_in()
        await c.close()
        with open(path, 'w') as f:
            f.write('{"version": 1, "users": [{"na')
        p2 = proxy()
        c2 = await client_for(p2)
        st, _, _ = await post(c2, '/api/auth/login', {'name': 'avery', 'password': PW})
        await c2.close()
        kept = [f for f in os.listdir(TMP) if f.startswith('auth.json.damaged-')]
        return st == 200 and len(kept) == 1 and json.load(open(path))['users'][0]['name'] == 'avery', (st, kept)
    await check("the last good copy is used, and the damaged file kept", from_copy)

    async def no_copy():
        p, c, ck = await signed_in()
        await c.close()
        if os.path.exists(path + '.bak'):
            os.remove(path + '.bak')
        open(path, 'w').close()
        p2 = proxy()
        c2 = await client_for(p2)
        p2.auth.stream_key()
        s = await (await c2.get('/api/auth/state')).json()
        st, j, _ = await post(c2, '/api/auth/setup', {'code': 'x', 'name': 'mallory', 'password': PW})
        await c2.close()
        with contextlib.redirect_stdout(io.StringIO()):
            cli = m.reset_login_cli('avery', path)
        size = os.path.getsize(path)
        return (not s['setup_needed'] and st == 503 and size == 0 and cli == 3
                and not os.path.exists(m.AuthMixin.SETUP_FILE)), (s['setup_needed'], st, size, cli)
    await check("with no copy, setup stays shut and nothing is written over it", no_copy)

    print("\nTest 6: passwords and codes")

    async def old_code():
        p, c, ck = await signed_in()
        code = await reset_code(c)
        a, _, _ = await post(c, '/api/auth/password', {'password': PW, 'new_password': PW2}, cookie=ck)
        b, _, _ = await post(c, '/api/auth/forgot/confirm', {'name': 'avery', 'code': code})
        await c.close()
        return a == 200 and b == 401 and not os.path.exists(m.AuthMixin.RESET_FILE), (a, b)
    await check("a reset code asked for earlier stops working when the password changes", old_code)

    async def racing():
        p, c, ck = await signed_in()
        real = p._check_password

        async def slow(password, stored):
            ok = await real(password, stored)
            await asyncio.sleep(0.8)
            return ok
        p._check_password = slow
        login = asyncio.create_task(post(c, '/api/auth/login', {'name': 'avery', 'password': PW}))
        await asyncio.sleep(0.4)
        p.auth.user('avery')['pw'] = m.hash_password(PW2)
        st, _, _ = await login
        await c.close()
        return st == 401, st
    await check("a sign-in under way when the password changes is refused", racing)

    async def code_guess():
        p, c, ck = await signed_in()
        await two_step_on(c, ck)
        got = [(await post(c, '/api/auth/2fa/disable', {'password': PW, 'code': '000000'}, cookie=ck))[0]
               for _ in range(8)]
        await c.close()
        return 429 in got, got
    await check("wrong two-step codes are counted when turning two-step off", code_guess)

    async def others_out():
        p, c, ck = await signed_in()
        _, _, ck2 = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW})
        await two_step_on(c, ck)
        other = await c.get('/api/settings', headers={'Cookie': ck2})
        mine = await c.get('/api/settings', headers={'Cookie': ck})
        await c.close()
        return other.status == 401 and mine.status == 200, (other.status, mine.status)
    await check("turning two-step on signs out everywhere else", others_out)

    async def slow_reset():
        p, c, ck = await signed_in()
        code = await reset_code(c)
        _, _, ck = await post(c, '/api/auth/forgot/confirm', {'name': 'avery', 'code': code})
        for s in p.auth.data['sessions'].values():
            s['created'] -= 700
        st, j, _ = await post(c, '/api/auth/password', {'new_password': PW2}, cookie=ck)
        await c.close()
        return st == 200, (st, j)
    await check("after a reset there is no 10-minute limit to choose a password", slow_reset)

    async def emby_asks():
        p, c, ck = await signed_in()
        p.sec_confirm_admin = 1
        st, j, _ = await post(c, '/api/settings', {'changes': {'emby.url': 'http://192.0.2.9:8096'}}, cookie=ck)
        await c.close()
        return st == 403 and bool(j.get('confirm_needed')), (st, j)
    await check("Ask again covers the media server's address, which its key is sent to", emby_asks)

    print("\nTest 7: addresses and setup")

    async def two_lines():
        p, c, _ = await signed_in()
        p._trusted_nets = m.parse_cidrs('127.0.0.1')
        got = []
        for i in range(8):
            h = list(H.items()) + [('X-Forwarded-For', f'198.51.100.{i}'), ('X-Forwarded-For', '203.0.113.7')]
            r = await c.post('/api/auth/login', data=json.dumps({'name': f'nobody{i}', 'password': 'x'}), headers=h)
            got.append(r.status)
        await c.close()
        return 429 in got, got
    await check("a made-up X-Forwarded-For line does not get around the lockout", two_lines)

    def zone():
        p = proxy()
        p._trusted_nets = m.parse_cidrs('127.0.0.1')
        r = Req()
        r.headers = {'X-Forwarded-For': '2001:db8::1%written by a stranger'}
        p.get_client_ip = lambda q: '127.0.0.1'
        return p._client_ip(r) == '2001:db8::1', p._client_ip(r)
    await check("nor does it put its own text in the log", zone)

    async def stalled():
        wipe()
        p = proxy()
        c = await client_for(p)
        rd, wr = await asyncio.open_connection('127.0.0.1', c.port)
        wr.write(b'POST /api/auth/setup HTTP/1.1\r\nHost: x\r\nX-Requested-With: m3u-dashboard\r\n'
                 b'Content-Type: application/json\r\nContent-Length: 50\r\n\r\n{')
        await wr.drain()
        await asyncio.sleep(0.3)
        code = open(m.AuthMixin.SETUP_FILE).read().strip()
        try:
            st, _, _ = await asyncio.wait_for(
                post(c, '/api/auth/setup', {'code': code, 'name': 'avery', 'password': PW}), 5)
        except asyncio.TimeoutError:
            st = 'stuck'
        wr.close()
        await c.close()
        return st == 200, st
    await check("a stalled request does not hold up first-time setup", stalled)


# --- the export --------------------------------------------------------------
async def export():
    print("\nTest 8: what the export hides")
    red = m.Redactor()
    red.add_secret('P@ssword/1', '<account-1-pass>')
    red.add_secret('BobSmith99', '<account-1-user>')
    gone = {
        'an address that ends a sentence': ('Access denied for 8.8.4.4. Contact your seller', '8.8.4.4'),
        'an address after "server"': ('Could not connect to server 8.8.4.4', '8.8.4.4'),
        'an address after an app name': ('reported by app Roku SG from 8.8.4.4', '8.8.4.4'),
        'IPv6 with a port': ('connect to host 2607:fb90:1:2:3:4:5:6:443 failed', '2607:fb90'),
        'a host with an unusual ending': ('the edge (edge7.example-tv.sbs) refused', 'example-tv'),
        'a host with an ending nobody listed': ('the edge (a.example-tv.zzyzx) refused', 'example-tv'),
        'a server called emby.something': ('GET from emby.smithfamily.com', 'smithfamily'),
        'a URL written as JSON': (r'{"u":"http:\/\/x.example.com\/live\/bobby\/pass77\/1.ts"}', 'pass77'),
        'an IPv6 URL': ('http://[2607:fb90::1]:8080/live/bobby/pass77/5.ts', 'pass77'),
        'an encoded URL': ('next=http%3A%2F%2Fx.example.com%2Flive%2Fbobby%2Fpass77', 'pass77'),
        'an srt:// address': ('srt://x.example.com/live/bobby/pass77', 'pass77'),
        'a bare token': ('http://x.example.com/a.m3u8?Zm9vYmFyU2VjcmV0', 'Zm9v'),
        'an encoded email address': ('user=bobby%40gmail.com', 'bobby'),
        'an encoded password': ('p=P%40ssword%2F1', 'ssword'),
        'a login in lower case': ('"bobsmith99"', 'bobsmith'),
    }
    for what, (line, secret) in gone.items():
        out = red.text(line)
        report(what, secret not in out and red.verify(out) == ([], []), out)
    kept = {
        'versions': 'Emby Server version: 4.9.1.80, app Roku SG 4.1.80 on Unix 6.6.68.0',
        'code names': 'at System.Net.Http.HttpClient, Emby.Server.Implementations',
        'clock times': 'clock 12:30:45 on 192.168.1.10:8096',
        'file names': 'config.sample.ini and m3u_stream_manager.py',
        'settings': 'security.require_2fa = 0',
    }
    for what, line in kept.items():
        report(f"{what} stay readable", red.text(line) == line, red.text(line))

    def everyday():
        r = m.Redactor()
        for kind, name in (('server', 'Emby'), ('device', 'ffmpeg'), ('device', 'Private')):
            r.add_word(kind, name)
        r.add_named('host', 'emby')
        line = 'Media server (Emby 4.9), 2 ffmpeg logs. Private values are replaced.'
        return r.text(line) == line and r.verify(line) == ([], []), r.text(line)
    await check("a server named Emby does not garble or stop the export", everyday)

    def paths():
        r = m.Redactor()
        m.M3UHLSRedirectProxy._register_stream_url(r, 1, 'http://203.0.113.80/media/hls/master.m3u8')
        return 'media' not in r.secrets and 'hls' not in r.secrets, r.secrets
    await check("a plain path is not taken for a login", paths)

    def removed():
        out = m._scrub_proxy_names("2026-12-20 10:00:00,1 - INFO - [AUTH] 'avery' removed 'grandma_jones'", m.Redactor())
        return 'grandma' not in out and 'avery' not in out, out
    await check("people since removed are not named", removed)

    def media():
        fn = getattr(m, '_scrub_media', lambda s: s)
        a = fn("Error probing /mnt/user/Home Videos/Grandma's 80th/party.mkv: bad")
        b = fn('    title           : Grandma 80th birthday')
        c = fn('Opening /config/transcoding-temp/AB12_3.ts')
        return 'randma' not in a + b and a.endswith('.mkv: bad') and c.endswith('AB12_3.ts'), (a, b, c)
    await check("library files and titles are not named", media)

    def codes():
        out = json.dumps(m.M3UHLSRedirectProxy._codes_for_export(
            {'codes': {'body:bobsmith hunter#': {'sample': 'x ' * 58 + 'secretpiece', 'status': 200}, '407': {}}}))
        return 'bobsmith' not in out and 'secretpiece' not in out and '"407"' in out, out
    await check("pages in the provider history are numbered, not quoted", codes)

    def quick():
        t = time.time()
        m.Redactor().text('a.' * 2000 + '!')
        m.ProviderCodeStats._body_key('<' * 40000)
        return time.time() - t < 1, f'{time.time() - t:.1f}s'
    await check("crafted text does not stall it", quick)

    print("\nTest 9: provider pages")

    def phrases():
        was = m.ProviderResponses.provider_error_text
        try:
            m.ProviderResponses.provider_error_text = ('empty response', 'Failed to connect')
            got = [m.ProviderResponses.classify_body(b)
                   for b in ('', '<h1>Failed <b>to</b>\n connect</h1>', 'No such user')]
            return got == ['provider_error', 'provider_error', 'refused'], got
        finally:
            m.ProviderResponses.provider_error_text = was
    await check("a suggested phrase matches the page it came from", phrases)

    def growth():
        s = m.ProviderCodeStats(None)
        for i in range(400):
            s.record_fail(200, 'a1', f'<p>Request a1{os.urandom(8).hex()} failed</p>', now=1e9 + i * 20)
        one = len(s.codes)
        for i in range(400):
            s.record_fail(200, 'a1', 'page ' + chr(97 + i % 26) * (1 + i // 26) + ' down', now=1e9 + 9000 + i * 20)
        s.evaluate(1e9 + 20000)
        many = len(s.codes)
        s.evaluate(1e9 + 90 * 86400)
        return one == 1 and many <= 200 and not s.codes, (one, many, len(s.codes))
    await check("the history does not grow without end", growth)

    def missing():
        path = os.path.join(TMP, 'codes.json')
        with open(path, 'w') as f:
            json.dump({'codes': {'407': {'status': 407, 'count': 3}}}, f)
        return len(m.ProviderCodeStats(path).summary()) == 1
    await check("an entry missing its counters is read", missing)

    def apostrophe():
        ev = m.ProblemScan.classify("2026-12-20 10:00:00,1 - WARNING - [HOLD] 'Women's Sports HD' refused on every account tried")
        return ev['channel'] == "Women's Sports HD", ev
    await check("a channel name with an apostrophe is whole", apostrophe)

    def split_header():
        # A video header whose second timestamp falls in the next packet.
        head = b'\x00\x00\x01\xe0\x00\x00\x80\xc0\x0a' + bytes([0x31, 0, 1, 0, 1])
        pkt = b'\x47\x41\x00\x30' + bytes([183 - len(head)]) + b'\x00' * (183 - len(head)) + head
        assert len(pkt) == 188
        nxt = b'\x47\x01\x01\x11' + b'\xaa' * 184
        return m.TsTime.shift(pkt + nxt, 90000)[188:] == nxt
    await check("shifting the clock never touches the next packet", split_header)


# --- dashboard, shutdown, workflow --------------------------------------------
async def rest():
    print("\nTest 10: what the page is sent")
    offset = re.compile(r'T\d\d:\d\d:\d\d[+-]\d\d:\d\d$')

    async def times():
        p, c, ck = await signed_in()
        _, j, _ = await post(c, '/api/reports', {'minutes_ago': 5, 'note': 'froze'}, cookie=ck)
        t = j['report']['time']
        a, j2, _ = await post(c, '/api/reports/remove', {'time': t, 'note': 'froze'}, cookie=ck)
        gone = all(r['time'] != t for r in j2['reports'])
        await c.close()
        return bool(offset.search(t)) and a == 200 and gone, (t, a, gone)
    await check("times carry the server's offset, and still name a mark", times)

    async def nonsense():
        p, c, ck = await signed_in()
        got = [(await post(c, path, body, cookie=ck))[0] for path, body in (
            ('/api/reports', {'at': 5}), ('/api/reports', {'minutes_ago': float('inf')}),
            ('/api/support/build', {'center': '0001-01-01T00:00'}))]
        await c.close()
        return got == [400, 400, 400], got
    await check("a nonsense time is refused, not an error", nonsense)

    async def outage():
        p = proxy()
        p.outage_since = m.utcnow()
        v = p._viewer_status(json.loads((await p.handle_status(None)).text))
        return v['provider_outage']['active'] is True and set(v['provider_outage']) == {'active', 'checking', 'since_epoch'}
    await check("viewers are told about a provider outage", outage)

    async def packed():
        p, c, ck = await signed_in()
        r = await c.get('/', headers={'Accept-Encoding': 'gzip'})
        plain = await c.get('/', headers={'Accept-Encoding': 'identity'})
        a, b = await r.text(), await plain.text()
        await c.close()
        size = int(r.headers.get('Content-Length', 10 ** 9))
        return (r.headers.get('Content-Encoding') == 'gzip' and size < 250_000 and a == b
                and plain.headers.get('Content-Encoding') is None), (dict(r.headers), size)
    await check("the page is compressed when the browser takes it", packed)

    print("\nTest 11: the page itself")
    policy = HTML[HTML.index('async function setTwoStepPolicy'):HTML.index('async function userUpdate')]
    report("a refused change in People keeps its reason on screen",
           HTML.count('if (!ok) redrawRefused();') == 3 and policy.count('return redrawRefused(') == 2)
    report("the two-step rule never shows a choice that was refused", 'select[id]:not([data-twostep-policy])' in HTML)
    report("Find it in the log redraws after a failed read", "el('ts-sg-list').innerHTML" not in HTML)
    report("settings typed during a save are kept", 'settingsState.edits[key] === sent[key]' in HTML)
    report("signing out says when it failed", HTML.count('if (!await signedOut())') == 2)
    report("a test keeps being asked for after one failed read", 'setTimeout(loadChannelTest, 3000)' in HTML)
    report("typed passwords and keys leave the page",
           all(s in HTML for s in ("el('auth-card-body').replaceChildren()", "el('acct-body').replaceChildren()")))
    report("log times say when the server's zone differs", 'function serverClock(iso)' in HTML)

    print("\nTest 12: stopping, and the workflow")

    async def ends():
        p = proxy()
        began = asyncio.Event()

        async def work():
            began.set()
            await asyncio.sleep(60)
        t = p._spawn(work())
        await began.wait()
        await p.stop_background()
        await asyncio.sleep(0)
        return t.cancelled() and not p._background
    await check("background work is ended before the loop closes", ends)
    with open(m.__file__, encoding='utf-8') as f:
        src = f.read()
    report("downloads under way don't use up the time Docker gives", 'shutdown_timeout=4' in src)
    with open(os.path.join(HERE, 'release.yml'), encoding='utf-8') as f:
        yml = f.read()
    report("every job has a time limit",
           yml.count('timeout-minutes:') == len(re.findall(r'^    runs-on:', yml, re.M)))
    report("a suite that hangs is stopped and says where", 'timeout -s ABRT' in yml and '-X faulthandler' in yml)


async def main():
    await streaming()
    await sign_in()
    await export()
    await rest()
    print(f"\n{sum(results)}/{len(results)} passed")

asyncio.run(main())
sys.exit(0 if all(results) else 1)
