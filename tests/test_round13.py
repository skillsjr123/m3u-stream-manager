"""
Round 13: End Now on a paused stream, and account expiry.

Run from this folder:  python test_round13.py
"""
import asyncio, base64, json, os, sys, time, logging
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession

CH = 'BIG TEN NETWORK HD'
_real_sleep = asyncio.sleep
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'


class T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class R:
    def __init__(self, e):
        self.match_info = {'channel': e}; self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'; self.transport = T()


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


# ---------------------------------------------------------------- fake Emby
class JResp:
    def __init__(self, status, data=None):
        self.status = status; self._data = data
    async def json(self, **k): return self._data
    async def text(self): return json.dumps(self._data) if self._data is not None else ''
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


class FakeEmby:
    def __init__(self):
        self.sessions = []
        self.calls = []          # (method, path)
        self.fail = False

    def session(self, paused=True, sid='S1', dev='DEV1', live='LS1'):
        return {'Id': sid, 'DeviceId': dev, 'DeviceName': 'Living room TV', 'UserName': 'viewer1',
                'Client': 'Emby for Roku', 'RemoteEndPoint': '192.168.1.20',
                'NowPlayingItem': {'Type': 'TvChannel', 'Name': CH, 'ChannelName': CH},
                'PlayState': {'IsPaused': paused, 'PlayMethod': 'Transcode', 'LiveStreamId': live},
                'PlaySessionId': 'PS1'}


class FakeEmbySession:
    def __init__(self, emby): self.e = emby
    def _call(self, method, url):
        path = url.split('/emby', 1)[1] if '/emby' in url else url
        self.e.calls.append((method, path))
        if self.e.fail:
            return JResp(500, None)
        if method == 'GET' and path.startswith('/Sessions'):
            return JResp(200, self.e.sessions)
        return JResp(204, None)
    def get(self, url, **k): return self._call('GET', url)
    def post(self, url, **k): return self._call('POST', url)
    def delete(self, url, **k): return self._call('DELETE', url)
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


async def tuned():
    """A proxy with one channel tuned through it, holding an account."""
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
    m.FailoverTuning.kill_emby_transcode = True
    return p


def held(p):
    return sum(len(s.active_streams) for s in p.sources)


async def end_now_checks(ok):
    print("\nTest 1: a playing channel is not ended")
    p = await tuned(); emby = FakeEmby(); emby.sessions = [emby.session(paused=False)]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.poll_emby_sessions()
        r = await p.end_paused_channel(CH, 'viewer1')
    ok.append(report("refused", r.get('ok') is False and r.get('error')))
    ok.append(report("stream still tracked", any(s.channel_name == CH for s in p.active_streams.values())))
    ok.append(report("account still held", held(p) == 1))
    ok.append(report("nothing sent to Emby but the session list",
                     all(c[0] == 'GET' for c in emby.calls)))

    print("\nTest 2: a paused channel is ended")
    p = await tuned(); emby = FakeEmby(); emby.sessions = [emby.session(paused=True)]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.poll_emby_sessions()
        r = await p.end_paused_channel(CH, 'viewer1')
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("stream gone", not any(s.channel_name == CH for s in p.active_streams.values())))
    ok.append(report("serve gone", CH not in p.channel_serves))
    ok.append(report("account freed", held(p) == 0))
    ok.append(report("Emby told to stop that session", ('POST', '/Sessions/S1/Playing/Stop') in emby.calls))
    ok.append(report("Emby's encoding ended", any(c[0] == 'DELETE' and c[1].startswith('/Videos/ActiveEncodings')
                                                  for c in emby.calls)))
    ok.append(report("Emby's live stream closed", any(c[0] == 'POST' and c[1].startswith('/LiveStreams/Close')
                                                     and 'LS1' in c[1] for c in emby.calls)))

    print("\nTest 3: the next poll does not bring it back while it stays paused")
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.poll_emby_sessions(); await p.poll_emby_sessions()
    ok.append(report("not rediscovered", not any(s.channel_name == CH for s in p.active_streams.values())))

    print("\nTest 4: a resume brings it back")
    emby.sessions = [emby.session(paused=False)]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.poll_emby_sessions()
    ok.append(report("shown again once playing", any(s.channel_name == CH for s in p.active_streams.values())))
    ok.append(report("forgotten", CH not in p.ended_channels))

    print("\nTest 4b: a reload straight after End now is turned away, not re-tuned")
    p = await tuned(); emby = FakeEmby(); emby.sessions = [emby.session(paused=True)]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.poll_emby_sessions()
        await p.end_paused_channel(CH, 'viewer1')
    prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        r = await p.handle_hls_playlist(R(ENC))
    ok.append(report("refused", getattr(r, 'status', 200) == 404 and held(p) == 0 and CH not in p.channel_serves))
    ok.append(report("no provider request made", prov.fetch_calls == 0 and prov.resolve_calls == 0))

    print("\nTest 5: a new playlist request after that clears the end")
    p.ended_channels[CH] = m.utcnow() - m.timedelta(seconds=30)
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
    ok.append(report("tuned again normally", CH in p.channel_serves and held(p) == 1))
    ok.append(report("end forgotten", CH not in p.ended_channels))

    print("\nTest 6: a released channel (account already handed back) can be ended")
    p = await tuned(); emby = FakeEmby(); emby.sessions = [emby.session(paused=True)]
    serve = p.channel_serves[CH]
    serve.last_request = m.utcnow() - m.timedelta(minutes=m.FailoverTuning.idle_release_minutes + 1)
    p._release_idle_serves()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_channel(CH, 'viewer1')
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("gone", not any(s.channel_name == CH for s in p.active_streams.values())))

    print("\nTest 7: Emby failing does not stop the end here")
    p = await tuned(); emby = FakeEmby(); emby.sessions = [emby.session(paused=True)]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.poll_emby_sessions()
        emby.fail = True
        r = await p.end_paused_channel(CH, 'viewer1')
    ok.append(report("still ended here", r.get('ok') is True and held(p) == 0
                     and not any(s.channel_name == CH for s in p.active_streams.values())))

    print("\nTest 8: an unknown channel is refused")
    r = await p.end_paused_channel('NOPE', 'viewer1')
    ok.append(report("refused", r.get('ok') is False))

    print("\nTest 9: the route is admin only")
    ok.append(report("viewers are not allowed to POST it",
                     ('POST', '/api/streams/end') not in m.M3UHLSRedirectProxy.VIEWER_ALLOWED))


# ---------------------------------------------------------------- expiry
class PResp(JResp):
    pass


class FakePanel:
    def __init__(self, info):
        self.info = info; self.urls = []
    def get(self, url, **k):
        self.urls.append(url)
        user = url.split('username=')[1].split('&')[0]
        v = self.info.get(user)
        if isinstance(v, int):
            return PResp(v, None)
        return PResp(200, v)
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


def expiry_proxy():
    p = make_proxy()
    for i, s in enumerate(p.sources[:3], 1):
        s.url = f"http://panel.example:8080/get.php?username=user{i}&password=Secr3tPw{i}&type=m3u_plus"
    for s in p.sources[3:]:
        s.url = f"/tmp/fake_src{s.priority}.m3u"
    return p


async def expiry_checks(ok):
    print("\nTest 10: the account info address comes from the source address")
    u = m.account_info_url("http://panel.example:8080/get.php?username=a%20b&password=p%26w&type=m3u_plus&output=ts")
    ok.append(report("same host, player_api, same credentials",
                     u == "http://panel.example:8080/player_api.php?username=a%20b&password=p%26w"))
    ok.append(report("https kept", (m.account_info_url("https://x.example/get.php?username=u&password=p") or '')
                     .startswith("https://x.example/player_api.php")))
    ok.append(report("a file gives none", m.account_info_url("/data/list.m3u") is None))
    ok.append(report("no credentials gives none", m.account_info_url("http://x.example/list.m3u") is None))

    print("\nTest 11: the provider's answer is stored per account")
    if os.path.exists('account_info.json'):
        os.remove('account_info.json')
    p = expiry_proxy()
    now = int(time.time())
    panel = FakePanel({
        'user1': {'user_info': {'exp_date': str(now + 3 * 86400), 'max_connections': '1', 'status': 'Active'}},
        'user2': {'user_info': {'exp_date': None, 'max_connections': '2', 'status': 'Active'}},
        'user3': 500,
    })
    logs = []
    h = logging.Handler(); h.emit = lambda r: logs.append(r.getMessage())
    m.logger.addHandler(h)
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: panel), \
         patch.object(m.asyncio, 'sleep', lambda *a, **k: _real_sleep(0)):
        await p.check_account_info(force=True)
    m.logger.removeHandler(h)
    a1, a2, a3 = (p.account_info.get(p._acct_id(s)) for s in p.sources[:3])
    ok.append(report("asked once per account with credentials", len(panel.urls) == 3))
    ok.append(report("end date read", a1 and a1['expires_at'] == now + 3 * 86400))
    ok.append(report("connection limit read", a1 and a1['max_connections'] == 1 and a2['max_connections'] == 2))
    ok.append(report("no end date kept as none", a2 and a2['expires_at'] is None and not a2['error']))
    ok.append(report("a failing answer stores an error, no crash", a3 and a3['error']))
    ok.append(report("files are not asked", len(p.account_info) == 3))
    ok.append(report("a warning is logged for the one ending soon",
                     any('[EXPIRY]' in x and 'in 3 days' in x for x in logs)))
    ok.append(report("no password in the log", not any('Secr3tPw' in x for x in logs)))

    print("\nTest 12: /status shows it to admins, not viewers")
    full = await status_json(p, admin=True)
    s1 = full['sources'][0]
    ok.append(report("admin sees the end date and days left",
                     s1.get('expires_at') == now + 3 * 86400 and s1.get('expires_in_days') == 3))
    ok.append(report("and the connection limit", s1.get('max_connections') == 1))
    ok.append(report("no password anywhere in status", 'Secr3tPw' not in json.dumps(full)))
    view = await status_json(p, admin=False)
    ok.append(report("viewers get no account fields", 'sources' not in view))

    print("\nTest 13: kept across a restart")
    q = expiry_proxy()
    ok.append(report("read back from the data folder",
                     q.account_info.get(q._acct_id(q.sources[0]), {}).get('expires_at') == now + 3 * 86400))

    print("\nTest 14: not asked again within a day, and not while the portal is paused")
    panel.urls.clear()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: panel), \
         patch.object(m.asyncio, 'sleep', lambda *a, **k: _real_sleep(0)):
        await p.check_account_info()
    ok.append(report("fresh answers are reused", panel.urls == []))
    p.portal_backoff_until = m.utcnow() + m.timedelta(seconds=60)
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: panel), \
         patch.object(m.asyncio, 'sleep', lambda *a, **k: _real_sleep(0)):
        await p.check_account_info(force=True)
    ok.append(report("paused portal: nothing asked", panel.urls == []))
    p.portal_backoff_until = None


class SReq(dict):
    def __init__(self, admin):
        super().__init__()
        self['user'] = {'name': 'x', 'role': 'admin' if admin else 'viewer'}
        self.path = '/status'; self.method = 'GET'; self.headers = {}; self.query = {}


async def status_json(p, admin):
    r = await p.handle_status(SReq(admin))
    return json.loads(r.text)


PNG = b'\x89PNG\r\n\x1a\n' + b'0' * 200


class LResp:
    def __init__(self, status, body=b'', ctype='image/png'):
        self.status = status; self._b = body; self.headers = {'Content-Type': ctype}
        self.content_length = len(body)
    async def read(self): return self._b
    @property
    def content(self):
        outer = self
        class C:
            # Like aiohttp: read(n) gives at most one piece; iter_chunked walks them all.
            async def read(self, n=-1): return outer._b if n < 0 else outer._b[:min(n, 4096)]
            async def iter_chunked(self, n):
                for i in range(0, len(outer._b), min(n, 4096)):
                    yield outer._b[i:i + min(n, 4096)]
        return C()
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


class FakeLogos:
    def __init__(self, table): self.t = table; self.urls = []
    def get(self, url, **k):
        self.urls.append(url)
        v = self.t.get(url, (404, b'', 'text/html'))
        return LResp(*v)
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


class LReq(dict):
    def __init__(self, ch, admin=True):
        super().__init__()
        self['user'] = {'name': 'x', 'role': 'admin' if admin else 'viewer'}
        self.query = {'channel': ch}; self.path = '/api/logo'; self.method = 'GET'; self.headers = {}


async def logo_checks(ok):
    print("\nTest 15: a channel's logo is fetched once and served from here")
    p = make_proxy()
    p.channel_list = {
        'ION PLUS': {'tvg_logo': 'https://logos.example/ion.png'},
        'BIG SVG': {'tvg_logo': 'https://logos.example/x.svg'},
        'HUGE': {'tvg_logo': 'https://logos.example/huge.png'},
        'LOCAL': {'tvg_logo': 'http://192.168.1.10/a.png'},
        'LOOP': {'tvg_logo': 'http://localhost/a.png'},
        'NONE': {'tvg_logo': ''},
        'GONE': {'tvg_logo': 'https://logos.example/gone.png'},
    }
    fake = FakeLogos({
        'https://logos.example/ion.png': (200, PNG, 'image/png'),
        'https://logos.example/x.svg': (200, b'<svg onload="alert(1)"/>', 'image/svg+xml'),
        'https://logos.example/huge.png': (200, PNG + b'0' * (3 * 1024 * 1024), 'image/png'),
    })
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: fake):
        r1 = await p.handle_logo(LReq('ION PLUS'))
        r2 = await p.handle_logo(LReq('ION PLUS', admin=False))
        bad = {ch: (await p.handle_logo(LReq(ch))).status for ch in ('BIG SVG', 'HUGE', 'LOCAL', 'LOOP', 'NONE', 'GONE', 'NOT A CHANNEL')}
        n_gone = fake.urls.count('https://logos.example/gone.png')
        await p.handle_logo(LReq('GONE'))
    ok.append(report("served as a PNG", r1.status == 200 and r1.content_type == 'image/png' and r1.body == PNG))
    ok.append(report("fetched once, then from the copy", fake.urls.count('https://logos.example/ion.png') == 1 and r2.status == 200))
    ok.append(report("cached for the browser", 'max-age' in (r1.headers.get('Cache-Control') or '')))
    ok.append(report("an SVG is refused", bad['BIG SVG'] == 404))
    ok.append(report("an oversized file is refused", bad['HUGE'] == 404))
    ok.append(report("local network addresses are never fetched", bad['LOCAL'] == 404 and bad['LOOP'] == 404
                     and not any('192.168' in u or 'localhost' in u for u in fake.urls)))
    ok.append(report("no logo, or an unknown channel: 404", bad['NONE'] == 404 and bad['NOT A CHANNEL'] == 404))
    ok.append(report("a failed logo is not asked for again straight away",
                     bad['GONE'] == 404 and fake.urls.count('https://logos.example/gone.png') == n_gone == 1))
    ok.append(report("viewers may load logos", ('GET', '/api/logo') in m.M3UHLSRedirectProxy.VIEWER_ALLOWED))

    print("\nTest 15b: two cards asking at once cause one fetch")
    p2 = make_proxy(); p2.channel_list = {'ION PLUS': {'tvg_logo': 'https://logos.example/ion.png'}}
    class Slow(FakeLogos):
        def get(self, url, **k):
            self.urls.append(url)
            outer = self
            class S(LResp):
                async def __aenter__(self_):
                    await _real_sleep(0.05); return self_
            return S(200, PNG, 'image/png')
    slow = Slow({})
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: slow):
        rs = await asyncio.gather(*(p2.handle_logo(LReq('ION PLUS')) for _ in range(5)))
    ok.append(report("one fetch for five requests, all served", len(slow.urls) == 1 and all(r.status == 200 for r in rs)))

    print("\nTest 16: /status says which channels have a logo")
    st = p.active_streams
    p.channel_list['BIG TEN NETWORK HD'] = {'tvg_logo': 'https://logos.example/b10.png'}
    q = await tuned()
    q.channel_list = {CH: {'tvg_logo': 'https://logos.example/b10.png'}}
    full = await status_json(q, admin=True)
    view = await status_json(q, admin=False)
    ok.append(report("admin stream has logo: true", full['streams'] and full['streams'][0].get('logo') is True))
    ok.append(report("viewer stream too", view['streams'] and view['streams'][0].get('logo') is True))


async def main():
    ok = []
    await end_now_checks(ok)
    await expiry_checks(ok)
    await logo_checks(ok)
    if os.path.exists(os.path.join(os.getcwd(), 'account_info.json')):
        os.remove('account_info.json')
    print(f"\n{sum(ok)}/{len(ok)} passed")
    sys.exit(0 if all(ok) else 1)


if __name__ == '__main__':
    asyncio.run(main())
