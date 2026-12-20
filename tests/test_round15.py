"""
Round 15: test a channel on every account, one at a time.

Run from this folder:  python test_round15.py
"""
import asyncio, json, os, subprocess, sys, tempfile, time
from tempclean import remove_at_exit
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy as _make_proxy, FakeProvider, FakeSession, FakeResp

CH = 'BIG TEN NETWORK HD'
_real_sleep = asyncio.sleep
SEG = b'G' * 125000          # 1,000,000 bits; the fake playlist says 10.243678 s per segment


def make_proxy():
    """The test proxy, with the channel list it would have read at start."""
    p = _make_proxy()
    p.channel_list[CH] = {'name': CH}
    p.channel_list['ESPN HD'] = {'name': 'ESPN HD'}
    return p


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


class HangResp:
    async def __aenter__(self): raise asyncio.TimeoutError()
    async def __aexit__(self, *a): return False


class TestSession(FakeSession):
    """The usual fake provider, with real segment bytes and accounts that hang."""
    hang = set()

    def get(self, url, **kw):
        acct = self.p.account_of(url)
        if acct in self.hang:
            return HangResp()
        r = super().get(url, **kw)
        if url.split('?')[0].endswith('.ts') and r.status == 200:
            r._body = SEG
            r.read = lambda: _bytes(SEG)
        return r


async def _bytes(b):
    return b


class Req(dict):
    def __init__(self, body=None, admin=True, method='POST'):
        super().__init__()
        self['user'] = {'name': 'admin1', 'role': 'admin' if admin else 'viewer'}
        self.method = method; self.path = '/api/channels/test'; self.query = {}
        self.headers = {'X-Requested-With': 'm3u-dashboard'}; self.host = 'h'
        self._body = body or {}
    async def json(self): return self._body


async def no_gap(*a, **k):
    await _real_sleep(0)


async def run_test(p, prov, channel=CH, picture=None):
    """Start a test and wait for it to finish, with the gap between accounts taken out."""
    picture = picture or (lambda data: _pic())
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: TestSession(prov)), \
         patch.object(m, 'probe_picture', picture), \
         patch.object(m.asyncio, 'sleep', no_gap):
        r = await p.handle_channel_test_start(Req({'channel': channel}))
        body = json.loads(r.text)
        if r.status == 202:
            await p._channel_test_task
        return r.status, body


async def _pic():
    return {'width': 1280, 'height': 720, 'codec': 'h264'}


def results_by(p):
    return {x['priority']: x for x in p.channel_test['results']}


async def main():
    ok = []

    print("\nTest 1: every account, in order, with what it found")
    p = make_proxy(); prov = FakeProvider()
    prov.dead.add('ACCT0002')
    TestSession.hang = {'ACCT0003'}
    calls = []
    real_fresh = p.fetch_fresh_channel_url
    async def fresh(channel, source):
        calls.append(source.priority)
        if source.priority == 4:
            return None               # not in this account's list
        return await real_fresh(channel, source)
    p.fetch_fresh_channel_url = fresh
    status, body = await run_test(p, prov)
    ok.append(report("the test starts (202) and names the channel", status == 202 and body.get('channel') == CH))
    r = results_by(p)
    ok.append(report("every account has a result", len(r) == len(p.sources)))
    ok.append(report("accounts are asked one after another, in priority order", calls == sorted(calls) and calls[:4] == [1, 2, 3, 4]))
    a1 = r[1]
    ok.append(report("a working account says it works", a1['state'] == 'works'))
    ok.append(report("time to first segment measured", isinstance(a1['first_segment_seconds'], float) and 0 <= a1['first_segment_seconds'] < 5))
    ok.append(report("picture size and codec read", (a1['width'], a1['height'], a1['codec']) == (1280, 720, 'h264')))
    ok.append(report("bitrate from the segment's size and length", a1['bitrate_kbps'] == round(1000000 / 10.243678 / 1000)))
    ok.append(report("a refused account says refused, with the code", r[2]['state'] == 'refused' and '403' in r[2]['why']))
    ok.append(report("a silent account says why in words", r[3]['state'] == 'failed' and 'timed out' in r[3]['why']))
    ok.append(report("a channel missing from one account says so", r[4]['state'] == 'missing'))
    ok.append(report("the test finishes", p.channel_test['running'] is False and p.channel_test['finished']))
    no_url = all('http' not in (x.get('why') or '') for x in r.values())
    ok.append(report("no address in any result", no_url))
    TestSession.hang = set()

    print("\nTest 2: no side effects on the accounts")
    before = {s.priority: (s.recent_failures, s.early_failures, s.marked_unavailable) for s in p.sources}
    codes = json.dumps(p.code_stats.codes, sort_keys=True, default=str)
    p2 = make_proxy(); prov2 = FakeProvider(); prov2.dead.add('ACCT0001')
    p2.play_stats = m.PlayStats(None) if hasattr(m, 'PlayStats') else None
    st0 = {s.priority: (s.recent_failures, s.early_failures, s.marked_unavailable, s.last_assigned) for s in p2.sources}
    c0 = json.dumps(p2.code_stats.codes, sort_keys=True, default=str)
    await run_test(p2, prov2)
    st1 = {s.priority: (s.recent_failures, s.early_failures, s.marked_unavailable, s.last_assigned) for s in p2.sources}
    ok.append(report("account failures, cooldowns and use unchanged", st0 == st1))
    ok.append(report("provider codes unchanged", c0 == json.dumps(p2.code_stats.codes, sort_keys=True, default=str)))
    ok.append(report("play history unchanged", p2.play_stats is None or p2.play_stats.account_report() == {}))
    ok.append(report("the provider pause is not started by a test's refusals", p2.portal_backoff_until is None))

    print("\nTest 3: an account carrying a stream is never used")
    p3 = make_proxy(); prov3 = FakeProvider()
    serve = m.ChannelServe('ESPN HD'); serve.source = p3.get_source_by_priority(2)
    p3.channel_serves['ESPN HD'] = serve
    seen = []
    real3 = p3.fetch_fresh_channel_url
    async def fresh3(channel, source):
        seen.append(source.priority)
        return await real3(channel, source)
    p3.fetch_fresh_channel_url = fresh3
    await run_test(p3, prov3)
    r3 = results_by(p3)
    ok.append(report("the busy account is skipped and says why", r3[2]['state'] == 'skipped' and 'stream' in r3[2]['why']))
    ok.append(report("and the provider is never asked on it", 2 not in seen))

    print("\nTest 4: one at a time, never during the provider pause, admins only")
    p4 = make_proxy(); prov4 = FakeProvider()
    gate = asyncio.Event()
    async def slow(channel, source):
        await gate.wait()
        return None
    p4.fetch_fresh_channel_url = slow
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: TestSession(prov4)):
        r1 = await p4.handle_channel_test_start(Req({'channel': CH}))
        r2 = await p4.handle_channel_test_start(Req({'channel': CH}))
        ok.append(report("a second test while one runs is refused (409)", r1.status == 202 and r2.status == 409))
        await _real_sleep(0.05)          # let the background test reach its first account
        gr = await p4.handle_channel_test_get(Req(method='GET'))
        g = json.loads(gr.text)
        ok.append(report("progress can be read while it runs", g['test']['running'] is True
                         and any(x['state'] == 'testing' for x in g['test']['results'])))
        ok.append(report("the picker gets the channel names", CH in g.get('channels', [])))
        gate.set()
        with patch.object(m.asyncio, 'sleep', no_gap):
            await p4._channel_test_task
    p5 = make_proxy()
    p5.portal_backoff_until = m.utcnow() + m.timedelta(minutes=3)
    r5 = await p5.handle_channel_test_start(Req({'channel': CH}))
    b5 = json.loads(r5.text)
    ok.append(report("refused during the provider pause (429), saying for how long",
                     r5.status == 429 and 'min' in b5.get('error', '')))
    r6 = await p5.handle_channel_test_start(Req({'channel': 'NO SUCH CHANNEL'}))
    ok.append(report("a channel not in the list is refused (404)", r6.status == 404))
    r7 = await p5.handle_channel_test_start(Req({'channel': ''}))
    ok.append(report("an empty channel is refused (400)", r7.status == 400))
    class Bare(Req):
        def __init__(self, *a, **k):
            super().__init__(*a, **k); self.headers = {}
    r8 = await p5.handle_channel_test_start(Bare({'channel': CH}))
    ok.append(report("a request not from the dashboard is refused (403)", r8.status == 403))
    ok.append(report("viewers are not let in", ('POST', '/api/channels/test') not in p5.VIEWER_ALLOWED
                     and ('GET', '/api/channels/test') not in p5.VIEWER_ALLOWED))
    routes = {(r.method, r.resource.canonical) for r in p5.build_app().router.routes()
              if getattr(r, 'resource', None) is not None}
    ok.append(report("routes registered", {('POST', '/api/channels/test'), ('GET', '/api/channels/test')} <= routes))

    print("\nTest 5: the pause starting mid-test skips the rest")
    p6 = make_proxy(); prov6 = FakeProvider()
    real6 = p6.fetch_fresh_channel_url
    async def fresh6(channel, source):
        if source.priority == 2:
            p6.portal_backoff_until = m.utcnow() + m.timedelta(minutes=2)
        return await real6(channel, source)
    p6.fetch_fresh_channel_url = fresh6
    await run_test(p6, prov6)
    r6 = results_by(p6)
    ok.append(report("accounts after the pause began are skipped, saying why",
                     all(r6[i]['state'] == 'skipped' and 'slow down' in r6[i]['why'] for i in range(3, 13))))

    print("\nTest 6: logged without addresses")
    with open('m3u_manager.log', encoding='utf-8', errors='replace') as f:
        lines = [l for l in f if '[TEST]' in l]
    ok.append(report("[TEST] lines in the log", len(lines) >= 3))
    ok.append(report("no address in them", not any('http' in l or 'ACCT0' in l for l in lines)))

    print("\nTest 7: reading a real picture")
    ff = os.environ.get('M3U_FFMPEG')
    if ff:
        d = remove_at_exit(tempfile.mkdtemp())
        out = os.path.join(d, 'a.ts')
        subprocess.run([ff, '-y', '-loglevel', 'error', '-f', 'lavfi', '-i', 'testsrc=size=320x240:rate=25',
                        '-t', '1', '-c:v', 'libx264', '-f', 'mpegts', out], check=True)
        with open(out, 'rb') as f:
            pic = await m.probe_picture(f.read())
        ok.append(report("size and codec from a real segment", pic == {'width': 320, 'height': 240, 'codec': 'h264'}))
        ok.append(report("unreadable bytes give nothing", await m.probe_picture(b'not video') is None))
    else:
        print("  (skipped: M3U_FFMPEG not set)")

    for f in ('play_history.json', 'play_history.json.tmp'):
        if os.path.exists(f):
            os.remove(f)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    sys.exit(0 if all(ok) else 1)


if __name__ == '__main__':
    asyncio.run(main())
