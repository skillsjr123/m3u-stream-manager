"""
1.2.0: slow channels, Emby recordings, and the streaming leftovers of the
December 2026 review.

Run from this folder:  python test_round26.py
"""
import asyncio, json, os, re, sys, tempfile, time
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
sys.argv = ['t']
import importlib
from tempclean import remove_at_exit
from aiohttp import web

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r26test'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
m.AuthMixin.HELD_FILE = os.path.join(TMP, 'held.json')
import test_serve

HERE = os.path.dirname(os.path.abspath(__file__))
HTML = open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8').read()
CH = 'BIG TEN NETWORK HD'
EDGE = 'http://203.0.113.80/live/a/1.m3u8?token=x'
results = []
W = 1 << 33


def ts5(prefix, v):
    return bytes([(prefix << 4) | (((v >> 30) & 7) << 1) | 1, (v >> 22) & 0xFF,
                  (((v >> 15) & 0x7F) << 1) | 1, (v >> 7) & 0xFF, ((v & 0x7F) << 1) | 1])


def packet(pid, pusi, payload, pcr=None, cc=0):
    head = bytes([0x47, (0x40 if pusi else 0) | (pid >> 8), pid & 0xFF])
    if pcr is not None:
        af = bytes([0x10, (pcr >> 25) & 0xFF, (pcr >> 17) & 0xFF, (pcr >> 9) & 0xFF, (pcr >> 1) & 0xFF,
                    ((pcr & 1) << 7) | 0x7E, 0x00])
        body = bytes([len(af)]) + af + payload
        head += bytes([0x30 | cc])
    else:
        body = payload
        head += bytes([0x10 | cc])
    pkt = head + body
    return (pkt + b'\xff' * 188)[:188]


def video_pes(pts, dts):
    return b'\x00\x00\x01\xe0\x00\x00\x80\xc0\x0a' + ts5(3, pts) + ts5(1, dts) + b'\xab' * 40


def audio_pes(pts):
    return b'\x00\x00\x01\xc0\x00\x00\x80\x80\x05' + ts5(2, pts) + b'\xcd' * 40


def segment(start, frames=120, step=1501):
    """A fake 2 s segment: video frames with PTS/DTS, audio, PCR on video."""
    out = b''
    for i in range(frames):
        dts = (start + i * step) % W
        pts = (dts + 3002) % W
        out += packet(0x100, True, video_pes(pts, dts), pcr=dts if i % 4 == 0 else None, cc=i & 15)
        out += packet(0x100, False, b'\x11' * 184, cc=(i + 1) & 15)
        if i % 2 == 0:
            out += packet(0x101, True, audio_pes((start + i * step) % W), cc=i & 15)
    return out



def report(label, ok, extra=''):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}" + (f"   {extra}" if extra and not ok else ''))
    results.append(bool(ok))


async def check(label, fn):
    try:
        r = fn()
        if asyncio.iscoroutine(r):
            r = await asyncio.wait_for(r, 25)
        ok, extra = r if isinstance(r, tuple) else (r, '')
    except Exception as e:
        ok, extra = False, f'{type(e).__name__}: {e}'
    report(label, ok, extra)


class AppTime:
    """The time module as the app sees it. The real one stays as it is: the
    event loop keeps its own timeouts by it."""
    def __init__(self, clock):
        self.clock = clock

    def monotonic(self):
        return self.clock.t

    def time(self):
        return self.clock.base.timestamp() + self.clock.t - 50_000

    def __getattr__(self, name):
        return getattr(time, name)


class Clock:
    """The app's clocks, moved by hand."""
    def __init__(self):
        self.t = 50_000.0
        self.base = datetime(2026, 12, 22, 2, 0, tzinfo=timezone.utc)

    def __enter__(self):
        self.ps = [patch.object(m, 'time', AppTime(self)),
                   patch.object(m, 'utcnow', lambda: self.base + timedelta(seconds=self.t - 50_000))]
        for p in self.ps:
            p.start()
        return self

    def __exit__(self, *a):
        for p in self.ps:
            p.stop()


def playlist(first, n=4, length=10.0, tag='a'):
    out = ['#EXTM3U', '#EXT-X-VERSION:3', f'#EXT-X-MEDIA-SEQUENCE:{first}', '#EXT-X-TARGETDURATION:11']
    for i in range(first, first + n):
        out += [f'#EXTINF:{length},', f'/hlsr/TOK/{tag}_{i}.ts']
    return '\n'.join(out) + '\n'


def proxy(n=3):
    p = test_serve.make_proxy()
    del p.sources[n:]
    p.channel_list.update({c: {} for c in (CH, 'A', 'B')})
    m.FailoverTuning.audio_fix = 0
    m.FailoverTuning.smooth_timestamps = 1
    m.FailoverTuning.mark_feed_restarts = 1
    return p


def tuned(p, name=CH, src=0):
    key = f'127.0.0.1:{name}'
    sv = m.ChannelServe(name)
    sv.stream_key, sv.source = key, p.sources[src]
    p.channel_serves[name] = sv
    st = p.sources[src].add_stream(key, name, '127.0.0.1')
    st.touch(reset_missing=False)
    st.confirm_from_emby(False)
    p.active_streams[key] = st
    return sv, st


async def feed(p, sv, clock, seconds, speed=1.0, first=100.0, edge=EDGE, every=6):
    """Reload every few seconds from a feed that publishes at `speed`. Returns where it got to."""
    pos = first
    end = clock.t + seconds
    while clock.t < end:
        body = await p._rewrite_for(sv, playlist(int(pos)), edge)
        sv.record_good(body)
        clock.t += every
        pos += every * speed / 10
    return pos


async def slow():
    print("\nTest 1: a feed slower than it plays")

    async def normal():
        with Clock() as c:
            p = proxy(); sv, _ = tuned(p)
            await feed(p, sv, c, 900)
            return sv.slow is None
    await check("a normal feed is never called slow", normal)

    async def dec21():
        """ABC 13 on 2026-12-21: 330 s of video in 540 s."""
        with Clock() as c:
            p = proxy(); sv, st = tuned(p)
            pos = await feed(p, sv, c, 600)
            t0 = c.t
            while sv.slow is None and c.t - t0 < 540:
                pos = await feed(p, sv, c, 6, 0.61, pos)
            took, percent = c.t - t0, sv.slow and sv.slow['percent']
            st.confirm_from_emby(False)         # someone is watching
            due = p._slow_switch_due(sv)
            await feed(p, sv, c, 200, 1.0, pos)
            return took <= 150 and percent and percent < 75 and due and sv.slow is None, (took, percent, due, sv.slow)
    await check("the Dec 21 one is caught within 2.5 minutes, and cleared when it recovers", dec21)

    async def burst():
        with Clock() as c:
            p = proxy(); sv, _ = tuned(p)
            await p._rewrite_for(sv, playlist(0), EDGE)
            c.t += 6
            pos = await feed(p, sv, c, 300, 1.0, 9)          # a minute of video at once, early on
            await feed(p, sv, c, 200, 0.5, pos)
            return sv.slow is not None
    await check("a big burst at the start does not hide a slow spell later", burst)

    async def batches():
        with Clock() as c:
            p = proxy(); sv, _ = tuned(p)
            pos = 100
            for i in range(200):
                await p._rewrite_for(sv, playlist(pos, n=6), EDGE)
                c.t += 6
                if i % 5 == 4:
                    pos += 3                    # 30 s of video every 30 s
            return sv.slow is None
    await check("a provider that publishes half a minute at a time is not slow", batches)

    async def paused():
        with Clock() as c:
            p = proxy(); sv, _ = tuned(p)
            pos = await feed(p, sv, c, 200)
            c.t += 240                          # nobody asked for four minutes
            await feed(p, sv, c, 60, 1.0, pos + 1)
            return sv.slow is None
    await check("a pause is not slowness", paused)

    async def switch():
        with Clock() as c:
            p = proxy(); sv, st = tuned(p)
            asked = []

            async def resolve(ch, src, serve=None, **k):
                asked.append(src.priority)
                return f'http://203.0.113.80/live/{src.priority}.m3u8?token=x'

            async def fetch(edge, source=None, channel=None):
                return 200, playlist(int(pos2[0]), tag='b')
            pos2 = [0.0]
            p._resolve_edge_url, p._fetch_playlist = resolve, fetch
            sv.edge_url = EDGE
            sv.slow = {'since': m.time.time(), 'percent': 50, 'tried': False, 'sources': {1}}
            sv.pace.next_seq = 1

            class R:
                headers, query, match_info, remote, host, scheme, path = {}, {}, {}, '127.0.0.1', 'x', 'http', '/'
                def get(self, k, d=None): return d
            for _ in range(60):                 # five minutes, still slow on the new account
                st.confirm_from_emby(False)
                r = await p._serve_channel_playlist(CH, R(), sv.stream_key)
                c.t += 5
                pos2[0] += 0.25
            held = {s.priority: len(s.active_streams) for s in p.sources}
            status = p._slow_status(sv)
            return (len(asked) == 1 and sv.source.priority != 1 and sum(held.values()) == 1
                    and status['everywhere'] and status['tried']), (asked, held, status)
    await check("one other account is tried, once, and a second slow one is said to be the channel", switch)

    async def bunches():
        with Clock() as c:
            p = proxy(); sv, _ = tuned(p)
            pos = await feed(p, sv, c, 200)
            pos = await feed(p, sv, c, 150, 0.5, pos)
            sv.slow['tried'] = True
            pos = await feed(p, sv, c, 200, 1.0, pos)
            clear = sv.slow is None
            pos = await feed(p, sv, c, 150, 0.5, pos)
            soon = sv.slow['tried']
            pos = await feed(p, sv, c, 900, 1.0, pos)
            await feed(p, sv, c, 150, 0.5, pos)
            return clear and soon and sv.slow['tried'] is False, (clear, soon, sv.slow)
    await check("spells in a bunch do not each try another account", bunches)

    def off():
        was = m.FailoverTuning.slow_feed_percent
        try:
            m.FailoverTuning.slow_feed_percent = 0
            sv = m.ChannelServe(CH)
            p = proxy()
            for i in range(100):
                p._judge_pace(sv, 1, [10.0])
            return sv.slow is None and any(s.key == 'failover.slow_feed_percent' for s in m.SETTINGS)
        finally:
            m.FailoverTuning.slow_feed_percent = was
    await check("0 turns it off, and it is a setting", off)

    def found():
        ev = m.ProblemScan.classify("2026-12-21 21:12:00,1 - WARNING - [SLOW] 'ABC 13' is coming in slowly from the "
                                    "provider on source 7: 61% of normal speed over the last 90s")
        return ev and ev['kind'] == 'slow_feed' and ev['sev'] == 3 and ev['channel'] == 'ABC 13', ev
    await check("Find it in the log lists it", found)


async def recordings():
    print("\nTest 2: recordings")
    now = datetime(2026, 12, 22, 2, 0, tzinfo=timezone.utc)
    iso = lambda mins: (now + timedelta(minutes=mins)).strftime('%Y-%m-%dT%H:%M:%S.0000000Z')

    def read():
        items = [{'ChannelName': 'A', 'Status': 'InProgress'},
                 {'ChannelName': 'B', 'Status': 'New', 'StartDate': iso(-10), 'EndDate': iso(20)},
                 {'ChannelName': 'C', 'Status': 'New', 'StartDate': iso(60), 'EndDate': iso(90)},
                 {'ChannelName': 'D', 'Status': 'Cancelled', 'StartDate': iso(-10), 'EndDate': iso(20)},
                 {'ChannelName': 'E', 'StartDate': iso(1), 'EndDate': iso(20), 'PrePaddingSeconds': 120},
                 {'ChannelName': 'F', 'StartDate': 'soon'}, {'Status': 'InProgress'}, 'x', None]
        got = m.M3UHLSRedirectProxy._recording_channels({'Items': items}, now)
        return got == {'A', 'B', 'E'} and m.M3UHLSRedirectProxy._recording_channels(None, now) == set(), got
    await check("under way by status or by its times, padding included", read)

    async def poll(timers, minutes=10):
        """A stream nobody's session shows, for some minutes, against a stand-in Emby."""
        asked = []

        async def h(request):
            asked.append(request.path)
            if request.path.endswith('/Sessions'):
                return web.json_response([])
            if timers is None:
                return web.Response(status=500)
            return web.json_response({'Items': timers, 'TotalRecordCount': len(timers)})
        app = web.Application()
        app.router.add_get('/{x:.*}', h)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, '127.0.0.1', 0)
        await site.start()
        try:
            p = proxy()
            p.__dict__.pop('_emby_judges', None)
            p.emby_url = f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
            sv, st = tuned(p)
            st.last_emby_confirm = None
            with Clock() as c:
                p._emby_since = m.utcnow() - timedelta(hours=1)
                p.emby_sessions_time = m.utcnow()
                st.start_time = st.last_seen = m.utcnow()
                for i in range(minutes * 6):
                    st.touch(reset_missing=False)
                    sv.last_request = m.utcnow()
                    await p.poll_emby_sessions()
                    await p.cleanup_stale_streams()
                    c.t += 10
                    if sv.stream_key not in p.active_streams:
                        break
            return sv.stream_key in p.active_streams, asked, p
        finally:
            await runner.cleanup()

    async def kept():
        alive, asked, p = await poll([{'ChannelName': CH, 'Status': 'InProgress'}])
        row = json.loads((await p.handle_status(None)).text)['streams'][0]
        return alive and row['recording'] is True and row['is_ghost'] is False, (alive, row['recording'], asked[-3:])
    await check("a channel being recorded is kept going with nobody watching", kept)

    async def ended():
        alive, _, _ = await poll([])
        return not alive
    await check("one nobody records is still cleaned up", ended)

    async def quiet():
        alive, _, _ = await poll(None)
        return not alive
    await check("and so is one when Emby has no answer about recordings", quiet)


async def numbering():
    print("\nTest 3: numbering and the clock")

    async def older():
        p = proxy(); sv, _ = tuned(p)
        a = await p._rewrite_for(sv, playlist(100), EDGE); sv.record_good(a)
        b = await p._rewrite_for(sv, playlist(101), EDGE); sv.record_good(b)
        c = await p._rewrite_for(sv, playlist(100), EDGE)
        d = await p._rewrite_for(sv, playlist(102), EDGE)
        return c == b and '#EXT-X-DISCONTINUITY' not in d and '#EXT-X-MEDIA-SEQUENCE:102' in d, c[:120]
    await check("a playlist one step old is not taken for a restart", older)

    async def restart():
        p = proxy(); sv, _ = tuned(p)
        sv.record_good(await p._rewrite_for(sv, playlist(100), EDGE))
        c = await p._rewrite_for(sv, playlist(0, tag='z'), EDGE.replace('token=x', 'token=y'))
        return '#EXT-X-DISCONTINUITY' in c and '#EXT-X-MEDIA-SEQUENCE:104' in c, c[:160]
    await check("a real restart still is", restart)

    async def hang():
        with Clock() as c:
            p = proxy(); sv, _ = tuned(p)
            sv.record_good(await p._rewrite_for(sv, playlist(100), EDGE))
            sv.record_good(await p._rewrite_for(sv, playlist(0, tag='z'), EDGE + '2'))      # numbered 104 now
            gen = sv.feed_gen

            async def nothing(serve):
                serve.saw_hang = True
                return None
            p._get_playlist_body = nothing

            class R:
                headers, query, match_info, remote, host, scheme, path = {}, {}, {}, '127.0.0.1', 'x', 'http', '/'
                def get(self, k, d=None): return d
            m.FailoverTuning.starvation_gap_seconds, was = 0, m.FailoverTuning.starvation_gap_seconds
            try:
                for _ in range(20):
                    c.t += 10
                    await p._serve_channel_playlist(CH, R(), sv.stream_key)
            finally:
                m.FailoverTuning.starvation_gap_seconds = was
            out = await p._rewrite_for(sv, playlist(1, tag='z'), EDGE + '2')
            return '#EXT-X-MEDIA-SEQUENCE:105' in out and sv.feed_gen == gen, out[:120]
    await check("after 200 s of provider silence a player carries on", hang)

    async def clock():
        p = proxy(); sv, _ = tuned(p)
        await p._rewrite_for(sv, playlist(100), EDGE)
        g1 = sv.feed_gen
        await p._smooth_segment(CH, g1, segment(3600 * 90000))
        end = sv.ts_gens[g1]['end']
        for i in range(6):                      # six feeds that never deliver anything
            await p._rewrite_for(sv, playlist(60 - 10 * i, tag=f'n{i}'), EDGE + str(i))
        last = sv.feed_gen
        out = await p._smooth_segment(CH, last, segment(9000))
        first, _, _ = m.TsTime.scan(out)
        return first == end and len(sv.ts_gens) <= 6, (first, end, sorted(sv.ts_gens))
    await check("the clock carries on over feeds that delivered nothing", clock)


async def masters():
    print("\nTest 4: a list of qualities")
    two = ('#EXTM3U\n#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=9000000,BANDWIDTH=800000\nlow/i.m3u8\n'
           '#EXT-X-STREAM-INF:BANDWIDTH=4500000,RESOLUTION=1920x1080\nhigh/i.m3u8?k=1\n')

    def pick():
        f = m.M3UHLSRedirectProxy._pick_variant
        whole = '#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="a",URI="a.m3u8"\n#EXT-X-STREAM-INF:BANDWIDTH=1,AUDIO="a"\nv.m3u8\n'
        return f(two, 'http://e/x/m.m3u8') == 'http://e/x/high/i.m3u8?k=1' and f(whole, 'http://e/') is None
    await check("the best one is served; one with separate sound is left whole", pick)

    async def resolve():
        p = proxy()

        class S:
            def __init__(self, *a, **k): pass
            def get(self, url, **k): return test_serve.FakeResp(200, two, 'http://e/x/m.m3u8?token=1')
            async def __aenter__(self): return self
            async def __aexit__(self, *a): return False
        with patch.object(m.aiohttp, 'ClientSession', S):
            return await p._resolve_edge_url(CH, p.sources[0]) == 'http://e/x/high/i.m3u8?k=1'
    await check("tuning in goes straight to it", resolve)

    async def held():
        p = proxy(); sv, st = tuned(p)
        sv.master = True
        sv.last_request = m.utcnow() - timedelta(minutes=20)
        p._release_idle_serves()
        kept = sv.source is not None
        st.last_emby_confirm = m.utcnow() - timedelta(minutes=5)
        p._release_idle_serves()
        return kept and sv.source is None
    await check("one left whole keeps its account while someone watches", held)


async def notices():
    print("\nTest 5: notifications")

    async def survive():
        p = proxy()
        p.notify_provider_down_ntfy, p.notify_ntfy_url = 1, 'https://ntfy.example/t'
        p._in_quiet_hours = lambda w: True
        p.notify('provider_down', 'The provider is down', 'x')
        q = proxy()
        back = list(q._notify_held)
        q.notify_provider_down_ntfy, q.notify_ntfy_url = 1, 'https://ntfy.example/t'
        sent = []
        q._notify_later = lambda *a: sent.append(a)
        q._in_quiet_hours = lambda w: False
        q._flush_held_notifications()
        return len(back) == 1 and len(sent) == 1 and not proxy()._notify_held, (back, sent)
    await check("what quiet hours hold survives a restart, once", survive)

    async def again():
        p = proxy()
        p.NOTIFY_RETRY_SECONDS = (0.01, 0.01, 0.01)
        said, answers = [], ['could not connect', 'HTTP 503', None]

        async def send(dest, event, title, message):
            said.append(message)
            return answers[len(said) - 1]
        p._notify_send = send
        await p._notify_deliver('ntfy', 'provider_down', 't', 'down')
        n = len(said)
        p._notify_send = lambda *a: refuse(*a)
        tries = []

        async def refuse(*a):
            tries.append(1)
            return 'HTTP 404'
        await p._notify_deliver('ntfy', 'provider_down', 't', 'down')
        return n == 3 and said[0] == 'down' and 'could not be sent sooner' in said[2] and len(tries) == 1, (said, tries)
    await check("one that can't go out is tried again; a refusal is not", again)


def crossing(size, frames=60):
    """An audio-only TS whose AAC Main frames are cut into PES packets of `size` bytes."""
    import random
    rnd = random.Random(7)
    es, heads = bytearray(), []
    for _ in range(frames):
        body = bytes(5) + bytes(rnd.choice((0xFF, 0xF1, 0x50, rnd.randrange(256))) for _ in range(rnd.randrange(300, 420)))
        n = len(body) + 7
        heads.append(len(es))
        es += bytes([0xFF, 0xF1, 0x0C, 0x80 | (n >> 11), (n >> 3) & 255, ((n & 7) << 5) | 0x1F, 0xFC]) + body
    out = bytearray()

    def section(pid, table):
        out.extend((bytes([0x47, 0x40 | pid >> 8, pid & 255, 0x10, 0]) + table).ljust(188, b'\xff'))
    section(0, bytes([0, 0xB0, 13, 0, 1, 0xC1, 0, 0, 0, 1, 0xE1, 0, 0, 0, 0, 0]))
    section(256, bytes([2, 0xB0, 18, 0, 1, 0xC1, 0, 0, 0xE1, 1, 0xF0, 0, 0x0F, 0xE1, 1, 0xF0, 0, 0, 0, 0, 0]))
    where = {}                                  # sound byte -> file byte
    for a in range(0, len(es), size):
        part = es[a:a + size]
        pes = b'\x00\x00\x01\xc0\x00\x00\x80\x80\x05' + bytes([0x21, 0, 1, 0, 1]) + part
        for k in range(0, len(pes), 184):
            chunk = pes[k:k + 184]
            pad = 184 - len(chunk)
            head = bytes([0x47, (0x40 if k == 0 else 0) | 1, 1, 0x30 if pad else 0x10])
            fill = b'' if not pad else (bytes([pad - 1]) + (b'\x00' + b'\xff' * (pad - 2) if pad > 1 else b''))
            base = len(out) + 4 + len(fill)
            for j in range(len(chunk)):
                if k + j >= 14:
                    where[a + k + j - 14] = base + j
            out.extend(head + fill + chunk)
    return bytes(out), heads, where


async def audio():
    print("\nTest 6: audio frames cut across packets")
    for size in (2900, 1500, 700):
        def cut():
            ts, heads, where = crossing(size)
            rep, fixed = m.AdtsRelabel.scan(ts, True)
            want = {where[h + 2] for h in heads}
            changed = {i for i in range(len(ts)) if ts[i] != fixed[i]}
            return rep['frames'] == len(heads) and changed == want, (rep, len(changed - want), len(want - changed))
        await check(f"packets of {size} bytes: every header fixed, nothing else touched", cut)


async def page():
    print("\nTest 7: the page")
    report("a slow channel says so on its card and in the status line",
           'slowText(st.slow)' in HTML and 'is coming in slowly from the provider and may buffer' in HTML)
    report("Find it explains it", 'slow_feed: [' in HTML)
    report("a recording says so", "'Recording on the media server.'" in HTML)
    p = proxy()
    sv, _ = tuned(p)
    sv.slow = {'since': time.time(), 'percent': 61, 'tried': False, 'sources': {1}}
    v = p._viewer_status(json.loads((await p.handle_status(None)).text))['streams'][0]
    report("viewers are told too, without account details", v['slow']['percent'] == 61 and 'sources' not in v['slow'], v.get('slow'))


async def main():
    for part in (slow, recordings, numbering, masters, notices, audio, page):
        try:
            await part()
        except Exception as e:
            report(part.__name__, False, f'{type(e).__name__}: {e}')
    print(f"\n{sum(results)}/{len(results)} passed")

asyncio.run(main())
sys.exit(0 if all(results) else 1)
