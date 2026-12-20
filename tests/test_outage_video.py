"""
Outage videos (Round 10).

The old "channel down" clip was a 30-second VOD playlist with ENDLIST, so Emby
played it once and stopped, and it was only ever offered by a redirect. Now a
down channel, or a provider outage, gets a LIVE loop served on the channel's
own address that runs until the outage is over, then ends so the player tunes
in again. The videos are replaceable from Settings, or by dropping a file into
the videos folder, and can be previewed.

Covers:
  1. the loop engine: endless segments with timestamps and counters moved on
  2. a down channel: the loop, no provider traffic, no account held
  3. it keeps looping while down; once a retest passes the next reload ends it
  4. a failed fresh tune-in gets the loop and gives its account back; the
     loop tests the channel in the background and marks it down
  5. the loop ends as soon as a background test passes
  6. provider outage: suspected on two channels, confirmed on several
     accounts, then every new tune-in gets the provider-down video; a
     channel-down viewer is moved over; a playing stream is left alone
  7. one dead channel is not an outage when another channel answers
  8. a pause or rate limit makes no checks; the outage ends on one answer
  9. /status reports it
 10. Settings: list, preview, upload, a bad file, too big, reset
 11. a file dropped in the videos folder is imported once
 12. the old /placeholder/channel_down.m3u8 address is the live loop
 13. real ffmpeg plays the endless stream across loop points cleanly

Run from this folder:  python test_outage_video.py
"""
import asyncio, base64, json, os, shutil, subprocess, sys, tempfile, time
from tempclean import remove_at_exit
from pathlib import Path
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from aiohttp.test_utils import TestServer, TestClient
from test_serve import make_proxy, FakeProvider, FakeSession

try:
    import imageio_ffmpeg
    FF = imageio_ffmpeg.get_ffmpeg_exe()
    os.environ.setdefault('M3U_FFMPEG', FF)
except Exception:
    FF = shutil.which('ffmpeg')

CH = 'BIG TEN NETWORK HD'
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'
ACCTS = [f'ACCT{i:04d}' for i in range(1, 13)]
H = {'X-Requested-With': 'm3u-dashboard'}
results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))
    return ok


class T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class R:
    def __init__(self, enc=ENC, ip=None):
        self.match_info = {'channel': enc}
        self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'
        self.transport = T() if ip is None else T2(ip)


class T2:
    def __init__(self, ip): self.ip = ip
    def get_extra_info(self, k): return (self.ip, 45000)


def patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov))


async def request(p, prov, enc=ENC, ip=None):
    try:
        with patched(prov):
            r = await p.handle_hls_playlist(R(enc, ip))
    except m.web.HTTPFound as e:
        return e, 'redirect'
    text = getattr(r, 'text', '') or ''
    if '/placeholder/provider_down/' in text:
        return r, 'provider_down'
    if '/placeholder/channel_down/' in text:
        return r, 'channel_down'
    if '#EXT-X-ENDLIST' in text:
        return r, 'endlist'
    return r, 'playlist'


def held(p):
    return [s.priority for s in p.sources if any(k.endswith(CH) for k in s.active_streams)]


def fresh():
    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')


def kills(p):
    calls = []

    async def kill(channel, reason):
        calls.append((channel, reason))
    p._kill_emby_transcode = kill
    return calls


def pes_pts(data):
    """(pid, pts) of every PES start, and (pid, cc) of payload packets."""
    starts, ccs = [], []
    for i in range(0, len(data), 188):
        pk = data[i:i + 188]
        pid, pusi, has, off, _ = m._ts_packet_fields(pk)
        if has:
            ccs.append((pid, pk[3] & 15))
        if pusi and has:
            h = m._pes_header(pk, off)
            if h:
                starts.append((pid, h[1]))
    return starts, ccs


async def settle():
    for _ in range(5):
        await asyncio.sleep(0)


async def main():
    fresh()
    real_timeout = m.FailoverTuning.playlist_timeout
    m.FailoverTuning.playlist_timeout = 1
    m.FailoverTuning.refusal_hold_seconds_saved = m.FailoverTuning.refusal_hold_seconds
    m.FailoverTuning.refusal_hold_seconds = 0

    print("\nTest 1: the loop engine")
    p = make_proxy()
    v = p.loop_videos.get('channel_down')
    report("both default videos load", v is not None and p.loop_videos.get('provider_down') is not None)
    report(f"the default loop is 16 s in 4 s segments ({v.durations if v else None})",
           v is not None and abs(v.loop_seconds - 16) < 0.01 and v.durations == [4.0] * 4)
    n = v.count
    a, b = v.segment(n - 1), v.segment(n)       # last of loop 0, first of loop 1
    sa, ca = pes_pts(a)
    sb, cb = pes_pts(b)
    vid = min(pid for pid, _ in sa)
    last_a = max(t for pid, t in sa if pid == vid)
    first_b = min(t for pid, t in sb if pid == vid)
    report("time keeps going forward across the loop point",
           0 < first_b - last_a <= 3003 + 10)
    aud = [pid for pid, _ in sa if pid != vid]
    if aud:
        apid = aud[0]
        la = max(t for pid, t in sa if pid == apid)
        fb = min(t for pid, t in sb if pid == apid)
        report("so does the sound", fb > la)
    lastcc = {}
    for pid, cc in ca:
        lastcc[pid] = cc
    firstcc = {}
    for pid, cc in cb:
        firstcc.setdefault(pid, cc)
    report("continuity counters run on across the loop point",
           all(firstcc[pid] == (lastcc[pid] + 1) % 16 for pid in firstcc if pid in lastcc))
    report("the same segment number always gives the same bytes", v.segment(n + 2) == v.segment(n + 2))
    real_anchor = v.anchor
    v.anchor = 28.015   # a clock reading where anchor + 100 - anchor rounds to just under 100
    # 101 s is inside segment 25 (100 to 104 s), not on its edge, so float rounding cannot move it.
    pl = v.playlist(lambda k: f'/x/{k}.ts', now=v.anchor + 101)
    v.anchor = real_anchor
    report("the playlist is live (no ENDLIST) and follows the clock",
           '#EXT-X-ENDLIST' not in pl and '#EXT-X-MEDIA-SEQUENCE:22' in pl and '/x/25.ts' in pl)
    try:
        m.LoopVideo('x', [b'\x00' * 188])
        bad = False
    except m.VideoError:
        bad = True
    report("something that is not MPEG-TS is refused", bad)

    print("\nTest 2: a down channel shows the channel-down video")
    fresh()
    p = make_proxy()
    k = kills(p)
    prov = FakeProvider()
    p.mark_channel_down(CH)
    r, kind = await request(p, prov)
    report("fresh tune-in on a down channel gets the live loop", kind == 'channel_down')
    report("and no provider traffic", prov.resolve_calls == 0 and prov.fetch_calls == 0)
    report("and no account is held", held(p) == [])
    seg_path = next(ln for ln in r.text.splitlines() if ln.endswith('.ts'))
    seg_path = seg_path[seg_path.index('/placeholder/'):]
    _, kind_, gen, last = seg_path.strip('/').split('/')
    seg = await p.handle_loop_segment(type('Q', (), {'match_info': {'kind': kind_, 'gen': gen,
                                                                      'seq': last[:-3]}})())
    report("its segments are served", seg.status == 200 and seg.body[:1] == b'\x47')

    print("\nTest 3: loops while down, ends once the retest passes")
    r, kind = await request(p, prov)
    report("a reload while still down keeps looping", kind == 'channel_down')
    p.portal_backoff_until = None
    with patched(prov):
        await p.retest_down_channels()
    report("the retest restored the channel", not p.is_channel_down(CH))
    r, kind = await request(p, prov)
    await settle()
    report("the next reload ends the loop (ENDLIST)", kind == 'endlist')
    report("and the media server's transcode is stopped so the player retunes",
           any(c == CH for c, _ in k))
    r, kind = await request(p, prov)
    report("tuning in again plays the real channel", kind == 'playlist')

    print("\nTest 4: a failed tune-in gets the video and tests the channel behind it")
    fresh()
    p = make_proxy()
    kills(p)
    p.loop_videos.pop(m.CARD_VIDEO, None)   # every account refusing at once is Round 18's burst card; this test is about a dead channel
    prov = FakeProvider()
    for a in ACCTS:
        prov.dead.add(a)
    r, kind = await request(p, prov)
    report("nothing played, so the channel-down video", kind == 'channel_down')
    report("and the account it tried is given back", held(p) == [])
    report("no live stream left behind for it", not any(k.endswith(CH) for k in p.active_streams))
    tests = []

    async def failing_test(ch):
        tests.append(ch)
        return False
    p.test_channel_health = failing_test
    p.portal_backoff_until = None
    p.portal_rate_limited = False
    for i in range(m.FailoverTuning.serve_down_after + 1):
        p._loop_tests.clear()                  # as if down_retest_seconds had passed
        r, kind = await request(p, prov)
        await settle()
    # The failed tune-in itself was the first failure; the tests make up the rest.
    report(f"reloads tested it in the background ({len(tests)} tests)",
           len(tests) == m.FailoverTuning.serve_down_after - 1)
    report("and it got marked down after failing them", p.is_channel_down(CH))
    report("the viewer kept the video all along", kind == 'channel_down')
    before = len(tests)
    r, kind = await request(p, prov)
    await settle()
    report("tests are not repeated faster than the retest interval", len(tests) == before)

    print("\nTest 5: the loop ends as soon as a background test passes")
    fresh()
    p = make_proxy()
    kills(p)
    p.loop_videos.pop(m.CARD_VIDEO, None)   # every account refusing at once is Round 18's burst card; this test is about a dead channel
    prov = FakeProvider()
    for a in ACCTS:
        prov.dead.add(a)
    await request(p, prov)
    p.portal_backoff_until = None
    p.portal_rate_limited = False
    prov.dead.clear()
    p._loop_tests.clear()
    r, kind = await request(p, prov)          # schedules a real health test
    with patched(prov):                       # ...which runs in the background
        await asyncio.sleep(0.2)
        await settle()
    r, kind = await request(p, prov)
    report("the channel works again, so the loop ends", kind == 'endlist')

    print("\nTest 6: provider outage")
    fresh()
    p = make_proxy()
    k = kills(p)
    p.loop_videos.pop(m.CARD_VIDEO, None)   # every account refusing at once is Round 18's burst card; this test is about a dead channel
    prov = FakeProvider()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE', 'THIRD'))
    probes = []

    async def dead_probe(ch):
        probes.append(ch)
        return False
    p.test_channel_health = dead_probe
    await p.check_provider_outage()
    report("nothing suspected, nothing checked", probes == [] and not p.provider_down())
    p._note_outage_failure(CH)
    report("one channel failing everywhere is not a suspicion", not p.outage_suspected)
    # A viewer is already on the channel-down video for CH.
    for a in ACCTS:
        prov.dead.add(a)
    r, kind = await request(p, prov)
    report("(a viewer is on the channel-down video)", kind == 'channel_down')
    p._note_outage_failure('OTHER ONE')
    report("a second channel failing everywhere is", p.outage_suspected)
    p.portal_backoff_until = None
    p.portal_rate_limited = False
    await p.check_provider_outage()
    report(f"checked on up to 3 accounts ({len(probes)} checks, on {set(probes)})",
           len(probes) == 3 and 'OTHER ONE' not in probes)
    report("all failed, so the provider is down", p.provider_down())
    report("/status says so", p._outage_status()['active'] and p._outage_status()['since'])
    r, kind = await request(p, prov)
    await settle()
    report("the channel-down viewer's loop ends, to switch to the right video", kind == 'endlist'
           and any('provider' in why for _, why in k))
    r, kind = await request(p, prov)
    report("tuning in again gets the provider-down video", kind == 'provider_down')
    prov.dead.clear()
    other = 'T1RIRVIgT05F.m3u8'                # OTHER ONE
    r2, kind2 = await request(p, prov, other)
    report("so does any other channel", kind2 == 'provider_down')
    probes.clear()
    await p.check_provider_outage()
    report("it is not checked again within the minute", probes == [])
    p._outage_next_check = 0
    await p.check_provider_outage()
    report("a minute later one account is tried", len(probes) == 1)

    async def ok_probe(ch):
        probes.append(ch)
        p._note_channel_ok(ch)
        return True
    p.test_channel_health = ok_probe
    p._outage_next_check = 0
    await p.check_provider_outage()
    report("the first answer ends the outage", not p.provider_down())
    r, kind = await request(p, prov)
    await settle()
    report("the provider-down viewer's next reload ends the loop", kind == 'endlist')
    r, kind = await request(p, prov)
    report("and the channel plays again", kind == 'playlist')

    print("\nTest 6b: a stream that is playing is left alone during an outage")
    p.outage_since = m.utcnow()
    r, kind = await request(p, prov)
    report("its reloads still get the real playlist", kind == 'playlist')
    p.outage_since = None

    print("\nTest 7: one dead channel is not an outage")
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE', 'THIRD'))
    p._last_good_channel = 'THIRD'
    asked = []

    async def third_ok(ch):
        asked.append(ch)
        return ch == 'THIRD'
    p.test_channel_health = third_ok
    p._note_outage_failure(CH)
    p._note_outage_failure('OTHER ONE')
    await p.check_provider_outage()
    report("the check uses the channel that last played, and it answers", asked == ['THIRD'])
    report("so no outage", not p.provider_down() and not p.outage_suspected)

    print("\nTest 7b: the checks cannot be fooled by one dead channel")
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE', 'THIRD', 'FOURTH'))
    p._note_channel_ok(CH)                     # CH played a moment ago...
    asked.clear()
    p.test_channel_health = third_ok
    p._note_outage_failure(CH)                 # ...and has just died everywhere
    p._note_outage_failure('OTHER ONE')
    await p.check_provider_outage()
    report(f"a channel that just failed is never the one checked (asked {asked})", CH not in asked)
    report("so a dead channel that used to play does not make an outage", not p.provider_down())
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE', 'THIRD', 'FOURTH'))
    asked.clear()

    async def all_dead(ch):
        asked.append(ch)
        return False
    p.test_channel_health = all_dead
    p._note_outage_failure(CH)
    p._note_outage_failure('OTHER ONE')
    await p.check_provider_outage()
    report(f"it is confirmed on two different channels ({asked})",
           len(asked) == 3 and set(asked) == {'THIRD', 'FOURTH'} and p.provider_down())
    st = p._outage_status()
    report("/status gives the start as an exact instant too",
           abs(st.get('since_epoch', 0) / 1000 - p.outage_since.timestamp()) < 1)
    asked.clear()
    for _ in range(2):
        p._outage_next_check = 0
        await p.check_provider_outage()
    report(f"while it lasts, each check tries a different channel ({asked})",
           len(asked) == 2 and asked[0] != asked[1])

    print("\nTest 7f: a channel playing during a check wins over the check")
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE', 'THIRD', 'FOURTH'))
    p.outage_since = m.utcnow()

    async def fails_while_other_plays(ch):
        p._note_channel_ok('FOURTH')          # a stream still playing reloads fine meanwhile
        return False
    p.test_channel_health = fails_while_other_plays
    await p.check_provider_outage()
    report("an outage that ended during the check is not started again", not p.provider_down())
    p._note_outage_failure(CH)
    p._note_outage_failure('OTHER ONE')
    p._outage_next_check = 0
    await p.check_provider_outage()
    report("nor is one confirmed while a channel is playing", not p.provider_down())

    print("\nTest 7g: a false alarm forgets the channels it suspected")
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE', 'THIRD', 'FOURTH'))
    p._note_outage_failure(CH)
    p._note_outage_failure('OTHER ONE')
    p._note_channel_ok('THIRD')                 # a tune-in works: no outage after all
    report(f"both can be checked again later ({p._probe_channels()})",
           CH in p._probe_channels() and 'OTHER ONE' in p._probe_channels())

    print("\nTest 7h: a stuck rate limit cannot hold an outage open")
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE'))
    asked.clear()
    p.test_channel_health = third_ok
    p.outage_since = m.utcnow()
    p.portal_rate_limited = True
    p.portal_backoff_until = m.utcnow() + m.timedelta(seconds=30)
    p.rate_limited_since = m.utcnow() - m.timedelta(seconds=m.FailoverTuning.rate_limit_max_seconds + 60)
    await p.check_provider_outage()
    report("the check gives up on an old rate limit and tries again", len(asked) == 1)

    print("\nTest 7i: a failing outage check is logged")
    fresh()
    p = make_proxy()
    logged = []

    class LogH(m.logging.Handler):
        def emit(self, rec): logged.append(rec.getMessage())

    async def broken():
        raise RuntimeError('boom')
    p.check_provider_outage = broken
    lh = LogH()
    m.logger.addHandler(lh)
    p.kick_outage_check()
    await settle()
    m.logger.removeHandler(lh)
    report("its error reaches the log", any('outage check' in x and 'boom' in x for x in logged))

    print("\nTest 7c: a rate limit's trial request is not used for checks")
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE', 'THIRD'))
    asked.clear()
    p.test_channel_health = all_dead
    p.portal_rate_limited = True
    p.portal_backoff_until = None              # the window has opened for one trial request
    p._note_outage_failure(CH)
    p._note_outage_failure('OTHER ONE')
    report("tune-ins refused during a rate limit raise no suspicion", not p.outage_suspected)
    p.outage_suspected = True
    await p.check_provider_outage()
    report("no outage check is sent while rate limited", asked == [] and not p.provider_down())
    p._schedule_loop_test(CH)
    await settle()
    report("and no channel-down test either", asked == [])

    print("\nTest 7d: two ingests of one channel when nothing plays")
    fresh()
    p = make_proxy()
    kills(p)
    p.loop_videos.pop(m.CARD_VIDEO, None)   # every account refusing at once is Round 18's burst card; this test is about a dead channel
    prov = FakeProvider()
    for a in ACCTS:
        prov.dead.add(a)
    # Each provider answer takes a moment, so the second ingest is waiting
    # its turn on the channel while the first finds nothing and ends it.
    class SlowResp:
        def __init__(self, inner): self.inner = inner
        async def __aenter__(self):
            await asyncio.sleep(0.15)
            return await self.inner.__aenter__()
        async def __aexit__(self, *a): return False

    class SlowSession(FakeSession):
        def get(self, url, **kw): return SlowResp(super().get(url, **kw))

    async def second():
        await asyncio.sleep(0.05)
        return await p.handle_hls_playlist(R(ENC, '10.0.0.2'))
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: SlowSession(prov)):
        r1, r2 = await asyncio.gather(p.handle_hls_playlist(R(ENC, '10.0.0.1')), second())
    k1, k2 = ['channel_down' if '/placeholder/channel_down/' in (x.text or '') else
              'endlist' if '#EXT-X-ENDLIST' in (x.text or '') else 'playlist' for x in (r1, r2)]
    report(f"both get the channel-down video ({k1}, {k2})", k1 == k2 == 'channel_down')
    report("and neither keeps an account or a stream entry",
           held(p) == [] and not any(k.endswith(CH) for k in p.active_streams))

    print("\nTest 7e: the outage check runs on its own")
    fresh()
    p = make_proxy()
    gate = asyncio.Event()
    runs = []

    async def slow_check():
        runs.append(1)
        await gate.wait()
    p.check_provider_outage = slow_check
    kick = getattr(p, 'kick_outage_check', None)
    if kick is None:
        report("the background loop does not wait for the outage check", False)
    else:
        t0 = time.monotonic()
        kick()
        kick()
        await settle()
        report("the background loop does not wait for the outage check",
               time.monotonic() - t0 < 0.5 and runs == [1])
        gate.set()
        await settle()
    report("video versions start from the clock, so old addresses never name a new video",
           p._video_gen >= int(time.time()) - 60)

    print("\nTest 8: pauses, rate limits and a provider that answers")
    fresh()
    p = make_proxy()
    p.channel_list = m.OrderedDict((c, 1) for c in (CH, 'OTHER ONE'))
    asked.clear()
    p.test_channel_health = third_ok
    p.portal_backoff_until = m.utcnow() + m.timedelta(seconds=30)
    await p.check_provider_outage()
    report("during a pause nothing is sent", asked == [])
    report("but an outage is suspected for when it lifts", p.outage_suspected)
    report("and a pause alone does not show the provider-down video", not p.provider_down())
    st = p._outage_status()
    report("/status shows it is being checked", st['checking'] and not st['active'])
    p._clear_portal_backoff()
    p.portal_backoff_until = m.utcnow() + m.timedelta(seconds=30)
    p.portal_rate_limited = True
    p.outage_suspected = False
    await p.check_provider_outage()
    report("a rate limit is never treated as an outage", not p.outage_suspected and asked == [])

    print("\nTest 9 / 10 / 12: the Settings API and old address")
    fresh()
    p = make_proxy()
    p.sec_login = 0
    p.sec_public_mode = 0
    tmp = Path(remove_at_exit(tempfile.mkdtemp(prefix='vidtest')))
    p.videos_dir = tmp / 'videos'
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    r = await c.get('/api/videos')
    j = await r.json()
    report("all three videos are listed as defaults",
           r.status == 200 and [(x['kind'], x['source']) for x in j['videos']]
           == [('channel_down', 'default'), ('provider_down', 'default'), ('reconnecting', 'default')],
           )
    r = await c.get('/api/videos/channel_down/preview')
    body = await r.read()
    report("the preview is an MP4 a browser can play",
           r.status == 200 and r.headers.get('Content-Type', '').startswith('video/mp4') and b'ftyp' in body[:64])
    r = await c.get('/api/videos/channel_down/preview', headers={'Range': 'bytes=0-99'})
    report("and it can be seeked (range requests)", r.status == 206)
    r = await c.get('/api/videos/..%2Fconfig/preview')
    report("an unknown video is not found", r.status == 404)
    r = await c.post('/api/videos/channel_down', data=b'x')
    report("an upload without the dashboard header is refused", r.status == 403)
    report("viewers may not use these", not any('/api/videos' in pth for _, pth in p.VIEWER_ALLOWED))
    r = await c.get('/placeholder/channel_down.m3u8')
    t = await r.text()
    report("the old channel-down address is the live loop",
           r.status == 200 and '#EXT-X-ENDLIST' not in t and '/placeholder/channel_down/' in t)
    v = p.loop_videos['channel_down']
    cur = v.current_seq()
    r = await c.get(f'/placeholder/channel_down/{v.gen}/{cur}.ts')
    report("the segment at the live edge is served", r.status == 200)
    r = await c.get(f'/placeholder/channel_down/{v.gen}/{cur + 500000}.ts')
    r2 = await c.get(f'/placeholder/channel_down/{v.gen}/0.ts')
    report("segments far from the live edge are not made on request (no CPU for nothing)",
           r.status == 404 and (cur < 20 or r2.status == 404))
    status = await (await c.get('/status')).json()
    report("/status carries provider_outage", 'provider_outage' in status
           and status['provider_outage']['active'] is False)

    if FF:
        src = tmp / 'mine.mp4'
        subprocess.run([FF, '-hide_banner', '-loglevel', 'error', '-y', '-f', 'lavfi', '-i',
                        'testsrc=size=640x360:rate=25:duration=5', '-c:v', 'libx264', str(src)],
                       check=True)
        old_gen = p.loop_videos['provider_down'].gen
        # A viewer is mid-loop on the old video when the new one arrives.
        old_video = p.loop_videos['provider_down']
        p.loop_viewers['9.9.9.9:X'] = m.LoopViewer('provider_down', 'X', old_video, time.monotonic())
        p._loop_gens[('provider_down', old_gen)] = old_video
        r = await c.post('/api/videos/provider_down', data=src.read_bytes(),
                         headers={**H, 'X-File-Name': 'my%20outage.mp4', 'Content-Type': 'video/mp4'})
        report("an upload is accepted and converted in the background", r.status == 202)
        r2 = await c.post('/api/videos/provider_down', data=b'xx', headers=H)
        report("a second upload while converting is refused", r2.status == 409)
        for _ in range(240):
            j = await (await c.get('/api/videos')).json()
            if j['videos'][1]['state'] != 'working':
                break
            await asyncio.sleep(0.25)
        info = j['videos'][1]
        report(f"it is now the provider-down video ({info['source']}, {info['seconds']} s, '{info['name']}')",
               info['source'] == 'custom' and info['state'] == 'ready' and info['name'] == 'my outage.mp4'
               and 4 <= info['seconds'] <= 5.1)
        nv = p.loop_videos['provider_down']
        report("it is a new version", nv.gen != old_gen and nv.source == 'custom')
        r = await c.get(f'/placeholder/provider_down/{old_gen}/{old_video.current_seq()}.ts')
        report("a viewer still on the old one keeps getting it", r.status == 200)
        r = await c.get('/api/videos/provider_down/preview')
        report("the preview is the new one", r.status == 200 and len(await r.read()) > 1000)
        bad = tmp / 'bad.bin'
        bad.write_bytes(b'not a video at all' * 100)
        r = await c.post('/api/videos/channel_down', data=bad.read_bytes(), headers=H)
        for _ in range(120):
            j = await (await c.get('/api/videos')).json()
            if j['videos'][0]['state'] != 'working':
                break
            await asyncio.sleep(0.25)
        info0 = j['videos'][0]
        report(f"a file that is not a video says so ({info0['error']!r})",
               info0['state'] == 'error' and 'video' in info0['error'] and info0['source'] == 'default')
        report("and the default stays in use", p.loop_videos['channel_down'].source == 'default')
        with patch.object(m, 'VIDEO_UPLOAD_MAX_BYTES', 1000):
            r = await c.post('/api/videos/channel_down', data=b'x' * 5000, headers=H)
        report("a file over the limit is refused", r.status == 413)
        gate2 = asyncio.Event()

        async def slow_body():
            yield b'\0' * 4096
            await gate2.wait()
            yield b'\0' * 4096
        first = asyncio.create_task(c.post('/api/videos/channel_down', data=slow_body(), headers=H))
        await asyncio.sleep(0.3)
        r2 = await c.post('/api/videos/channel_down', data=b'x' * 100, headers=H)
        report("an upload sent while another is still arriving is refused", r2.status == 409)
        gate2.set()
        r1 = await first
        for _ in range(120):
            j = await (await c.get('/api/videos')).json()
            if j['videos'][0]['state'] != 'working':
                break
            await asyncio.sleep(0.25)
        report("the first one is still the one converted", r1.status == 202 and j['videos'][0]['state'] == 'error')
        report("no half-written upload is left behind",
               not any((p.videos_dir / 'incoming').glob('*.upload')))
        r = await c.post('/api/videos/provider_down/reset', headers=H)
        j = await r.json()
        report("Use default puts the default back", r.status == 200 and j['video']['source'] == 'default'
               and p.loop_videos['provider_down'].source == 'default')
        report("and removes the custom files", not (p.videos_dir / 'custom' / 'provider_down').exists())

        print("\nTest 11: a file dropped in the videos folder")
        p.videos_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy(src, p.videos_dir / 'channel_down.mp4')
        await p._import_dropped_videos()
        report("becomes the channel-down video", p.loop_videos['channel_down'].source == 'custom')
        report("and is renamed so it is not imported again",
               not (p.videos_dir / 'channel_down.mp4').exists()
               and (p.videos_dir / 'channel_down.mp4.imported').exists())
    else:
        report("ffmpeg available for the upload tests", False)
    await c.close()

    print("\nTest 13: real ffmpeg plays the endless stream across loop points")
    if FF:
        here = os.path.dirname(os.path.abspath(__file__))
        r = subprocess.run([sys.executable, os.path.join(here, 'loop_stream_check.py'),
                            os.path.join(here, 'videos', 'provider_down'), '24', '12'],
                           capture_output=True, text=True, timeout=180)
        report("ingest and decode with no timestamp or continuity complaints",
               'RESULT OK' in r.stdout) or print(r.stdout[-1500:])
    else:
        report("ffmpeg available for the playback check", False)

    m.FailoverTuning.playlist_timeout = real_timeout
    m.FailoverTuning.refusal_hold_seconds = m.FailoverTuning.refusal_hold_seconds_saved
    shutil.rmtree(tmp, ignore_errors=True)
    fresh()
    print(f"\n{sum(results)}/{len(results)} passed")
    sys.exit(0 if all(results) else 1)


asyncio.run(main())
