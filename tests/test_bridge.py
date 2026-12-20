"""
The reconnecting card: while a playing channel is on hold, the media server is
sent a short card made to match the channel (size, frame rate, program and
track numbers), with its clock carrying on from the live picture, instead of
the same stale playlist that froze the picture for 47s on 2026-12-16 07:45.

Uses real ffmpeg (M3U_FFMPEG, or imageio_ffmpeg's).
Run from this folder:  python test_bridge.py
"""
import asyncio, os, re, subprocess, sys, tempfile, time
from tempclean import remove_at_exit
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
sys.argv = ['t']
if not os.environ.get('M3U_FFMPEG'):
    try:
        import imageio_ffmpeg
        os.environ['M3U_FFMPEG'] = imageio_ffmpeg.get_ffmpeg_exe()
    except ImportError:
        import shutil
        os.environ['M3U_FFMPEG'] = shutil.which('ffmpeg') or ''
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy


class ts:
    """The few helpers this shares with test_smooth.py (importing it runs it)."""
    class Resp:
        def __init__(self, status, body):
            self.status, self._b, self.headers = status, body, {}

        async def read(self):
            return self._b

        @property
        def content(self):
            return self

        async def iter_chunked(self, n):
            yield self._b

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class SegSession:
        segs = {}

        def __init__(self, *a, **k):
            pass

        def get(self, url, **kw):
            return ts.Resp(200, self.segs[url]) if url in self.segs else ts.Resp(404, b'')

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class Req:
        def __init__(self, token):
            self.match_info = {'token': token}
            self.headers = {}

    @staticmethod
    def playlist(seq, n=3, tag='a'):
        lines = ['#EXTM3U', '#EXT-X-VERSION:3', f'#EXT-X-MEDIA-SEQUENCE:{seq}', '#EXT-X-TARGETDURATION:3']
        for i in range(seq, seq + n):
            lines += ['#EXTINF:2.0,', f'/hlsr/TOK/ACCOUNT1/1/{tag}{i}.ts']
        return '\n'.join(lines) + '\n'

    @staticmethod
    def seg_urls(body):
        return [l for l in body.splitlines() if l and not l.startswith('#')]

    @staticmethod
    async def get_seg(p, line):
        token = line[len('/seg/'):-len('.ts')]
        with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
            return await p.handle_segment(ts.Req(token))

FF = os.environ['M3U_FFMPEG']
CH = 'ABC 13 GRAND RAPIDS'
W = 1 << 33
TMP = Path(remove_at_exit(tempfile.mkdtemp(prefix='bridge')))
EDGE_URL = 'http://edge.example/live/ACCOUNT1/1/2.m3u8?token=x'
results = []


def report(label, ok, detail=''):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}{'' if ok or detail == '' else f'  -> {detail}'}")
    results.append(bool(ok))
    return ok


def make_live(folder: Path, vcodec=('-c:v', 'libx264', '-profile:v', 'main'), n=6):
    """A provider-like feed: 720p 59.94, AAC stereo, program 3, PMT 0x30,
    video 0x31, audio 0x34; 2 s segments, timestamps carrying on between them."""
    folder.mkdir(parents=True, exist_ok=True)
    subprocess.run([FF, '-hide_banner', '-loglevel', 'error', '-y',
                    '-f', 'lavfi', '-i', 'testsrc2=s=1280x720:r=60000/1001',
                    '-f', 'lavfi', '-i', 'sine=r=48000', '-t', str(2.002 * n + 1),
                    *vcodec, '-g', '120', '-keyint_min', '120', '-sc_threshold', '0',
                    '-c:a', 'aac', '-ac', '2', '-ar', '48000',
                    '-streamid', '0:0x31', '-streamid', '1:0x34',
                    '-f', 'segment', '-segment_time', '2.002', '-segment_format', 'mpegts',
                    '-segment_format_options', 'mpegts_pmt_start_pid=0x30:mpegts_service_id=3',
                    '-reset_timestamps', '0', str(folder / 'a%d.ts')], check=True)
    return [(folder / f'a{i}.ts').read_bytes() for i in range(n)]


def info(data: bytes) -> str:
    f = TMP / f'probe{time.monotonic_ns()}.ts'
    f.write_bytes(data)
    return subprocess.run([FF, '-hide_banner', '-i', str(f)], capture_output=True, text=True).stderr


def card_lines(body):
    return [l for l in body.splitlines() if l.startswith('/seg/')]


def media_seq(body):
    return int(re.search(r'#EXT-X-MEDIA-SEQUENCE:(\d+)', body).group(1))


async def until(cond, secs=60):
    end = time.monotonic() + secs
    while time.monotonic() < end:
        if cond():
            return True
        await asyncio.sleep(0.1)
    return False


def setup_proxy():
    m.FailoverTuning.mark_feed_restarts = 1
    m.FailoverTuning.smooth_timestamps = 1
    m.FailoverTuning.audio_fix = 0
    m.FailoverTuning.hold_card = 1
    p = make_proxy()
    p.default_videos_dir = Path(__file__).resolve().parent.parent / 'videos'
    serve = m.ChannelServe(CH)
    serve.source = p.get_source_by_priority(1)
    p.channel_serves[CH] = serve
    return p, serve


async def play_live(p, serve, live, first=100, tag='a', count=3):
    body = await p._rewrite_for(serve, ts.playlist(first, n=count, tag=tag), EDGE_URL)
    serve.record_good(body)
    lines = ts.seg_urls(body)
    for i, l in enumerate(lines):
        ts.SegSession.segs[f'http://edge.example/hlsr/TOK/ACCOUNT1/1/{tag}{first + i}.ts'] = live[i % len(live)]
    outs = [await ts.get_seg(p, l) for l in lines]
    return body, outs


class KindReq:
    def __init__(self, kind):
        self.match_info = {'kind': kind}
        self.headers = {}

    def get(self, k, d=None):
        return d


async def json_of(coro):
    import json
    r = await coro
    return json.loads(r.body)


def redness(seg: bytes) -> int:
    """The red level of the middle of a segment's first frame, 0 to 255."""
    f = TMP / f'red{time.monotonic_ns()}.ts'
    f.write_bytes(seg)
    out = subprocess.run([FF, '-hide_banner', '-loglevel', 'error', '-i', str(f), '-frames:v', '1',
                          '-vf', 'crop=iw/4:ih/4,scale=1:1', '-f', 'rawvideo', '-pix_fmt', 'rgb24', '-'],
                         capture_output=True).stdout
    return out[0] if out else -1


async def main():
    live = make_live(TMP / 'live')

    print("\nTest 1: reading the program and tracks of a segment")
    prog = m.TsProgram.parse(live[0])
    report("program, PMT, video and audio tracks found", prog == {
        'program': 3, 'pmt_pid': 0x30, 'video_pid': 0x31, 'video_type': 0x1B,
        'audio_pid': 0x34, 'audio_type': 0x0F}, prog)
    report("nothing found in bytes that are not MPEG-TS", m.TsProgram.parse(b'not a segment' * 50) is None)

    print("\nTest 2: the channel's format")
    fmt = await m.probe_card_format(live[0])
    report("size, frame rate, profile, audio and tracks", fmt is not None and (
        fmt.width, fmt.height, fmt.fps, fmt.profile, fmt.rate, fmt.channels,
        fmt.program, fmt.pmt_pid, fmt.video_pid, fmt.audio_pid) ==
        (1280, 720, '60000/1001', 'main', 48000, 2, 3, 0x30, 0x31, 0x34), fmt)
    mpeg2 = make_live(TMP / 'mpeg2', vcodec=('-c:v', 'mpeg2video'), n=1)
    report("a channel that is not H.264 gets no card", await m.probe_card_format(mpeg2[0]) is None)

    print("\nTest 3: the card is built to match")
    master = Path(__file__).resolve().parent.parent / 'videos' / 'reconnecting' / 'master.mp4'
    card = await m.build_bridge_card(master, fmt)
    report("a looping card", isinstance(card, m.LoopVideo) and card.count == 2, card)
    seg0 = card.segment(0)
    report("same program and tracks as the channel", m.TsProgram.parse(seg0) == prog, m.TsProgram.parse(seg0))
    i0 = info(seg0)
    report("same size and frame rate", '1280x720' in i0 and '59.94 fps' in i0, i0[-400:])
    report("H.264 Main and AAC 48 kHz stereo", 'h264 (Main)' in i0 and '48000 Hz, stereo' in i0)
    report("about 4 seconds a loop", abs(card.loop_seconds - 4.004) < 0.05, card.loop_seconds)

    print("\nTest 4: a channel that plays gets its card ready in the background")
    p, serve = setup_proxy()
    with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
        body1, outs = await play_live(p, serve, live)
    report("live segments served", all(r.status == 200 for r in outs))
    ready = await until(lambda: p._bridge_card(serve) is not None)
    report("card ready", ready)
    live_gen = serve.feed_gen
    live_end = serve.ts_gens[live_gen]['end']
    next_seq = serve.out_next

    print("\nTest 5: on hold, the playlist goes on with the card")
    serve.refusal_hold_since = m.utcnow()
    hb = p._bridge_body(serve)
    report("a playlist is made", hb is not None)
    hb = hb or ''
    cards = [l for l in ts.seg_urls(hb) if l not in ts.seg_urls(body1)]
    report("the live window is kept", all(l in hb for l in ts.seg_urls(body1)))
    report("one marked break before the card", hb.count('#EXT-X-DISCONTINUITY\n') == 1
           and hb.index('#EXT-X-DISCONTINUITY\n') > hb.index(ts.seg_urls(body1)[-1]))
    report(f"two card segments at once ({len(cards)})", len(cards) == 2)
    report("numbering carries on", media_seq(hb) == media_seq(body1) and serve.out_next == next_seq + 2)
    report("target duration fits the card", int(re.search(r'TARGETDURATION:(\d+)', hb).group(1)) >= 3)
    report("no end-of-stream tag", '#EXT-X-ENDLIST' not in hb)
    c0 = await ts.get_seg(p, cards[0])
    c1 = await ts.get_seg(p, cards[1])
    f0, _, _ = m.TsTime.scan(c0.body)
    f1, _, _ = m.TsTime.scan(c1.body)
    report("card's clock starts where the live picture stopped", f0 == live_end, (f0, live_end))
    report("and runs on", f1 is not None and 0 < (f1 - f0) % W < 2 * 90000 + 1000, (f1 - f0) % W if f1 else None)
    report("card bytes carry the channel's tracks", m.TsProgram.parse(c0.body) == prog)
    report("only the hold counts as one", p._bridge_body(m.ChannelServe('OTHER')) is None)

    print("\nTest 6: the card grows in real time, and the window slides")
    serve.bridge['since'] -= 5
    hb2 = p._bridge_body(serve)
    cards2 = [l for l in ts.seg_urls(hb2) if l.startswith('/seg/')]
    report("more card after 5 s", len(cards2) > len(ts.seg_urls(hb)), len(cards2))
    serve.bridge['since'] -= 60
    hb3 = p._bridge_body(serve)
    report("window stays short", len(ts.seg_urls(hb3)) <= m.ProxyBridge.WINDOW, len(ts.seg_urls(hb3)))
    report("live segments slid out, so the break is counted", '#EXT-X-DISCONTINUITY\n' not in hb3
           and '#EXT-X-DISCONTINUITY-SEQUENCE:' in hb3)
    report("media sequence moved on", media_seq(hb3) > media_seq(hb))
    last_card = card_lines(hb3)[-1]
    cl = await ts.get_seg(p, last_card)
    report("a later card segment is served", cl.status == 200)
    bridge_gen = serve.feed_gen
    bridge_end = serve.ts_gens[bridge_gen]['end']

    print("\nTest 7: the provider answers again: back to live, clock carried on")
    out_before = serve.out_next
    with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
        body4, outs4 = await play_live(p, serve, live, first=103, tag='a')
    report("the card is over", serve.bridge is None)
    report("numbering carries on after the card", media_seq(body4) == out_before)
    report("marked break before the live picture", body4.count('#EXT-X-DISCONTINUITY\n') == 1)
    report("live is a new generation after the card's", serve.ts_gens[serve.feed_gen]['prev'] == bridge_gen)
    fl, _, _ = m.TsTime.scan(outs4[0].body)
    report("live picks up exactly where the card ended", fl == bridge_end, (fl, bridge_end))

    print("\nTest 8: when there is no card, nothing changes")
    p2, s2 = setup_proxy()
    s2.last_good_body = body1
    s2.refusal_hold_since = m.utcnow()
    report("no card yet: no playlist from the card", p2._bridge_body(s2) is None)
    p3, s3 = setup_proxy()
    with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
        await play_live(p3, s3, live)
    await until(lambda: p3._bridge_card(s3) is not None)
    s3.refusal_hold_since = m.utcnow()
    m.FailoverTuning.hold_card = 0
    report("turned off in Settings", p3._bridge_body(s3) is None)
    m.FailoverTuning.hold_card = 1
    m.FailoverTuning.smooth_timestamps = 0
    report("needs Smooth feed restarts", p3._bridge_body(s3) is None)
    m.FailoverTuning.smooth_timestamps = 1
    p4, s4 = setup_proxy()
    with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
        await play_live(p4, s4, mpeg2)
    await asyncio.sleep(3)
    s4.refusal_hold_since = m.utcnow()
    report("a channel the card can't match keeps the old behaviour", p4._bridge_body(s4) is None)

    print("\nTest 9: the reload during a hold gets the card")
    p5, s5 = setup_proxy()
    with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
        await play_live(p5, s5, live)
    await until(lambda: p5._bridge_card(s5) is not None)
    s5.refusal_hold_since = m.utcnow() - timedelta(seconds=3)
    s5.last_failure_refused = True
    s5.saw_refusal = True

    async def nothing(serve):
        serve.saw_refusal = True
        return None
    p5._get_playlist_body = nothing
    r = await p5._serve_channel_playlist(CH, ts.Req(''))
    report("served with the card", r.status == 200 and '#EXT-X-DISCONTINUITY' in r.text
           and len(ts.seg_urls(r.text)) == len(ts.seg_urls(body1)) + 2, r.text[-300:])
    report("the hold does not count as the channel failing", CH not in p5.serve_failures)

    print("\nTest 10: ffmpeg plays live, card and live again without a hitch")
    p6, s6 = setup_proxy()
    with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
        b6, live6 = await play_live(p6, s6, live)
    await until(lambda: p6._bridge_card(s6) is not None)
    s6.refusal_hold_since = m.utcnow()
    served, shown = [], []
    for t in range(4):                      # the player reloads as the card grows
        if t:
            s6.bridge['since'] -= 2.002
        hb6 = p6._bridge_body(s6)
        for l in [l for l in ts.seg_urls(hb6) if l not in ts.seg_urls(b6)]:
            if l not in shown:
                shown.append(l)
                served.append((await ts.get_seg(p6, l)).body)
    with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
        _, back6 = await play_live(p6, s6, live, first=103, tag='a')
    folder = TMP / 'hls'
    folder.mkdir()
    lines = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:5', '#EXT-X-MEDIA-SEQUENCE:0']
    k = 0

    def add(data):
        nonlocal k
        (folder / f'{k}.ts').write_bytes(data)
        lines.extend(['#EXTINF:2.002,', f'{k}.ts'])
        k += 1
    for r_ in live6:
        add(r_.body)
    lines.append('#EXT-X-DISCONTINUITY')
    for data in served:
        add(data)
    lines.append('#EXT-X-DISCONTINUITY')
    for r_ in back6:
        add(r_.body)
    lines.append('#EXT-X-ENDLIST')
    (folder / 'list.m3u8').write_text('\n'.join(lines) + '\n')
    report(f"{len(served)} card segments in the run", len(served) >= 4)
    run = subprocess.run([FF, '-hide_banner', '-v', 'error', '-allowed_extensions', 'ALL',
                          '-i', str(folder / 'list.m3u8'), '-map', '0:v', '-copyts',
                          '-f', 'framecrc', '-'], capture_output=True, text=True)
    frames = [l.split(',') for l in run.stdout.splitlines() if l and not l.startswith('#')]
    pts = [int(f[2]) for f in frames]
    sizes = {f[4].strip() for f in frames}
    report("no errors", run.returncode == 0 and not run.stderr.strip(), run.stderr[-400:])
    report(f"one picture size throughout ({len(frames)} frames)", len(sizes) == 1 and len(frames) > 600, sizes)
    report("the clock never goes back", all(b > a for a, b in zip(pts, pts[1:])))
    gaps = [b - a for a, b in zip(pts, pts[1:])]
    # The splice lines the new part's earliest decode time up with the old
    # part's end, as every feed restart does, so B-frame reordering leaves
    # at most a two-frame (33 ms) pause at each join. Nothing more.
    joins = [(i, g) for i, g in enumerate(gaps) if g != 1]
    report("and pauses at most two frames, only at the two joins",
           max(gaps) <= 3 and len(joins) <= 2, joins)

    print("\nTest 11: the card is a video like the outage videos: preview, upload, default")
    p7, s7 = setup_proxy()
    p7.videos_dir = TMP / 'data_videos'
    p7._load_videos()
    kinds = {v['kind']: v for v in (await json_of(p7.handle_videos_list(None)))['videos']}
    rc = kinds.get('reconnecting') or {}
    report("listed with the outage videos, as the default", rc.get('label') == 'Reconnecting card'
           and rc.get('source') == 'default' and rc.get('seconds', 0) >= 2, rc)
    pv = await p7.handle_video_preview(KindReq('reconnecting'))
    report("it has a preview", getattr(pv, 'status', 0) == 200, pv)
    built = []
    real_build = m.build_bridge_card

    async def spy(master, fmt):
        built.append(Path(master))
        return await real_build(master, fmt)
    with patch.object(m, 'build_bridge_card', spy):
        with patch.object(m.aiohttp, 'ClientSession', ts.SegSession):
            await play_live(p7, s7, live)
        await until(lambda: p7._bridge_card(s7) is not None)
        old = p7._bridge_card(s7)
        report("first card made from the default", built and built[-1].parent == p7.default_videos_dir / 'reconnecting', built)
        red = TMP / 'red.mp4'
        subprocess.run([FF, '-hide_banner', '-loglevel', 'error', '-y', '-f', 'lavfi', '-i',
                        'color=c=red:s=640x360:r=30', '-t', '3', '-c:v', 'libx264', str(red)], check=True)
        await p7._convert_video('reconnecting', red, 'red.mp4', remove_source=False)
        rc = (await json_of(p7.handle_videos_list(None)))['videos']
        rc = next(v for v in rc if v['kind'] == 'reconnecting')
        report("an upload becomes the card in use", rc['source'] == 'custom' and rc['name'] == 'red.mp4', rc)
        ok = await until(lambda: p7._bridge_card(s7) not in (None, old))
        report("cards already made are made again from it", ok and built[-1].parent == p7.videos_dir / 'custom' / 'reconnecting', built)
        card = p7._bridge_card(s7)
        report("and still match the channel", card is not None and m.TsProgram.parse(card.segment(0)) == m.TsProgram.parse(live[0]))
        report("showing the uploaded picture", card is not None and redness(card.segment(0)) > 150, card and redness(card.segment(0)))
        custom_card = card
        r = await p7.handle_video_reset(KindReq('reconnecting'))
        ok = await until(lambda: p7._bridge_card(s7) not in (None, custom_card))
        report("Use default goes back to the default card", ok and built[-1].parent == p7.default_videos_dir / 'reconnecting'
               and redness(p7._bridge_card(s7).segment(0)) < 150, built[-1:])

    print(f"\n{sum(results)}/{len(results)} passed")
    return all(results)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
