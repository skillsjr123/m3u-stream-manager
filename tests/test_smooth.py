"""
Smooth feed restarts: segments go through /seg/, and a feed that restarts
with its clock at zero is shifted to carry on from where the old one stopped.

On 2026-12-14 a 407 and a fresh token restarted CBS EAST HD's feed; Emby's
ffmpeg (-copyts) then handed the Roku a clock jump from 0:11:30 to 22:01:13.
"""
import asyncio, os, sys
from datetime import datetime
from unittest.mock import patch
import importlib

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider

CH = 'CBS EAST HD'
W = 1 << 33
MAIN = open('aac/main.ts', 'rb').read()
LC = open('aac/lc.ts', 'rb').read()
results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))
    return ok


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


def stamps(buf):
    """Every PTS, DTS and PCR in order, read independently of the app."""
    vals = []
    for off in range(0, len(buf), 188):
        b = buf[off:off + 188]
        afc = (b[3] >> 4) & 3
        p = 4
        if afc in (2, 3):
            if b[4] and b[5] & 0x10:
                vals.append(('pcr', (b[6] << 25) | (b[7] << 17) | (b[8] << 9) | (b[9] << 1) | (b[10] >> 7)))
            p += 1 + b[4]
        if b[1] & 0x40 and b[p:p + 3] == b'\x00\x00\x01':
            f = b[p + 7] >> 6
            g = lambda i: (((b[i] >> 1) & 7) << 30) | (b[i + 1] << 22) | ((b[i + 2] >> 1) << 15) | (b[i + 3] << 7) | (b[i + 4] >> 1)
            if f in (2, 3):
                vals.append(('pts', g(p + 9)))
            if f == 3:
                vals.append(('dts', g(p + 14)))
    return vals


def markers_ok(buf):
    for off in range(0, len(buf), 188):
        b = buf[off:off + 188]
        p = 4 + ((1 + b[4]) if (b[3] >> 4) & 3 in (2, 3) else 0)
        if b[1] & 0x40 and b[p:p + 3] == b'\x00\x00\x01':
            f = b[p + 7] >> 6
            for i in ([p + 9] if f == 2 else [p + 9, p + 14] if f == 3 else []):
                if not (b[i] & 1 and b[i + 2] & 1 and b[i + 4] & 1):
                    return False
    return True


class Resp:
    def __init__(self, status, data):
        self.status, self.data = status, data

    async def read(self):
        return self.data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class SegSession:
    segs = {}

    def __init__(self, *a, **k):
        pass

    def get(self, url, **kw):
        return Resp(200, self.segs[url]) if url in self.segs else Resp(404, b'')

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class Req:
    def __init__(self, token):
        self.match_info = {'token': token}
        self.headers = {}


def playlist(seq, n=3, tag='a'):
    lines = ['#EXTM3U', '#EXT-X-VERSION:3', f'#EXT-X-MEDIA-SEQUENCE:{seq}', '#EXT-X-TARGETDURATION:3']
    for i in range(seq, seq + n):
        lines += ['#EXTINF:2.0,', f'/hlsr/TOK/ACCOUNT1/1/{tag}{i}.ts']
    return '\n'.join(lines) + '\n'


EDGE_URL = 'http://edge.example/live/ACCOUNT1/1/2.m3u8?token=x'


def seg_urls(body):
    return [l for l in body.splitlines() if l and not l.startswith('#')]


async def get_seg(p, line):
    token = line[len('/seg/'):-len('.ts')]
    with patch.object(m.aiohttp, 'ClientSession', SegSession):
        return await p.handle_segment(Req(token))


async def main():
    print("\nTest 1: reading the clock")
    s0 = segment(1_455_014_000)
    first, last, step = m.TsTime.scan(s0)
    vals = stamps(s0)
    report("earliest is the first DTS", first == 1_455_014_000)
    report("latest is the highest PTS", last == max(v for k, v in vals if k == 'pts'))
    report("frame step found", step == 1501)

    print("\nTest 2: shifting")
    off = 123_456_789
    s1 = m.TsTime.shift(s0, off)
    v0, v1 = stamps(s0), stamps(s1)
    report("same number of timestamps", len(v0) == len(v1) and len(v0) > 300)
    report("every PTS, DTS and PCR moved by the offset", all(k0 == k1 and (a + off) % W == b for (k0, a), (k1, b) in zip(v0, v1)))
    report("marker bits intact", markers_ok(s1))
    changed = [i for i in range(len(s0)) if s0[i] != s1[i]]
    allowed = set()
    for off_p in range(0, len(s0), 188):
        b = s0[off_p:off_p + 188]
        p = 4
        if (b[3] >> 4) & 3 in (2, 3):
            if b[4] and b[5] & 0x10:
                allowed |= set(range(off_p + 6, off_p + 11))
            p += 1 + b[4]
        if b[1] & 0x40 and b[p:p + 3] == b'\x00\x00\x01':
            allowed |= set(range(off_p + p + 9, off_p + p + 19))
    report("nothing else in the segment changed", set(changed) <= allowed)
    report("zero offset returns the same bytes", m.TsTime.shift(s0, 0) is s0)

    print("\nTest 3: the clock wraps at 2^33 like the format does")
    near = segment(W - 1501 * 10)
    sh = m.TsTime.shift(near, 1501 * 20)
    report("values past the top wrap to small numbers", all(v < 1501 * 200 for _, v in stamps(sh)))
    f2, l2, _ = m.TsTime.scan(near)
    report("a wrap inside a segment keeps earliest and latest right", f2 == W - 1501 * 10 and l2 < 1501 * 200)

    print("\nTest 4: a real provider segment")
    fr, lr, sr = m.TsTime.scan(LC)
    report("clock read", fr is not None and lr is not None)
    there = m.TsTime.shift(LC, 5_000_000)
    back = m.TsTime.shift(there, W - 5_000_000)
    report("shift and shift back gives the original bytes", back == LC)
    report("same size", len(there) == len(LC))

    print("\nTest 5: a feed restart is carried on smoothly")
    m.FailoverTuning.mark_feed_restarts = 1
    m.FailoverTuning.smooth_timestamps = 1
    m.FailoverTuning.audio_fix = 0
    p = make_proxy()
    serve = m.ChannelServe(CH)
    serve.source = p.get_source_by_priority(1)
    p.channel_serves[CH] = serve
    old_start = int(16170.159 * 90000)       # where the CBS feed was on 2026-12-14
    body1 = await p._rewrite_for(serve, playlist(1679, tag='a'), EDGE_URL)
    lines1 = seg_urls(body1)
    report("segments point at /seg/ on the proxy", lines1 and all(l.startswith('/seg/') for l in lines1))
    gen1 = serve.feed_gen
    for i, l in enumerate(lines1):
        SegSession.segs[f'http://edge.example/hlsr/TOK/ACCOUNT1/1/a{1679 + i}.ts'] = segment(old_start + i * 180_000)
    outs = [await get_seg(p, l) for l in lines1]
    report("old feed served unchanged", all(r.status == 200 for r in outs)
           and outs[0].body == SegSession.segs['http://edge.example/hlsr/TOK/ACCOUNT1/1/a1679.ts'])
    old_end = serve.ts_gens[gen1]['end']
    report("old feed's end remembered", old_end is not None and old_end > old_start + 2 * 180_000)

    body2 = await p._rewrite_for(serve, playlist(0, tag='b'), EDGE_URL)
    lines2 = seg_urls(body2)
    report("restart marked with a discontinuity", '#EXT-X-DISCONTINUITY' in body2)
    report("new feed is a new generation", serve.feed_gen != gen1 and serve.ts_gens[serve.feed_gen]['prev'] == gen1)
    for i in range(3):
        SegSession.segs[f'http://edge.example/hlsr/TOK/ACCOUNT1/1/b{i}.ts'] = segment(4500 + i * 180_000)
    with patch.object(m.logger, 'info') as logged:
        r0 = await get_seg(p, lines2[0])
    msgs = ' '.join(str(c.args[0]) for c in logged.call_args_list)
    f_new, _, _ = m.TsTime.scan(r0.body)
    report("new feed's first frame lands right after the old feed's last", f_new == old_end)
    report("logged once, in words", "new feed's clock starts" in msgs and 'behind' in msgs and 'shifting it +4:29' in msgs)
    r1 = await get_seg(p, lines2[1])
    f1, _, _ = m.TsTime.scan(r1.body)
    report("later segments get the same shift", f1 == (old_end + 180_000) % W)
    report("marker bits intact after a real shift", markers_ok(r0.body))

    print("\nTest 6: an old-feed segment asked for late keeps its own clock")
    late = await get_seg(p, lines1[2])
    report("unchanged", late.body == SegSession.segs['http://edge.example/hlsr/TOK/ACCOUNT1/1/a1681.ts'])

    print("\nTest 7: a new feed that already carries on is left alone")
    serve2 = m.ChannelServe('NBC 4 METRO')
    serve2.source = p.get_source_by_priority(1)
    p.channel_serves['NBC 4 METRO'] = serve2
    b1 = await p._rewrite_for(serve2, playlist(500, tag='c'), EDGE_URL)
    for i, l in enumerate(seg_urls(b1)):
        SegSession.segs[f'http://edge.example/hlsr/TOK/ACCOUNT1/1/c{500 + i}.ts'] = segment(9_000_000 + i * 180_000)
        await get_seg(p, l)
    end2 = serve2.ts_gens[serve2.feed_gen]['end']
    b2 = await p._rewrite_for(serve2, playlist(3, tag='d'), EDGE_URL)
    SegSession.segs['http://edge.example/hlsr/TOK/ACCOUNT1/1/d3.ts'] = segment(end2 + 3 * 90000)
    r = await get_seg(p, seg_urls(b2)[0])
    report("restart still marked", '#EXT-X-DISCONTINUITY' in b2)
    report("clock 3 s on from the old one: not shifted", r.body == SegSession.segs['http://edge.example/hlsr/TOK/ACCOUNT1/1/d3.ts'])

    print("\nTest 8: the audio fix still works through /seg/")
    serve3 = m.ChannelServe('BIG TEN NETWORK HD')
    serve3.source = p.get_source_by_priority(1)
    p.channel_serves['BIG TEN NETWORK HD'] = serve3
    m.FailoverTuning.audio_fix = 1
    p._audio_fix['BIG TEN NETWORK HD'] = (True, m.utcnow())
    b3 = await p._rewrite_for(serve3, playlist(10, n=1, tag='e'), EDGE_URL)
    SegSession.segs['http://edge.example/hlsr/TOK/ACCOUNT1/1/e10.ts'] = MAIN
    r3 = await get_seg(p, seg_urls(b3)[0])
    report("relabeled segment, first feed not shifted", r3.body == LC)
    m.FailoverTuning.audio_fix = 0

    print("\nTest 9: only URLs the proxy issued are fetched")
    tok = lines1[0][len('/seg/'):-len('.ts')]
    raw, _, sig = tok.rpartition('.')
    with patch.object(m.aiohttp, 'ClientSession', SegSession):
        bad = await p.handle_segment(Req(raw + '.' + '0' * len(sig)))
        forged = await p.handle_segment(Req(m.base64.urlsafe_b64encode(b'["http://169.254.169.254/x","CBS EAST HD",1,0]').decode().rstrip('=') + '.' + sig))
    report("bad signature refused", bad.status == 404)
    report("forged token refused", forged.status == 404)
    missing = await get_seg(p, '/seg/' + p._seg_token('http://edge.example/gone.ts', CH, serve.feed_gen, False) + '.ts')
    report("an edge refusal passes through", missing.status == 404)

    print("\nTest 10: turned off")
    m.FailoverTuning.smooth_timestamps = 0
    serve4 = m.ChannelServe('FOX 2 METRO')
    serve4.source = p.get_source_by_priority(1)
    b4 = await p._rewrite_for(serve4, playlist(1, tag='f'), EDGE_URL)
    report("segments go straight to the provider", all(l.startswith('http://edge.example/') for l in seg_urls(b4)))
    m.FailoverTuning.smooth_timestamps = 1

    await p.stop_background()
    print(f"\n{sum(results)}/{len(results)} passed")


asyncio.run(main())
