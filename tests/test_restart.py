"""
Replays 2026-12-13 NBC 4 METRO. Source 6 refused the channel (HTTP 407) at
20:17, 20:23 and 20:35. Each time the proxy got a fresh token on the same
account, the provider started a new session, and the playlist went back to
sequence 0 with timestamps from 0. Emby passed a 350s backwards jump to a Roku
(stall, 36%), then its hardware transcode died reconfiguring (stuck at 33%).

Covers:
  1. playlist numbering keeps counting across a feed restart, with
     #EXT-X-DISCONTINUITY before the first new segment
  2. the tag leaves with its segment and EXT-X-DISCONTINUITY-SEQUENCE takes over
  3. an account switch is a restart even when the numbers happen to line up
  4. a new ingest after a long gap passes the provider's numbers through
  5. mark_feed_restarts = 0 and master playlists are left alone
  6. a second refusal soon after a fresh token moves to another account
  7. refusal_repeat_minutes = 0 keeps the old behaviour

Run from this folder:  python test_restart.py
"""
import asyncio, os, re, sys
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession

CH = 'BIG TEN NETWORK HD'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


def pl(seq, tag='a', n=3, extra=''):
    lines = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:5',
             f'#EXT-X-MEDIA-SEQUENCE:{seq}']
    if extra:
        lines.append(extra)
    for i in range(seq, seq + n):
        lines += ['#EXTINF:4.0,', f'http://edge/{tag}/{i}.ts']
    return '\n'.join(lines) + '\n'


def media_seq(body):
    mm = re.search(r'#EXT-X-MEDIA-SEQUENCE:(\d+)', body)
    return int(mm.group(1)) if mm else None


def dseq(body):
    mm = re.search(r'#EXT-X-DISCONTINUITY-SEQUENCE:(\d+)', body)
    return int(mm.group(1)) if mm else 0


def numbered(body):
    """{segment uri: (media sequence number, discontinuity number)}"""
    out, n, d = {}, media_seq(body), dseq(body)
    for l in body.splitlines():
        if l == '#EXT-X-DISCONTINUITY':
            d += 1
        elif l and not l.startswith('#'):
            out[l] = (n, d)
            n += 1
    return out


class Src:
    def __init__(self, p): self.priority = p


def run_seq(p, serve, body, src=None):
    if src is not None:
        serve.source = Src(src)
    return p._continue_sequence(serve, body)


async def main():
    ok = []
    p = make_proxy()

    print("\nTest 1: a restart keeps counting and marks the break")
    s = m.ChannelServe(CH)
    s.source = Src(6)
    b1 = run_seq(p, s, pl(121))
    ok.append(report("first playlist passed through unchanged", b1 == pl(121)))
    b2 = run_seq(p, s, pl(122))
    ok.append(report("normal advance unchanged", b2 == pl(122)))
    b3 = run_seq(p, s, pl(0, 'b'))
    ok.append(report(f"numbering continues after the restart (got {media_seq(b3)}, want 125)",
                     media_seq(b3) == 125))
    lines = b3.splitlines()
    i = lines.index('#EXT-X-DISCONTINUITY') if '#EXT-X-DISCONTINUITY' in lines else -1
    ok.append(report("discontinuity tag sits right above the first new #EXTINF",
                     i > 0 and lines[i + 1].startswith('#EXTINF')
                     and lines[i + 2] == 'http://edge/b/0.ts'))
    ok.append(report("no discontinuity-sequence yet", dseq(b3) == 0))
    b3b = run_seq(p, s, pl(0, 'b'))
    ok.append(report("same playlist reloaded gives the same answer", b3b == b3))

    print("\nTest 2: the tag slides out with its segment")
    b4 = run_seq(p, s, pl(0, 'b', n=4))
    ok.append(report("still tagged while that segment is in the window",
                     '#EXT-X-DISCONTINUITY\n' in b4 and dseq(b4) == 0 and media_seq(b4) == 125))
    b5 = run_seq(p, s, pl(3, 'b'))
    ok.append(report("gone once it has left, with DISCONTINUITY-SEQUENCE:1",
                     '#EXT-X-DISCONTINUITY\n' not in b5 and dseq(b5) == 1 and media_seq(b5) == 128))
    # Every segment keeps one number and one discontinuity number across reloads.
    seen, consistent = {}, True
    for b in (b1, b2, b3, b4, b5):
        for uri, v in numbered(b).items():
            if seen.setdefault(uri, v) != v:
                consistent = False
    ok.append(report("each segment keeps the same numbers on every reload", consistent))
    order = [v for _, v in sorted(seen.items(), key=lambda kv: kv[1])]
    ok.append(report("numbers never go backwards",
                     [x for x, _ in order] == sorted(x for x, _ in order)
                     and len({x for x, _ in order}) == len(order)))

    print("\nTest 3: another account is a restart even with matching numbers")
    s3 = m.ChannelServe(CH)
    run_seq(p, s3, pl(121), src=6)
    b = run_seq(p, s3, pl(121, 'c'), src=2)
    ok.append(report(f"renumbered to 124 with a tag (got {media_seq(b)})",
                     media_seq(b) == 124 and '#EXT-X-DISCONTINUITY\n' in b))

    print("\nTest 4: a new ingest after a long gap starts clean")
    s4 = m.ChannelServe(CH)
    run_seq(p, s4, pl(121), src=6)
    run_seq(p, s4, pl(0, 'd'), src=6)
    s4.out_time = m.utcnow() - timedelta(seconds=p.SEQ_RESET_SECONDS + 5)
    b = run_seq(p, s4, pl(50, 'e'), src=6)
    ok.append(report("provider numbers passed through", b == pl(50, 'e')))

    print("\nTest 5: switched off, and master playlists")
    real = m.FailoverTuning.mark_feed_restarts
    m.FailoverTuning.mark_feed_restarts = 0
    s5 = m.ChannelServe(CH)
    s5.source = Src(6)
    async def no_fix(*a):
        return False
    with patch.object(p, '_needs_audio_fix', no_fix):
        await p._rewrite_for(s5, pl(121), 'http://edge/x.m3u8')
        bo = await p._rewrite_for(s5, pl(0, 'f'), 'http://edge/x.m3u8')
    ok.append(report("off: playlist goes back to 0 untouched",
                     media_seq(bo) == 0 and '#EXT-X-DISCONTINUITY\n' not in bo))
    m.FailoverTuning.mark_feed_restarts = real
    master = '#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nhttp://edge/v.m3u8\n'
    s6 = m.ChannelServe(CH)
    s6.source = Src(6)
    ok.append(report("master playlist untouched", run_seq(p, s6, master) == master))
    b = run_seq(p, s6, pl(10, extra='#EXT-X-DISCONTINUITY-SEQUENCE:4'))
    b = run_seq(p, s6, pl(0, 'g', extra='#EXT-X-DISCONTINUITY-SEQUENCE:0'))
    b = run_seq(p, s6, pl(3, 'g', extra='#EXT-X-DISCONTINUITY-SEQUENCE:0'))
    ok.append(report("only one DISCONTINUITY-SEQUENCE line",
                     b.count('#EXT-X-DISCONTINUITY-SEQUENCE') == 1))

    print("\nTest 6: refused again soon after a fresh token - move accounts")
    p = make_proxy()
    prov = FakeProvider()
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(6)
    sess = lambda *a, **k: FakeSession(prov)
    with patch.object(m.aiohttp, 'ClientSession', sess):
        first = await p._get_playlist_body(serve)
        refusals = 1 + m.FailoverTuning.playlist_fetch_retries
        prov.transient_403 = refusals
        r1 = await p._get_playlist_body(serve)
        ok.append(report("first refusal: fresh token, same account",
                         r1 is not None and serve.source.priority == 6
                         and serve.refusal_refreshed_at is not None))
        serve.refusal_refreshed_at = m.utcnow() - timedelta(minutes=6)
        prov.transient_403 = refusals
        r2 = await p._get_playlist_body(serve)
        ok.append(report(f"second refusal 6 min later: moved off source 6 "
                         f"(now {serve.source.priority})",
                         r2 is not None and serve.source.priority != 6))
        ok.append(report("the new account starts with a clean slate",
                         serve.refusal_refreshed_at is None))
        ok.append(report(f"and the playlist keeps counting with a break "
                         f"({media_seq(first)} -> {media_seq(r2)})",
                         media_seq(r2) > media_seq(first) and '#EXT-X-DISCONTINUITY\n' in r2))

        print("\nTest 6b: a refusal long after the last fresh token is a first refusal")
        now_src = serve.source.priority
        serve.refusal_refreshed_at = m.utcnow() - timedelta(
            minutes=m.FailoverTuning.refusal_repeat_minutes + 1)
        serve.last_rotation = m.utcnow() - timedelta(minutes=10)
        prov.transient_403 = refusals
        await p._get_playlist_body(serve)
        ok.append(report("stayed on the same account", serve.source.priority == now_src))

    print("\nTest 7: refusal_repeat_minutes = 0 keeps the old behaviour")
    real = m.FailoverTuning.refusal_repeat_minutes
    m.FailoverTuning.refusal_repeat_minutes = 0
    p = make_proxy()
    prov = FakeProvider()
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(6)
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p._get_playlist_body(serve)
        for _ in range(2):
            prov.transient_403 = refusals
            await p._get_playlist_body(serve)
    ok.append(report("two refusals, still on source 6", serve.source.priority == 6))
    m.FailoverTuning.refusal_repeat_minutes = real

    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
