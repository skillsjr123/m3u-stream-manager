"""
Replays the 2026-10-29 morning: from 07:15 to 09:41 the portal handed out good
playlists on six different accounts while the edge refused every SEGMENT in
them (HTTP 404, X-Panel-Reason AUTH_BAD_CREDENTIALS). The proxy only ever saw
the playlists, so it logged success; Emby retried each tune-in for ~50s and
gave up, and the viewer kept trying channel after channel.

The proxy now requests one segment from each new edge URL before handing the
playlist out. A refused segment is treated exactly like a refused playlist, so
the existing rotation and down-marking take over.

Covers:
  1. a healthy tune-in costs one segment request, and reloads cost none
  2. refused segments on one account rotate to an account that works
  3. refused segments everywhere: the viewer gets the message, not a spinner,
     and the channel is marked down
  4. segment_probe = 0 switches it off
  5. refusal that starts mid-stream is caught at the recheck and rotated around
  6. a probe that gets no answer never blocks a working playlist
  7. a down channel is not restored while its segments are still refused,
     and is restored once they work

Run from this folder:  python test_segment.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
m.FailoverTuning.smooth_timestamps = 0   # checks direct segment links; test_smooth.py covers /seg/
from test_serve import make_proxy, FakeProvider, FakeSession

CH = 'BIG TEN NETWORK HD'
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'
ACCTS = ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
         'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']


class T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class R:
    def __init__(self):
        self.match_info = {'channel': ENC}
        self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'
        self.transport = T()


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


class SilentSegments(FakeSession):
    """Segments never answer: the probe must not hold the playlist hostage."""
    def get(self, url, **kw):
        if url.split('?')[0].endswith('.ts'):
            self.p.segment_calls += 1

            class Ctx:
                async def __aenter__(s):
                    raise asyncio.TimeoutError()
                async def __aexit__(s, *a):
                    return False
            return Ctx()
        return super().get(url, **kw)


def patched(prov, session=FakeSession):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: session(prov))


async def request(p, prov, session=FakeSession):
    try:
        with patched(prov, session):
            r = await p.handle_hls_playlist(R())
            return r, is_outage_video(r)
    except m.web.HTTPFound as e:
        return e, True


def is_outage_video(r):
    """The outage video: a live playlist of /placeholder/ segments (it used to
    be a redirect to a fixed clip)."""
    return '/placeholder/' in (getattr(r, 'text', None) or '')


def segment_account(text):
    for acct in ACCTS:
        if f'/{acct}/' in text:
            return acct
    return None


async def main():
    ok = []

    print("\nTest 1: a healthy tune-in costs one segment request; reloads cost none")
    prov = FakeProvider()
    p = make_proxy()
    r, placeholder = await request(p, prov)
    ok.append(report("playlist served", not placeholder and r.text.startswith('#EXTM3U')))
    ok.append(report(f"one segment checked (got {prov.segment_calls})",
                     prov.segment_calls == 1))
    serve = p.channel_serves[CH]
    for _ in range(5):
        serve.last_served = None
        await request(p, prov)
    ok.append(report(f"five reloads later, still one (got {prov.segment_calls})",
                     prov.segment_calls == 1))

    print("\nTest 2: refused segments on one account rotate to one that works")
    prov2 = FakeProvider()
    prov2.seg_dead.add('ACCT0001')            # source 1: playlist fine, segments refused
    p2 = make_proxy()
    r2, placeholder2 = await request(p2, prov2)
    acct2 = segment_account(r2.text) if not placeholder2 else None
    ok.append(report("viewer got a playlist", not placeholder2))
    ok.append(report(f"its segments come from a working account (got {acct2})",
                     acct2 is not None and acct2 != 'ACCT0001'))
    ok.append(report("the refused account is no longer serving",
                     p2.channel_serves[CH].source is not None
                     and p2.channel_serves[CH].source.priority != 1))

    print("\nTest 3: refused segments everywhere - the 2026-10-29 morning")
    prov3 = FakeProvider()
    for a in ACCTS:
        prov3.seg_dead.add(a)
    p3 = make_proxy()
    r3, placeholder3 = await request(p3, prov3)
    ok.append(report("first tune-in gets the message, not a dead playlist",
                     placeholder3))
    for _ in range(m.FailoverTuning.serve_down_after + 2):
        s3 = p3.channel_serves.get(CH)
        if s3 is not None:
            s3.last_rotation = None
        p3.loop_viewers.clear()        # each attempt is a separate tune-in
        await request(p3, prov3)
    ok.append(report("channel marked down after repeated tune-ins",
                     p3.is_channel_down(CH)))
    before = prov3.segment_calls + prov3.resolve_calls
    r3b, placeholder3b = await request(p3, prov3)
    ok.append(report("and now answers instantly with no provider traffic",
                     placeholder3b and prov3.segment_calls + prov3.resolve_calls == before))

    print("\nTest 4: segment_probe = 0 switches it off")
    real_probe = m.FailoverTuning.segment_probe
    m.FailoverTuning.segment_probe = 0
    # The audio check (audio_fix) makes its own request when probing is off;
    # this case is about the probe alone.
    real_audio = getattr(m.FailoverTuning, 'audio_fix', 0)
    m.FailoverTuning.audio_fix = 0
    prov4 = FakeProvider()
    for a in ACCTS:
        prov4.seg_dead.add(a)
    p4 = make_proxy()
    r4, placeholder4 = await request(p4, prov4)
    ok.append(report("no segment requests made", prov4.segment_calls == 0))
    ok.append(report("playlist handed out as before (old behaviour)",
                     not placeholder4 and r4.text.startswith('#EXTM3U')))
    m.FailoverTuning.segment_probe = real_probe
    m.FailoverTuning.audio_fix = real_audio

    print("\nTest 5: refusal that starts mid-stream is caught at the recheck")
    prov5 = FakeProvider()
    p5 = make_proxy()
    await request(p5, prov5)
    serve5 = p5.channel_serves[CH]
    first = serve5.source.priority
    first_acct = ACCTS[first - 1]
    prov5.seg_dead.add(first_acct)            # the edge starts refusing it
    serve5.last_rotation = None
    await request(p5, prov5)
    ok.append(report("before the recheck is due, nothing changes",
                     serve5.source.priority == first))
    for k, (v, when) in list(p5._segment_verdicts.items()):
        p5._segment_verdicts[k] = (v, when - timedelta(
            seconds=m.FailoverTuning.segment_probe_recheck_seconds + 1))
    serve5.last_rotation = None
    r5, placeholder5 = await request(p5, prov5)
    s5 = p5.channel_serves.get(CH)
    ok.append(report("at the recheck it rotates off the refused account",
                     s5 is not None and s5.source is not None
                     and s5.source.priority != first))
    ok.append(report("and the viewer is still served from a working account",
                     not placeholder5 and segment_account(r5.text) not in (None, first_acct)))

    print("\nTest 6: a probe that gets no answer never blocks a working playlist")
    prov6 = FakeProvider()
    p6 = make_proxy()
    r6, placeholder6 = await request(p6, prov6, SilentSegments)
    ok.append(report("segment was tried", prov6.segment_calls >= 1))
    ok.append(report("playlist served anyway",
                     not placeholder6 and r6.text.startswith('#EXTM3U')))

    print("\nTest 7: no restore while segments are refused; restore once they work")
    # Reuse the channel test 3 marked down. The playlist answers fine, so a
    # playlist-only health check would call it WORKING and put viewers right
    # back on dead segments.
    p3.portal_backoff_until = None
    with patched(prov3):
        await p3.retest_down_channels()
    ok.append(report("still down while the edge refuses segments",
                     p3.is_channel_down(CH)))
    prov3.seg_dead.clear()                    # the provider fixes its edge
    p3._segment_verdicts.clear()              # time passes: old verdicts expire
    p3.portal_backoff_until = None
    for st in getattr(p3, 'down_channels', {}).values():
        if isinstance(st, dict) and 'last_tested' in st:
            st['last_tested'] = None
    with patched(prov3):
        await p3.retest_down_channels()
    ok.append(report("restored once segments are served again",
                     not p3.is_channel_down(CH)))
    r7, placeholder7 = await request(p3, prov3)
    ok.append(report("and it plays",
                     not placeholder7 and r7.text.startswith('#EXTM3U')))

    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
