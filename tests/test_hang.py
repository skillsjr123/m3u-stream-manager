"""
Replays the 2026-09-23 outage: the provider's edge node stopped answering, so
every resolve hung for the full timeout. Sources 1-4 all timed out on one
tune-in, the refusal detector never fired because its window is 10s and each
hang costs ~11s, and viewers spun ~55s before getting the placeholder. The
errors logged as a blank message because asyncio.TimeoutError stringifies to "".

Covers:
  1. hangs on two different accounts engage backoff (wider window)
  2. a tune-in during an outage gives up quickly instead of walking every account
  3. refusals still use their own, narrow window
  4. a reload does not queue behind another that is stuck in timeouts
  5. the shortened playlist_timeout
  6. a portal-wide hang does not kill a stream whose edge still works
  7. a hang that outlasts the stale window still ends the ingest

Run from this folder:  python test_hang.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os, time
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession

CH = 'BIG TEN NETWORK HD'
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'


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


class HangingProvider(FakeProvider):
    """Accounts in `hanging` never answer: the 2026-09-23 failure mode."""
    def __init__(self, delay=0.05):
        super().__init__()
        self.hanging = set()
        self.delay = delay


class HangingSession(FakeSession):
    def get(self, url, **kw):
        acct = self.p.account_of(url)
        resp = super().get(url, **kw)
        hang = acct in self.p.hanging
        delay = 0 if hang else getattr(self.p, 'delay', 0)

        class Maybe:
            async def __aenter__(s):
                if hang:
                    # A host that accepts the connection and never replies:
                    # aiohttp's own ClientTimeout ends it with a TimeoutError,
                    # which is what the proxy actually sees.
                    await asyncio.sleep(m.FailoverTuning.playlist_timeout)
                    raise asyncio.TimeoutError()
                await asyncio.sleep(delay)
                return resp
            async def __aexit__(s, *a):
                return False
        return Maybe()


def patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: HangingSession(prov))


async def tuned(prov):
    p = make_proxy()
    with patched(prov):
        await p.handle_hls_playlist(R())
    serve = p.channel_serves[CH]
    st = p.active_streams[serve.stream_key]
    st.confirm_from_emby(is_paused=False)
    serve.last_rotation = None
    return p, serve, st


async def main():
    ok = []
    # The real timeout is playlist_timeout seconds; shrink it so the test is
    # quick. The logic under test is unchanged.
    real_timeout = m.FailoverTuning.playlist_timeout
    m.FailoverTuning.playlist_timeout = 1

    print("\nTest 1: hangs on two accounts engage backoff")
    prov = HangingProvider()
    p, serve, st = await tuned(prov)
    for a in ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
              'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']:
        prov.hanging.add(a)
    started = time.monotonic()
    with patched(prov):
        r = await p.handle_hls_playlist(R())
    took = time.monotonic() - started
    ok.append(report("backoff engaged on hangs", p._in_portal_backoff()))
    ok.append(report(f"gave up quickly ({took:.1f}s, not one per account)", took < 4))
    ok.append(report("still answered (last good playlist)",
                     r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report("transport failures tracked separately",
                     len(p.transport_failures) >= 2 and len(p.portal_failures) == 0))

    print("\nTest 2: a fresh tune-in during the outage does not walk every account")
    prov2 = HangingProvider()
    for a in ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
              'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']:
        prov2.hanging.add(a)
    p2 = make_proxy()
    started = time.monotonic()
    try:
        with patched(prov2):
            r2 = await p2.handle_hls_playlist(R())
        placeholder = '/placeholder/' in (getattr(r2, 'text', None) or '')
    except m.web.HTTPFound:
        placeholder = True          # no last-good yet, so the placeholder is correct
    took = time.monotonic() - started
    ok.append(report(f"placeholder instead of an endless spin ({took:.1f}s)", took < 5))
    ok.append(report("viewer got the placeholder", placeholder))
    ok.append(report("backoff engaged for the next viewer too", p2._in_portal_backoff()))

    print("\nTest 3: refusals still use their own narrow window")
    prov3 = HangingProvider()
    p3, serve3, st3 = await tuned(prov3)
    prov3.dead.add('ACCT0001')           # a refusal, not a hang
    with patched(prov3):
        r = await p3.handle_hls_playlist(R())
    ok.append(report("one refusal does not engage backoff", not p3._in_portal_backoff()))
    ok.append(report("it rotated to a working account", serve3.rotations >= 1))
    ok.append(report("and is serving", r.status == 200))

    print("\nTest 4: a reload does not queue behind one stuck in timeouts")
    prov4 = HangingProvider()
    p4, serve4, st4 = await tuned(prov4)
    for a in ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
              'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']:
        prov4.hanging.add(a)
    m.FailoverTuning.lock_wait_seconds = 1
    with patched(prov4):
        slow = asyncio.create_task(p4.handle_hls_playlist(R()))
        await asyncio.sleep(0.2)          # let it take the lock and start hanging
        started = time.monotonic()
        second = await p4.handle_hls_playlist(R())
        waited = time.monotonic() - started
        await slow
    ok.append(report(f"second reload answered without queueing ({waited:.1f}s)", waited < 2))
    ok.append(report("and got a playlist", second.status == 200
                     and second.text.startswith('#EXTM3U')))

    print("\nTest 5: defaults")
    ok.append(report(f"playlist_timeout is 6 (got {real_timeout})", real_timeout == 6))
    ok.append(report(f"transport_backoff_window is 60 "
                     f"(got {m.FailoverTuning.transport_backoff_window})",
                     m.FailoverTuning.transport_backoff_window == 60))

    print("\nTest 6: a portal-wide hang does not kill a playing stream")
    # 2026-10-04: the portal timed out on every account for hours while the
    # edge nodes were fine - TBS played nearly three hours on a cached edge
    # URL. Ending those ingests at the 90s stale limit put viewers into a
    # black-screen restart loop, so hangs now get a much longer stale window.
    prov5 = HangingProvider()
    p5, serve5, st5 = await tuned(prov5)
    for a in ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
              'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']:
        prov5.hanging.add(a)                       # portal gone, edge fine
    serve5.edge_url = None
    serve5.last_good_time = m.utcnow() - timedelta(seconds=120)
    try:
        with patched(prov5):
            r = await p5.handle_hls_playlist(R())
        ended = '#EXT-X-ENDLIST' in r.text
        placeholder = False
    except m.web.HTTPFound:
        ended, placeholder = False, True
    ok.append(report("still serving the last good playlist at 120s",
                     not placeholder and not ended and r.text.startswith('#EXTM3U')))
    ok.append(report("the hang was recorded as a hang, not a refusal",
                     p5.channel_serves[CH].saw_hang
                     and not p5.channel_serves[CH].saw_refusal))
    ok.append(report("and the channel was NOT marked down on hangs alone",
                     not p5.is_channel_down(CH)))

    print("\nTest 7: but a hang that outlasts the window does end the ingest")
    serve5.last_good_time = m.utcnow() - timedelta(
        seconds=m.FailoverTuning.playlist_stale_seconds_hang + 30)
    serve5.last_rotation = None
    try:
        with patched(prov5):
            await p5.handle_hls_playlist(R())      # grace reload
            serve5.last_rotation = None
            r = await p5.handle_hls_playlist(R())
        ended = '#EXT-X-ENDLIST' in r.text
    except m.web.HTTPFound:
        ended = False
    ok.append(report(f"ended after {m.FailoverTuning.playlist_stale_seconds_hang}s "
                     f"of nobody answering", ended))

    m.FailoverTuning.playlist_timeout = real_timeout
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
