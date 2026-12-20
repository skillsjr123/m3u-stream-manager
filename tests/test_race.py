"""
Replays the 2026-09-22 11:17:34 race: two playlist reloads for one channel
landed on a failed account at the same moment, each ran its own probe, and the
channel rotated twice in 116ms (source 5 -> 11 -> 10), burning an extra account.

Also pins the starvation threshold, which was raised to 60s after a false
positive on MSNBC at 21:12: an ingest running behind the live edge pulls
several segments from one playlist and legitimately reloads ~33s later.

Run from this folder:  python test_race.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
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


def patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov))


class SlowProvider(FakeProvider):
    """Provider whose responses take a moment, so requests really do overlap."""
    def __init__(self, delay=0.05):
        super().__init__()
        self.delay = delay


class SlowSession(FakeSession):
    def get(self, url, **kw):
        resp = super().get(url, **kw)
        delay = getattr(self.p, 'delay', 0)

        class Slow:
            async def __aenter__(s):
                await asyncio.sleep(delay)
                return resp
            async def __aexit__(s, *a):
                return False
        return Slow()


def slow_patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: SlowSession(prov))


async def tuned(prov):
    p = make_proxy()
    with slow_patched(prov):
        await p.handle_hls_playlist(R())
    serve = p.channel_serves[CH]
    st = p.active_streams[serve.stream_key]
    st.confirm_from_emby(is_paused=False)
    serve.last_rotation = None
    return p, serve, st


async def main():
    ok = []

    print("\nTest 1: two concurrent reloads on a failed account rotate ONCE")
    prov = SlowProvider()
    p, serve, st = await tuned(prov)
    first = serve.source.priority
    prov.dead.add(ACCTS[first - 1])          # the serving account fails
    with slow_patched(prov):
        r1, r2 = await asyncio.gather(p.handle_hls_playlist(R()),
                                      p.handle_hls_playlist(R()))
    ok.append(report(f"exactly one rotation (got {serve.rotations})", serve.rotations == 1))
    ok.append(report("moved off the failed account", serve.source.priority != first))
    ok.append(report("both requests got a playlist",
                     r1.status == 200 and r2.status == 200
                     and r1.text.startswith('#EXTM3U') and r2.text.startswith('#EXTM3U')))
    ok.append(report("both got the SAME playlist", r1.text == r2.text))

    print("\nTest 2: four concurrent reloads on a healthy channel stay put")
    prov = SlowProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    with slow_patched(prov):
        rs = await asyncio.gather(*[p.handle_hls_playlist(R()) for _ in range(4)])
    ok.append(report("no rotations", serve.rotations == 0 and serve.source.priority == before))
    ok.append(report("all four got playlists",
                     all(r.status == 200 and r.text.startswith('#EXTM3U') for r in rs)))
    ok.append(report(f"provider not hammered ({prov.fetch_calls} fetches for 4 reloads)",
                     prov.fetch_calls <= 4))

    print("\nTest 3: sequential reloads are unaffected by the lock")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = prov.fetch_calls
    with patched(prov):
        for _ in range(3):
            r = await p.handle_hls_playlist(R())
    ok.append(report("each sequential reload fetched fresh",
                     prov.fetch_calls - before == 3))
    ok.append(report("still serving", r.status == 200))

    print("\nTest 4: starvation threshold")
    ok.append(report(f"starvation_gap_seconds is 60 (got {m.FailoverTuning.starvation_gap_seconds})",
                     m.FailoverTuning.starvation_gap_seconds == 60))
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    serve.last_request = m.utcnow() - timedelta(seconds=33)   # the MSNBC gap
    with patched(prov):
        await p.handle_hls_playlist(R())
    ok.append(report("a 33s gap no longer triggers a switch", serve.source.priority == before))
    serve.last_request = m.utcnow() - timedelta(seconds=75)
    serve.last_rotation = None
    with patched(prov):
        await p.handle_hls_playlist(R())
    ok.append(report("a 75s gap still does", serve.source.priority != before))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
