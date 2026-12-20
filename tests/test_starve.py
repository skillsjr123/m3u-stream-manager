"""
Replays the 2026-09-20 CBS 62 METRO HD death: 3h11m on one account with the
playlist serving perfectly, then segment data slowed to a trickle and the
viewer spun at 33%/55% until they gave up. No error anywhere, because segments
bypass the proxy.

Covers:
  1. a long reload gap with a viewer present switches accounts (STARVE)
  2. the same gap with no viewer does NOT (a new tune-in after idle)
  3. a normal reload cadence never triggers anything
  4. a channel held past proactive_rotate_minutes moves (REFRESH)
  5. make-before-break: a dead candidate leaves the stream untouched
  6. proactive/starvation switches respect backoff and the min interval
  6b. ffmpeg reloads no longer wipe Emby's absence count (the flicker bug)
  7. the default rotation interval is now 25s

Run from this folder:  python test_starve.py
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


async def tuned(prov):
    """A proxy with the channel playing and Emby confirming a viewer."""
    p = make_proxy()
    with patched(prov):
        await p.handle_hls_playlist(R())
    serve = p.channel_serves[CH]
    st = p.active_streams[serve.stream_key]
    st.confirm_from_emby(is_paused=False)
    st.consecutive_missing = 0
    serve.last_rotation = None
    return p, serve, st


async def reload_after(p, prov, serve, seconds):
    """Simulate ffmpeg reloading `seconds` after its previous reload."""
    serve.last_request = m.utcnow() - timedelta(seconds=seconds)
    with patched(prov):
        return await p.handle_hls_playlist(R())


async def main():
    ok = []

    print("\nTest 1: long reload gap with a viewer present -> switch accounts")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    r = await reload_after(p, prov, serve, m.FailoverTuning.starvation_gap_seconds + 15)
    ok.append(report("still a valid playlist", r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report(f"moved off source {before} (now {serve.source.priority})",
                     serve.source.priority != before))
    ok.append(report("bookkeeping followed",
                     p.stream_source_map[serve.stream_key] == serve.source.priority))

    print("\nTest 2: same gap but nobody watching -> no switch")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    st.last_emby_confirm = m.utcnow() - timedelta(seconds=60)   # Emby lost the viewer
    before = serve.source.priority
    await reload_after(p, prov, serve, m.FailoverTuning.starvation_gap_seconds + 15)
    ok.append(report("stayed on the same account", serve.source.priority == before))

    print("\nTest 3: normal 10s reload cadence for a long time -> nothing")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    for _ in range(30):
        await reload_after(p, prov, serve, 10)
    ok.append(report("no rotation from healthy reloads", serve.rotations == 0
                     and serve.source.priority == before))

    print("\nTest 3b: a 33s gap (ingest behind the live edge) is NOT starvation")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    await reload_after(p, prov, serve, 33)
    ok.append(report("33s gap left the account alone", serve.source.priority == before))

    print("\nTest 4: held past proactive_rotate_minutes -> REFRESH")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    serve.source_since = m.utcnow() - timedelta(minutes=m.FailoverTuning.proactive_rotate_minutes + 1)
    r = await reload_after(p, prov, serve, 10)
    ok.append(report(f"moved off source {before} (now {serve.source.priority})",
                     serve.source.priority != before))
    ok.append(report("timer reset on the new account",
                     (m.utcnow() - serve.source_since).total_seconds() < 5))
    ok.append(report("still a valid playlist", r.status == 200 and r.text.startswith('#EXTM3U')))

    print("\nTest 4b: just under the limit -> no REFRESH")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    serve.source_since = m.utcnow() - timedelta(minutes=m.FailoverTuning.proactive_rotate_minutes - 1)
    await reload_after(p, prov, serve, 10)
    ok.append(report("stayed put", serve.source.priority == before))

    print("\nTest 5: make-before-break - dead candidate leaves stream untouched")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    # kill every account EXCEPT the one currently serving
    accts = ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
             'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']
    for i, a in enumerate(accts, 1):
        if i != before:
            prov.dead.add(a)
    serve.source_since = m.utcnow() - timedelta(minutes=m.FailoverTuning.proactive_rotate_minutes + 1)
    r = await reload_after(p, prov, serve, 10)
    ok.append(report("still on the original, working account", serve.source.priority == before))
    ok.append(report("viewer still got a good playlist", r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report("no rotation counted", serve.rotations == 0))
    ok.append(report("retry deferred", serve.next_switch_attempt is not None))

    print("\nTest 6: switches respect the min interval and portal backoff")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    before = serve.source.priority
    serve.last_rotation = m.utcnow()          # just rotated
    await reload_after(p, prov, serve, m.FailoverTuning.starvation_gap_seconds + 15)
    ok.append(report("no switch inside the rotation interval", serve.source.priority == before))
    serve.last_rotation = None
    p.portal_backoff_until = m.utcnow() + timedelta(seconds=30)
    await reload_after(p, prov, serve, m.FailoverTuning.starvation_gap_seconds + 15)
    ok.append(report("no switch during portal backoff", serve.source.priority == before))

    print("\nTest 6b: ffmpeg reloads no longer wipe Emby's absence count")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    st.consecutive_missing = 5
    await reload_after(p, prov, serve, 10)
    ok.append(report(f"missing count survives a reload (got {st.consecutive_missing})",
                     st.consecutive_missing == 5))

    print("\nTest 7: defaults")
    ok.append(report(f"rotation_min_interval is 25 (got {m.FailoverTuning.rotation_min_interval})",
                     m.FailoverTuning.rotation_min_interval == 25))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
