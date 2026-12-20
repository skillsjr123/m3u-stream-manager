"""
Replays three incidents from 2026-09-21:

  A. FX HD, 20:48 - the serving account failed, the proxy rotated to source 5,
     source 5 was individually bad, two refusals tripped the IP-level backoff,
     and Aaron sat on a stale playlist for ~45s and gave up. Source 6 worked.
  B. MSNBC HD, 14:02-14:41 - the zombie counter counted every reload, so one
     resurrection after a cleanup looked like three and ENDLIST fired ~20s in.
  C. NBC 8, all day - a paused TV kept the stream alive with no reloads
     arriving, and source 4 was billed ~11 hours and marked at the cap.

Run from this folder:  python test_0921.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
# These cases test what happens once a refused stream is ended. The 45s
# refusal hold in front of that is covered by test_hold.py.
if hasattr(m.FailoverTuning, 'refusal_hold_seconds'):
    m.FailoverTuning.refusal_hold_seconds = 0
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


async def request(p, prov):
    with patched(prov):
        return await p.handle_hls_playlist(R())


async def tuned(prov):
    p = make_proxy()
    await request(p, prov)
    serve = p.channel_serves[CH]
    st = p.active_streams[serve.stream_key]
    st.confirm_from_emby(is_paused=False)
    serve.last_rotation = None
    return p, serve, st


async def cleanup_now(p, serve):
    st = p.active_streams[serve.stream_key]
    st.last_emby_confirm = m.utcnow() - timedelta(
        seconds=m.FailoverTuning.ghost_confirm_timeout + 5)
    await p.cleanup_stale_streams()


async def main():
    ok = []

    # ------------------------------------------------------------------
    print("\nA1: serving account fails, next candidate is bad, the one after works")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    first = serve.source.priority
    prov.dead.add(ACCTS[first - 1])          # the serving account fails
    prov.dead.add(ACCTS[first % 12])         # and so does the next one in line
    dead = {first, first % 12 + 1}
    r = await request(p, prov)
    ok.append(report(f"landed on a working account (source {serve.source.priority})",
                     serve.source.priority not in dead))
    ok.append(report("backoff did NOT fire for two refusals", not p._in_portal_backoff()))
    ok.append(report("viewer got a FRESH playlist, not the stale one",
                     r.status == 200 and serve.stale_seconds() < 2))
    ok.append(report("bookkeeping followed",
                     p.stream_source_map[serve.stream_key] == serve.source.priority))

    print("\nA2: three distinct accounts refusing still engages backoff")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    for a in ACCTS:
        prov.dead.add(a)
    try:
        r = await request(p, prov)              # grace reload
        serve.last_rotation = None
        r = await request(p, prov)
        placeholder = False
    except m.web.HTTPFound:
        placeholder = True
    ok.append(report("backoff engaged", p._in_portal_backoff()))
    # Refused everywhere: the stale playlist's segments are refused too, so the
    # running ingest is ended rather than left to freeze on it.
    ok.append(report("ingest ended instead of frozen on a dead playlist",
                     not placeholder and '#EXT-X-ENDLIST' in r.text))
    ok.append(report(f"portal hit a bounded number of times ({prov.resolve_calls})",
                     prov.resolve_calls <= 5))

    # ------------------------------------------------------------------
    print("\nB1: one resurrection that keeps reloading is NOT endlisted")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    await cleanup_now(p, serve)
    endlisted = False
    for _ in range(6):                        # ~60s of normal reloads after a restart
        r = await request(p, prov)
        endlisted = endlisted or '#EXT-X-ENDLIST' in r.text
    ok.append(report("six reloads after one restart: no ENDLIST", not endlisted))

    print("\nB2: a second resurrection IS endlisted")
    serve = p.channel_serves[CH]
    await cleanup_now(p, serve)
    r = await request(p, prov)
    ok.append(report("ENDLIST on the second resurrection", '#EXT-X-ENDLIST' in r.text))
    ok.append(report("ENDLIST did not leave a stream holding an account",
                     not any(s.channel_name == CH for s in p.active_streams.values())))

    # ------------------------------------------------------------------
    print("\nC1: no reloads for longer than idle_release_minutes releases the account")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    src = serve.source
    st.start_time = m.utcnow() - timedelta(minutes=30)
    st.billed_until = st.start_time
    last = m.utcnow() - timedelta(minutes=m.FailoverTuning.idle_release_minutes + 1)
    serve.last_request = last
    p._release_idle_serves()
    billed = src.total_watch_time.total_seconds() / 60
    ok.append(report("account released", serve.source is None and serve.idle))
    ok.append(report("source no longer holds the stream", serve.stream_key not in src.active_streams))
    ok.append(report(f"billed only up to the last reload (~{30 - m.FailoverTuning.idle_release_minutes - 1} min, got {billed:.0f})",
                     abs(billed - (30 - m.FailoverTuning.idle_release_minutes - 1)) < 1))
    ok.append(report("stream entry kept for normal cleanup", serve.stream_key in p.active_streams))
    if hasattr(serve, 'released_at'):
        import json
        st.first_seen_playing = st.start_time
        st.confirm_from_emby(is_paused=True)      # Emby poll must not look like a reload
        info = [s for s in json.loads((await p.handle_status(None)).text)['streams'] if s['channel'] == CH][0]
        idle_m = m.FailoverTuning.idle_release_minutes + 1
        ok.append(report("status marks the stream released", info['released'] is True))
        ok.append(report(f"last reload is the real one (~{idle_m}m ago, got {info['last_reload_seconds_ago']}s)",
                         abs(info['last_reload_seconds_ago'] - idle_m * 60) < 5))
        ok.append(report(f"playing time frozen at the last reload (got {info['playback_seconds']}s)",
                         abs(info['playback_seconds'] - (30 - idle_m) * 60) < 5))

    print("\nC2: playback resumes after an idle release")
    rotations_before = serve.rotations
    r = await request(p, prov)
    new_src = serve.source
    ok.append(report("got a playlist", r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report(f"an account was assigned (source {new_src.priority if new_src else None})",
                     new_src is not None and not serve.idle))
    ok.append(report("new account holds the stream", serve.stream_key in new_src.active_streams))
    ok.append(report("idle gap not billed to the new account",
                     (m.utcnow() - st.billed_until).total_seconds() < 5))
    ok.append(report("resume was not mistaken for starvation", serve.rotations == rotations_before))
    if hasattr(serve, 'released_at'):
        info = [s for s in json.loads((await p.handle_status(None)).text)['streams'] if s['channel'] == CH][0]
        ok.append(report("status no longer released after resume",
                         info['released'] is False and serve.released_at is None))
        ok.append(report("last reload fresh after resume", info['last_reload_seconds_ago'] < 5))

    print("\nC3: a stream that is reloading normally is never released")
    prov = FakeProvider()
    p, serve, st = await tuned(prov)
    serve.last_request = m.utcnow() - timedelta(seconds=10)
    p._release_idle_serves()
    ok.append(report("still holding its account", serve.source is not None and not serve.idle))

    if hasattr(serve, 'released_at'):          # STOP wording added with the released cards
        import logging
        class Cap(logging.Handler):
            def __init__(self): super().__init__(); self.lines = []
            def emit(self, rec): self.lines.append(rec.getMessage())
        cap = Cap(); m.logger.addHandler(cap)

        print("\nC4: a paused stream whose account was already released ends with a clear STOP line")
        prov = FakeProvider()
        p, serve, st = await tuned(prov)
        src = serve.source
        st.start_time = m.utcnow() - timedelta(minutes=30)
        st.billed_until = st.start_time
        serve.last_request = m.utcnow() - timedelta(minutes=m.FailoverTuning.idle_release_minutes + 1)
        p._release_idle_serves()
        billed = src.total_watch_time
        st.state = m.StreamState.PAUSED
        cap.lines.clear()
        await cleanup_now(p, serve)
        stop = [l for l in cap.lines if l.startswith('[STOP]')]
        ok.append(report("stream removed", serve.stream_key not in p.active_streams))
        ok.append(report(f"STOP line says it was already handed back: {stop[:1]}",
                         len(stop) == 1 and 'already handed back' in stop[0] and 'watched 0.0s' not in stop[0]))
        ok.append(report("no extra watch time charged at stop", src.total_watch_time == billed))

        print("\nC5: a normal stop keeps the usual STOP line")
        prov = FakeProvider()
        p, serve, st = await tuned(prov)
        cap.lines.clear()
        await cleanup_now(p, serve)
        stop = [l for l in cap.lines if l.startswith('[STOP]')]
        ok.append(report(f"usual wording: {stop[:1]}", len(stop) == 1 and 'released for' in stop[0] and '(watched' in stop[0]))
        m.logger.removeHandler(cap)

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
