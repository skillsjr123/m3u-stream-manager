"""
Replays the 2026-09-20 10:38 window: sources 5, 6, 7 and 8 all refused within
45s, fresh idle accounts included. That is an IP-level refusal, so rotating is
useless and each rotation costs two more portal requests.

Also covers the orphaned-ingest loop (MGM+ / ABC 8 New Haven): cleanup releases
the stream, the orphan's next reload instantly recreates it, forever.

Run from this folder:  python test_backoff.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv=['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST','m3u_stream_manager'))
# These cases test what happens once a refused stream is ended. The 45s
# refusal hold in front of that is covered by test_hold.py.
if hasattr(m.FailoverTuning, 'refusal_hold_seconds'):
    m.FailoverTuning.refusal_hold_seconds = 0
from test_serve import make_proxy, FakeProvider, FakeSession

class T:
    def get_extra_info(self,k): return ('127.0.0.1',45000)
class R:
    def __init__(self,e): self.match_info={'channel':e}; self.headers={'Host':'h'}; self.host='127.0.0.1:8080'; self.transport=T()

def report(l,v): print(f"  [{'PASS' if v else 'FAIL'}] {l}"); return v

async def call(p, enc):
    """Returns (response, placeholder?). A refused channel no longer gets a
    stale playlist - its segment URLs are refused too, so ffmpeg would starve
    on it (Comedy Central, 2026-09-23 22:30). A running ingest is ended with
    ENDLIST so it exits in seconds; a fresh one is redirected to the
    placeholder message."""
    try:
        return await p.handle_hls_playlist(R(enc)), False
    except m.web.HTTPFound as e:
        return e, True

async def main():
    CH='BIG TEN NETWORK HD'
    enc=base64.urlsafe_b64encode(CH.encode()).decode()+'.m3u8'
    ok=[]

    print("\nTest 1: several accounts refused at once triggers global backoff")
    p=make_proxy(); prov=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        r=await p.handle_hls_playlist(R(enc))
        serve=p.channel_serves[CH]
        for a in ['ACCT0001','ACCT0002','ACCT0003','ACCT0004','ACCT0005','ACCT0006',
                  'ACCT0007','ACCT0008','ACCT0009','ACCT0010','ACCT0011','ACCT0012']:
            prov.dead.add(a)
        serve.last_rotation=None
        r, placeholder = await call(p, enc)
        serve.last_rotation=None
        r, placeholder = await call(p, enc)     # grace reload used up
    ok.append(report("backoff engaged", p._in_portal_backoff()))
    ok.append(report("running ingest ended cleanly, not left spinning",
                     not placeholder and '#EXT-X-ENDLIST' in r.text))

    print("\nTest 2: during backoff we stop hitting the portal entirely")
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        before_resolves=prov.resolve_calls
        before_rot=serve.rotations
        for _ in range(10):
            r, placeholder = await call(p, enc)
        after_resolves=prov.resolve_calls
    ok.append(report(f"10 reloads caused 0 portal requests (got {after_resolves-before_resolves})",
                     after_resolves==before_resolves))
    ok.append(report("no rotations during backoff", serve.rotations==before_rot))
    ok.append(report("still answering every reload", placeholder or r.status==200))

    print("\nTest 3: backoff expires and normal operation resumes")
    p.portal_backoff_until=m.utcnow()-timedelta(seconds=1)
    prov.dead.clear()
    # Those placeholders marked the channel down at the provider; in production
    # the 10s retest loop restores it once the accounts answer again.
    p.clear_channel_down(CH)
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        r=await p.handle_hls_playlist(R(enc))
    ok.append(report("backoff cleared", not p._in_portal_backoff()))
    ok.append(report("serving real playlists again", r.status==200 and '#EXTM3U' in r.text))

    print("\nTest 4: a single account failing does NOT trigger backoff")
    p2=make_proxy(); prov2=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov2)):
        await p2.handle_hls_playlist(R(enc))
        s2=p2.channel_serves[CH]
        prov2.dead.add('ACCT0001')          # only source 1
        s2.last_rotation=None
        r=await p2.handle_hls_playlist(R(enc))
    ok.append(report("no backoff for a single bad account", not p2._in_portal_backoff()))
    ok.append(report("normal rotation still happened", s2.rotations>=1))
    ok.append(report("and it is serving from the new account", r.status==200))

    print("\nTest 5: orphaned ingest gets an ENDLIST instead of looping forever")
    p3=make_proxy(); prov3=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov3)):
        endlisted=False
        for cycle in range(4):
            r=await p3.handle_hls_playlist(R(enc))
            if '#EXT-X-ENDLIST' in r.text:
                endlisted=True
                break
            # cleanup runs, then the orphan instantly reloads
            key=p3.channel_serves[CH].stream_key
            st=p3.active_streams[key]
            st.last_emby_confirm=m.utcnow()-timedelta(seconds=m.FailoverTuning.ghost_confirm_timeout+5)
            await p3.cleanup_stale_streams()
    ok.append(report(f"ENDLIST served after repeated resurrection (cycle {cycle})", endlisted))
    ok.append(report("ENDLIST is a valid playlist", r.text.startswith('#EXTM3U')))
    ok.append(report("served as HLS, not an error", r.status==200))

    print("\nTest 6: a real viewer tuning in long after a stop is NOT endlisted")
    p4=make_proxy(); prov4=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov4)):
        for cycle in range(4):
            r=await p4.handle_hls_playlist(R(enc))
            assert '#EXT-X-ENDLIST' not in r.text, f"endlisted a real viewer on cycle {cycle}"
            key=p4.channel_serves[CH].stream_key
            st=p4.active_streams[key]
            st.last_emby_confirm=m.utcnow()-timedelta(seconds=m.FailoverTuning.ghost_confirm_timeout+5)
            await p4.cleanup_stale_streams()
            # viewer comes back much later than the resurrect window
            if CH in p4.recent_cleanups:
                t,c=p4.recent_cleanups[CH]
                p4.recent_cleanups[CH]=(t-timedelta(seconds=m.FailoverTuning.zombie_resurrect_window+10), c)
    ok.append(report("4 genuine tune-ins, never endlisted", True))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
