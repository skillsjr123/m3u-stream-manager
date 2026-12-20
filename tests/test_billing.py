"""
Reproduces the 2026-09-19 21:44 incident: a rotation storm billed every account
the whole session and tripped the 2.5h watch-time cap on all 12 at once.

Also checks the rotation rate limiting that stopped the storm from sweeping
every account inside one second (which drew HTTP 888 from the provider).

Run from this folder:  python test_billing.py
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

async def main():
    CH='BIG TEN NETWORK HD'
    enc=base64.urlsafe_b64encode(CH.encode()).decode()+'.m3u8'
    ok=[]

    # ---- Test 1: billing under rotation ----
    print("\nTest 1: a rotation must not bill the outgoing source the whole session")
    p=make_proxy(); prov=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        await p.handle_hls_playlist(R(enc))
        serve=p.channel_serves[CH]
        key=serve.stream_key
        st=p.active_streams[key]
        # pretend the session has been running 100 minutes on source 1
        st.start_time = m.utcnow()-timedelta(minutes=100)
        st.billed_until = st.start_time
        src1=serve.source
        # source 1 dies -> rotate
        prov.dead.add('ACCT0001')
        serve.last_rotation=None
        await p.handle_hls_playlist(R(enc))
    billed1=src1.total_watch_time.total_seconds()
    ok.append(report(f"outgoing source billed ~100min not more (got {billed1/60:.0f}min)",
                     5900 < billed1 < 6100))
    ok.append(report("rotation happened", serve.rotations>=1))

    # ---- Test 2: 27 rotations must not inflate totals ----
    print("\nTest 2: repeated rotations bill only real elapsed time")
    p=make_proxy(); prov=FakeProvider()
    m.FailoverTuning.rotation_min_interval=0     # allow churn for this check
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        await p.handle_hls_playlist(R(enc))
        serve=p.channel_serves[CH]; key=serve.stream_key
        st=p.active_streams[key]
        st.start_time=m.utcnow()-timedelta(minutes=100)
        st.billed_until=st.start_time
        for i in range(27):
            serve.last_rotation=None
            p._rotate_serve_source(serve)
    total=sum(s.total_watch_time.total_seconds() for s in p.sources)
    ok.append(report(f"total billed across all sources ~100min (got {total/60:.0f}min)",
                     5900 < total < 6200))
    marked=[s.priority for s in p.sources if s.check_watch_time_limit(2.5)]
    ok.append(report("no source tripped the 2.5h cap", marked==[]))
    m.FailoverTuning.rotation_min_interval=20

    # ---- Test 3: rotation rate limiting ----
    print("\nTest 3: a provider-wide outage does not sweep every account at once")
    p=make_proxy(); prov=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        r=await p.handle_hls_playlist(R(enc))
        serve=p.channel_serves[CH]
        for a in ['ACCT0001','ACCT0002','ACCT0003','ACCT0004','ACCT0005','ACCT0006',
                  'ACCT0007','ACCT0008','ACCT0009','ACCT0010','ACCT0011','ACCT0012']:
            prov.dead.add(a)
        before=prov.resolve_calls
        try:
            r=await p.handle_hls_playlist(R(enc))   # grace reload
            serve.last_rotation=None
            r=await p.handle_hls_playlist(R(enc))
            placeholder=False
        except m.web.HTTPFound:
            placeholder=True
        after=prov.resolve_calls
    # Refused everywhere: end the running ingest rather than hand it a playlist
    # whose segments are refused too.
    ok.append(report("running ingest ended cleanly",
                     not placeholder and '#EXT-X-ENDLIST' in r.text))
    ok.append(report(f"rotations capped at 2 in one reload (got {serve.rotations})",
                     serve.rotations<=2))
    ok.append(report(f"provider hit only a few times (got {after-before})",
                     (after-before)<=4))

    # ---- Test 4: min interval blocks a second storm on the next reload ----
    print("\nTest 4: next reload does not immediately rotate again")
    # The outage above marked the channel down; the retest loop clears it once
    # the provider answers, so model that before carrying on.
    p.clear_channel_down(CH)
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        rot_before=serve.rotations
        answered=0
        for _ in range(5):
            try:
                r=await p.handle_hls_playlist(R(enc))
                answered += 1 if r.status==200 else 0
            except m.web.HTTPFound:
                answered += 1        # placeholder: still an answer, never a 4xx
    ok.append(report("5 more failing reloads caused 0 extra rotations",
                     serve.rotations==rot_before))
    ok.append(report("every reload got an answer, never an error", answered==5))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
