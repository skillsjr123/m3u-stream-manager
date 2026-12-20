"""
Reproduces the 2026-09-19 20:03-20:11 false failover: channel surfing (a short
view, then moving on) was being recorded as a source failure, which held the
account in a failed state for 300s and logged a phantom late-failure.

In serve mode the proxy detects real provider failures itself via 403s on
playlist reloads, so absence from Emby means one thing only: the viewer stopped.

Run from this folder:  python test_surf.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv=['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST','m3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession

class T:
    def get_extra_info(self,k): return ('127.0.0.1',45000)
class R:
    def __init__(self,e): self.match_info={'channel':e}; self.headers={'Host':'h'}; self.host='127.0.0.1:8080'; self.transport=T()

def emby(channels):
    return [{'NowPlayingItem':{'Type':'TvChannel','Name':c,'ChannelName':c},
             'PlayState':{'IsPaused':False},'RemoteEndPoint':'1.2.3.4',
             'DeviceName':'Roku','UserName':'u'} for c in channels]
class Resp:
    def __init__(s,d): s._d=d; s.status=200
    async def json(s): return s._d
    async def __aenter__(s): return s
    async def __aexit__(s,*a): return False
class Sess:
    def __init__(s,d): s._d=d
    def get(s,*a,**k): return Resp(s._d)
    async def __aenter__(s): return s
    async def __aexit__(s,*a): return False

def report(l,v): print(f"  [{'PASS' if v else 'FAIL'}] {l}"); return v

async def main():
    CH='BIG TEN NETWORK HD'
    enc=base64.urlsafe_b64encode(CH.encode()).decode()+'.m3u8'
    ok=[]
    print("\nChannel surf: tune in, watch 84s, move on (the 20:05 ESPN case)")
    p=make_proxy(); prov=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        await p.handle_hls_playlist(R(enc))
    serve=p.channel_serves[CH]; key=serve.stream_key
    src=serve.source
    # Emby confirms it playing
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: Sess(emby([CH]))):
        await p.poll_emby_sessions()
    st=p.active_streams[key]
    st.first_seen_playing=m.utcnow()-timedelta(seconds=84)   # 84s of viewing
    # viewer moves on: consecutive polls with the channel gone
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: Sess(emby([]))):
        for _ in range(14):
            await p.poll_emby_sessions()
    ok.append(report("no failover fired", not st.failover_pending))
    ok.append(report("no failure recorded against the source", src.recent_failures==0))
    ok.append(report("no late-failure counted", src.late_failures==0))
    ok.append(report("account NOT held in a failed state", key not in p.pending_retries))
    ok.append(report("stream still tracked, awaiting normal cleanup", key in p.active_streams))

    print("\nCleanup releases it the normal way, and clears the serve state")
    st.last_emby_confirm=m.utcnow()-timedelta(seconds=m.FailoverTuning.ghost_confirm_timeout+5)
    await p.cleanup_stale_streams()
    ok.append(report("stream removed", key not in p.active_streams))
    ok.append(report("source released", key not in src.active_streams))
    ok.append(report("serve state cleared for next tune", CH not in p.channel_serves))
    ok.append(report("billed only the real viewing time (<2min)",
                     src.total_watch_time.total_seconds() < 120))

    print("\nA real provider failure still rotates (unchanged)")
    p2=make_proxy(); prov2=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov2)):
        await p2.handle_hls_playlist(R(enc))
        s2=p2.channel_serves[CH]
        prov2.dead.add('ACCT0001')
        s2.last_rotation=None
        r=await p2.handle_hls_playlist(R(enc))
    ok.append(report("403 still causes a rotation", s2.rotations>=1))
    ok.append(report("and still returns a playlist", r.status==200))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
