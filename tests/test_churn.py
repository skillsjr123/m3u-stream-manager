"""
Reproduces the 18:40-18:42 churn: with the proxy serving playlists, ffmpeg
reloads every ~10s. Those reloads must NOT rotate accounts just because
source_map_ttl elapsed - a reload is not a new ingest. Only a real provider
failure rotates.

Run from this folder:  python test_churn.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv=['t']
import m3u_stream_manager as m
from test_serve import make_proxy, FakeProvider, FakeSession, EDGE

class FakeTransport:
    def get_extra_info(self,k): return ('127.0.0.1',45000)
class FakeReq:
    def __init__(self,enc):
        self.match_info={'channel':enc}; self.headers={'Host':'127.0.0.1:8080'}
        self.transport=FakeTransport()

def age(p, secs):
    """Pretend `secs` elapsed for mappings and cooldowns."""
    d=timedelta(seconds=secs)
    for k in p.stream_assign_time: p.stream_assign_time[k]-=d
    for s in p.sources:
        if s.last_assigned: s.last_assigned-=d

async def main():
    CH='BIG TEN NETWORK HD'
    enc=base64.urlsafe_b64encode(CH.encode()).decode()+'.m3u8'
    ok=[]
    p=make_proxy(); prov=FakeProvider()
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        # 30 reloads at 10s spacing = 5 minutes, spanning 10 TTL windows
        for i in range(30):
            r=await p.handle_hls_playlist(FakeReq(enc))
            assert r.status==200
            age(p,10)
        serve=p.channel_serves[CH]
        first=serve.source.priority
        ok.append(('30 healthy reloads caused ZERO rotations', serve.rotations==0))
        ok.append(('still on the account it started on', first==1))
        cooled=[s.priority for s in p.sources if s.in_cooldown()]
        ok.append(('only the in-use account is in cooldown', cooled in ([1],[])))
        print(f"  rotations={serve.rotations} source={first} cooldown={cooled}")

        # now a real provider failure must still rotate
        prov.dead.add('ACCT0001')
        r=await p.handle_hls_playlist(FakeReq(enc))
        ok.append(('provider failure still returns 200', r.status==200))
        ok.append(('provider failure DID rotate', serve.rotations>=1))
        ok.append(('moved off the dead account', serve.source.priority!=1))
        ok.append(('bookkeeping follows the real rotation',
                   p.stream_source_map['127.0.0.1:'+CH]==serve.source.priority))
        print(f"  after failure: rotations={serve.rotations} source={serve.source.priority}")

        # and keeps serving from the new one without further churn
        before=serve.rotations
        for i in range(20):
            r=await p.handle_hls_playlist(FakeReq(enc)); age(p,10)
        ok.append(('20 more healthy reloads: no extra rotations', serve.rotations==before))

    for l,v in ok: print(f"  [{'PASS' if v else 'FAIL'}] {l}")
    print(f"\n{sum(v for _,v in ok)}/{len(ok)} passed")
    return 0 if all(v for _,v in ok) else 1

sys.exit(asyncio.run(main()))
