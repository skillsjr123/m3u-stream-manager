"""End-to-end through handle_hls_playlist: must return a playlist, not a 302.

Run from this folder:  python test_e2e.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys
from unittest.mock import patch
sys.argv=['t']
import m3u_stream_manager as m
m.FailoverTuning.smooth_timestamps = 0   # checks direct segment links; test_smooth.py covers /seg/
from test_serve import make_proxy, FakeProvider, FakeSession, EDGE

class FakeTransport:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)

class FakeReq:
    def __init__(self, enc):
        self.match_info={'channel':enc}
        self.headers={'Host':'127.0.0.1:8080'}
        self.transport=FakeTransport()

async def main():
    CH='BIG TEN NETWORK HD'
    enc=base64.urlsafe_b64encode(CH.encode()).decode()+'.m3u8'
    p=make_proxy(); prov=FakeProvider()
    ok=[]
    with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov)):
        r=await p.handle_hls_playlist(FakeReq(enc))
        ok.append(('returns a Response not a redirect', isinstance(r,m.web.Response)))
        ok.append(('status 200', r.status==200))
        ok.append(('correct HLS content type', 'mpegurl' in r.content_type))
        body=r.text
        ok.append(('body is a playlist', body.startswith('#EXTM3U')))
        ok.append(('segments absolute', f'{EDGE}/hlsr/' in body))
        ok.append(('serve state created', CH in p.channel_serves))
        ok.append(('stream tracked', any(s.channel_name==CH for s in p.active_streams.values())))
        # now kill the account and reload
        prov.dead.add('ACCT0001')
        r2=await p.handle_hls_playlist(FakeReq(enc))
        ok.append(('still 200 after account death', r2.status==200))
        ok.append(('still a playlist', r2.text.startswith('#EXTM3U')))
        ok.append(('rotated', p.channel_serves[CH].rotations>=1))
    # legacy mode still redirects
    m.FailoverTuning.serve_playlist=0
    p2=make_proxy(); prov2=FakeProvider()
    try:
        with patch.object(m.aiohttp,'ClientSession',lambda *a,**k: FakeSession(prov2)):
            await p2.handle_hls_playlist(FakeReq(enc))
        ok.append(('legacy mode still redirects', False))
    except m.web.HTTPFound:
        ok.append(('legacy mode still redirects', True))
    m.FailoverTuning.serve_playlist=1
    for label,v in ok: print(f"  [{'PASS' if v else 'FAIL'}] {label}")
    print(f"\n{sum(v for _,v in ok)}/{len(ok)} passed")
    return 0 if all(v for _,v in ok) else 1

sys.exit(asyncio.run(main()))
