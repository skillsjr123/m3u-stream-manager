"""
Tests the proxy-served playlist path against a fake provider that behaves like
the old provider did on 2026-09-19: portal 302s to a tokenised edge URL, edge serves a
media playlist with relative /hlsr/ segment lines, and accounts start throwing
403 on playlist reload after a while.

Verifies:
  1. a normal reload returns a valid playlist with ABSOLUTE segment URLs
  2. a 403 is absorbed by retry, ffmpeg never sees it
  3. a dead account triggers a silent mid-stream rotation
  4. the caller NEVER receives a 4xx (that is what kills ffmpeg)
  5. the edge URL is cached - we don't re-mint a token every reload
  6. all accounts dead -> last good playlist, still not an error

Run from this folder:  python test_serve.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, os
import sys
from datetime import datetime, timedelta
from unittest.mock import patch

sys.argv = ['test']
import os, importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST','m3u_stream_manager'))
m.FailoverTuning.smooth_timestamps = 0   # checks direct segment links; test_smooth.py covers /seg/

EDGE = 'http://203.0.113.80'
TOKEN = 'FakeTokenForTestsOnly0000000000000000000000000000000000x'


def playlist_body(seq=121, acct='ACCT0001'):
    lines = ['#EXTM3U', '#EXT-X-VERSION:3', f'#EXT-X-MEDIA-SEQUENCE:{seq}',
             '#EXT-X-ALLOW-CACHE:YES', '#EXT-X-TARGETDURATION:11']
    for i in range(seq, seq + 3):
        lines.append('#EXTINF:10.243678,')
        lines.append(f'/hlsr/{TOKEN}/{acct}/12954615/96182/abc{i}/96182_{i}.ts')
    return '\n'.join(lines) + '\n'


class FakeProvider:
    """Models the provider. `dead` accounts 403 on playlist fetch."""
    def __init__(self):
        self.dead = set()
        self.resolve_calls = 0
        self.fetch_calls = 0
        self.fetch_by_account = {}
        self.transient_403 = 0     # number of one-off 403s to emit then recover
        # Accounts whose playlists are served but whose SEGMENTS the edge
        # refuses - the 2026-10-29 failure mode.
        self.seg_dead = set()
        self.segment_calls = 0

    def account_of(self, url):
        for part in url.split('/'):
            if part.isalnum() and part.isupper() and len(part) == 8:
                return part
        return 'UNKNOWN'


class FakeResp:
    def __init__(self, status, body, url, headers=None):
        self.status = status
        self._body = body
        self.url = url
        self.headers = headers or {}

    async def text(self):
        return self._body

    async def read(self):
        return self._body.encode()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class FakeSession:
    def __init__(self, provider):
        self.p = provider

    def get(self, url, **kw):
        acct = self.p.account_of(url)
        if url.split('?')[0].endswith('.ts'):
            # a segment, straight from the edge
            self.p.segment_calls += 1
            if acct in self.p.seg_dead:
                return FakeResp(404, '', url,
                                {'X-Panel-Reason': 'AUTH_BAD_CREDENTIALS'})
            return FakeResp(200, '', url)
        if '/live/' in url and 'token=' not in url:
            # portal -> resolve to edge
            self.p.resolve_calls += 1
            if acct in self.p.dead:
                return FakeResp(403, '', url)
            edge = f"{EDGE}/live/{acct}/1234/96182.m3u8?micro_1_time=999&token={TOKEN}"
            return FakeResp(200, playlist_body(acct=acct), edge)
        # edge playlist fetch
        self.p.fetch_calls += 1
        self.p.fetch_by_account[acct] = self.p.fetch_by_account.get(acct, 0) + 1
        if self.p.transient_403 > 0:
            self.p.transient_403 -= 1
            return FakeResp(403, '', url)
        if acct in self.p.dead:
            return FakeResp(403, '', url)
        return FakeResp(200, playlist_body(acct=acct), url)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


def make_proxy():
    # The proxy persists provider-down channels to down_channels.json and
    # reloads them at startup. That is right in production and wrong in tests:
    # a channel marked down by one case would leak into the next. Start clean.
    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')
    cfg = """
[server]
host = 0.0.0.0
port = 8080
cache_expiry = 300

[emby]
url = http://127.0.0.1:9
api_key = testkey

[sources]
"""
    for i in range(1, 13):
        cfg += f"source{i}_url = /tmp/fake_src{i}.m3u\nsource{i}_priority = {i}\n"
    with open('test_config_serve.ini', 'w') as f:
        f.write(cfg)
    # each "source file" maps the channel to that account's portal URL
    accts = ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
             'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']
    for i, a in enumerate(accts, 1):
        with open(f'/tmp/fake_src{i}.m3u', 'w') as f:
            f.write('#EXTM3U\n#EXTINF:-1 tvg-name="BIG TEN NETWORK HD",BIG TEN NETWORK HD\n')
            f.write(f'http://ACCT0001.provider.example/live/{a}/1234/96182.m3u8\n')
    p = m.M3UHLSRedirectProxy('test_config_serve.ini')
    # These suites check what happens while the media server is answering;
    # test_round25.py covers when it is not.
    p._emby_judges = lambda: True
    return p


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


async def get_body(p, provider, serve):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(provider)):
        return await p._get_playlist_body(serve)


async def main():
    results = []
    CH = 'BIG TEN NETWORK HD'

    # ---------------------------------------------------------------
    print("\nTest 1: normal reload returns a playlist with absolute segment URLs")
    p = make_proxy()
    prov = FakeProvider()
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(1)
    body = await get_body(p, prov, serve)
    results.append(report("playlist returned", body is not None))
    results.append(report("is a valid m3u8", body and body.startswith('#EXTM3U')))
    results.append(report("segment URLs absolute to edge node",
                          body and f'{EDGE}/hlsr/' in body))
    results.append(report("no relative segment lines left",
                          body and '\n/hlsr/' not in body))
    results.append(report("media sequence preserved",
                          body and '#EXT-X-MEDIA-SEQUENCE:121' in body))

    # ---------------------------------------------------------------
    print("\nTest 2: edge URL is cached, no token re-mint per reload")
    before_resolves = prov.resolve_calls
    for _ in range(5):
        await get_body(p, prov, serve)
    results.append(report("5 reloads caused 0 extra resolves",
                          prov.resolve_calls == before_resolves))
    results.append(report("5 reloads caused 5 playlist fetches",
                          prov.fetch_calls == 6))   # 1 from test 1 + 5

    # ---------------------------------------------------------------
    print("\nTest 3: a one-off 403 is absorbed by retry")
    prov.transient_403 = 1
    body = await get_body(p, prov, serve)
    results.append(report("caller still got a playlist", body is not None))
    results.append(report("still on the same account (no needless rotation)",
                          serve.source.priority == 1))

    # ---------------------------------------------------------------
    print("\nTest 4: a dead account rotates mid-stream, silently")
    p = make_proxy()
    prov = FakeProvider()
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(1)
    p.stream_source_map[serve.stream_key] = 1
    p.active_streams[serve.stream_key] = p.get_source_by_priority(1).add_stream(
        serve.stream_key, CH, '127.0.0.1')
    await get_body(p, prov, serve)          # healthy first
    prov.dead.add('ACCT0001')               # source 1 dies, like at 18:09:57
    body = await get_body(p, prov, serve)
    results.append(report("caller STILL got a valid playlist", body is not None and '#EXTM3U' in body))
    results.append(report("rotated off the dead account", serve.source.priority != 1))
    results.append(report("rotation was recorded", serve.rotations >= 1))
    results.append(report("stream bookkeeping followed the rotation",
                          p.stream_source_map[serve.stream_key] == serve.source.priority))
    results.append(report("dead source released",
                          serve.stream_key not in p.get_source_by_priority(1).active_streams))
    results.append(report("new source holds the stream",
                          serve.stream_key in serve.source.active_streams))

    # ---------------------------------------------------------------
    print("\nTest 5: the 18:09:57 scenario - account dies while ffmpeg reloads")
    print("  (ffmpeg must never see a 4xx; that is what killed it)")
    p = make_proxy()
    prov = FakeProvider()
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(1)
    p.channel_serves[CH] = serve      # _serve_channel_playlist must use THIS one
    # Exercise the layer ffmpeg actually talks to, and advance time between
    # reloads the way a real 10s reload cadence does, so the rotation
    # min-interval behaves as it would in production.
    class _Req:
        host = '127.0.0.1:8080'
        headers = {'Host': host}
    statuses = []
    for i in range(20):
        if i == 5:
            prov.dead.add('ACCT0001')
        if i == 12:
            prov.dead.add('ACCT0002')
        with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
            resp = await p._serve_channel_playlist(CH, _Req())
        statuses.append(resp.status == 200 and resp.text.startswith('#EXTM3U'))
        # 10 seconds pass before the next reload
        if serve.last_rotation:
            serve.last_rotation -= timedelta(seconds=10)
        if serve.last_good_time:
            serve.last_good_time -= timedelta(seconds=10)
        # ...and the global portal backoff ages with it, so a later account
        # failure can still rotate once the backoff window has passed.
        if getattr(p, 'portal_backoff_until', None):
            p.portal_backoff_until -= timedelta(seconds=10)
    results.append(report("all 20 reloads returned a valid playlist to ffmpeg", all(statuses)))
    results.append(report("rotated at least twice", serve.rotations >= 2))
    print(f"  rotations: {serve.rotations}, now on source {serve.source.priority}")

    # ---------------------------------------------------------------
    print("\nTest 6: every account dead -> last good playlist, never an error")
    p = make_proxy()
    prov = FakeProvider()
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(1)
    good = await get_body(p, prov, serve)
    results.append(report("got a good playlist first", good is not None))
    for a in ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
              'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']:
        prov.dead.add(a)
    body = await get_body(p, prov, serve)
    results.append(report("_get_playlist_body reports total failure", body is None))
    results.append(report("but a recent good playlist is retained",
                          serve.last_good_body is not None))
    results.append(report("and it is fresh enough to serve",
                          serve.stale_seconds() <= m.FailoverTuning.playlist_stale_seconds))

    # ---------------------------------------------------------------
    print("\nTest 7: rewrite handles absolute lines and comments untouched")
    p = make_proxy()
    raw = ('#EXTM3U\n#EXT-X-TARGETDURATION:11\n#EXTINF:10.0,\n'
           '/hlsr/tok/a/96182_1.ts\n#EXTINF:10.0,\n'
           'http://other.host/abs/96182_2.ts\n')
    out = p._rewrite_playlist(raw, f'{EDGE}/live/X/1/96182.m3u8?token=t')
    results.append(report("relative line made absolute to edge",
                          f'{EDGE}/hlsr/tok/a/96182_1.ts' in out))
    results.append(report("already-absolute line left alone",
                          'http://other.host/abs/96182_2.ts' in out))
    results.append(report("tags preserved", '#EXT-X-TARGETDURATION:11' in out))

    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
