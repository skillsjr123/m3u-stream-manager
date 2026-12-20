"""
Round 9, part 4: the rest of the failover and redaction sweep.
- Short-form IPv6 addresses are pseudonymized in support bundles, and the
  final check flags any public IPv6 that survives.
- A playlist that is not valid UTF-8 is still read (not counted as a hang).
- An account whose user name is all digits still has user and password cut
  out of support bundles.
- A provider playlist over the size cap is refused rather than read whole.
- URI="..." attributes (keys, init sections, alternate renditions) are made
  absolute against the edge, like segment lines.
Run from this folder:  python test_round9d.py
"""
import asyncio, sys, os
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy

results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


class BinResp:
    def __init__(self, data, status=200, length=None):
        self.status = status
        self._data = data
        self.content_length = length
        self.charset = None
        self.url = 'http://edge.example.com/x.m3u8'
        self.headers = {}

    async def text(self, *a, **k):
        return self._data.decode('utf-8')          # strict, like aiohttp

    async def read(self):
        return self._data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class BinSession:
    def __init__(self, resp):
        self.resp = resp

    def get(self, url, **kw):
        return self.resp

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


async def fetch(p, resp):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: BinSession(resp)):
        return await p._fetch_playlist_raw('http://edge.example.com/live/x.m3u8')


async def main():
    print("Short IPv6 in a support bundle")
    red = m.Redactor()
    line = 'client 2607:fb90:1a2b:3c4d::1 connected; peer 2001:db8::7 and fe80::1 and ::1 at 12:30:45'
    out = red.text(line)
    report("a short-form public IPv6 is replaced", '2607:fb90:1a2b:3c4d::1' not in out)
    report("private and loopback addresses and a clock time are kept",
           'fe80::1' in out and '::1 at' in out and '12:30:45' in out)
    fatal, sus = red.verify('left over 2607:fb90::1 here')
    report("the final check flags a public IPv6 that survived", 'public ip' in sus)
    fatal, sus = red.verify('clock 12:30:45 and fe80::1')
    report("the final check does not flag times or private addresses", 'public ip' not in sus)

    print("Playlist that is not valid UTF-8")
    p = make_proxy()
    status, body = await fetch(p, BinResp(b'#EXTM3U\n#EXTINF:6,Caf\xe9\n/hlsr/t/1.ts\n'))
    report("it is read as a playlist, not a transport error",
           status == 200 and body is not None and '#EXTM3U' in body)

    print("Oversized playlist")
    big = b'#EXTM3U\n' + b'#X\n' * (1024 * 1024)
    status, body = await fetch(p, BinResp(big, length=len(big)))
    report("a playlist over the cap is not read whole", body is None or len(body) <= getattr(m, 'PLAYLIST_MAX_BYTES', 2 * 1024 * 1024))
    status, body = await fetch(p, BinResp(big, length=None))
    report("also when the provider sends no length", body is None or len(body) <= getattr(m, 'PLAYLIST_MAX_BYTES', 2 * 1024 * 1024))

    print("All-digit account user name")
    red = m.Redactor()
    m.M3UHLSRedirectProxy._register_stream_url(red, 1, 'http://prov.example.com/live/1234567/987654/55.m3u8')
    out = red.text('GET /live/1234567/987654/55.m3u8 user 1234567 pass 987654 at 2026-12-15 10:11:12')
    report("user and password are cut out", '1234567' not in out and '987654' not in out)
    report("timestamps are untouched", '2026-12-15 10:11:12' in out)
    red2 = m.Redactor()
    m.M3UHLSRedirectProxy._register_stream_url(red2, 1, 'http://prov.example.com/hls/123/456.ts')
    report("a segment path is not taken for an account", '123' not in red2.secrets)

    print("URI attributes in a playlist")
    body = ('#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI="/keys/k1.key",IV=0x1\n'
            '#EXT-X-MAP:URI="init.mp4"\n#EXTINF:6,\n/hlsr/t/1.ts\n')
    out = p._rewrite_playlist(body, 'http://edge.example.com/hlsr/t/index.m3u8')
    report("a key URI is made absolute against the edge",
           'URI="http://edge.example.com/keys/k1.key"' in out and 'IV=0x1' in out)
    report("an init section URI is made absolute",
           'URI="http://edge.example.com/hlsr/t/init.mp4"' in out)
    report("other tags are unchanged", '#EXTINF:6,' in out)


asyncio.run(main())
n = sum(results)
print(f"\n{n}/{len(results)} passed")
sys.exit(0 if n == len(results) else 1)
