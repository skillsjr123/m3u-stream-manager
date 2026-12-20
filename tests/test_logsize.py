"""
Replays late Nov 2026: expired accounts answered playlist requests with binary
data instead of a playlist. Decoding failed and the proxy logged the error's
repr(), which carries the whole body - about a megabyte per line, 369 MB of
escaped bytes in the log. Every logged error is now capped.

Covers:
  1. a binary reply to a resolve keeps every log line short
  2. the stream still recovers on a working account

Run from this folder:  python test_logsize.py
"""
import asyncio, base64, io, logging, sys, os
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession, FakeResp

CH = 'BIG TEN NETWORK HD'
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'
JUNK = b'\x9d\xe3\xad\xcb' * 100000          # 400 KB of not-UTF-8


class T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class R:
    def __init__(self):
        self.match_info = {'channel': ENC}
        self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'
        self.transport = T()


class BinaryResp(FakeResp):
    async def text(self):
        return JUNK.decode('utf-8')           # raises, carrying all of JUNK

    async def read(self):
        return JUNK


class Sess(FakeSession):
    def get(self, url, **kw):
        acct = self.p.account_of(url)
        if acct in self.p.binary and '/live/' in url and 'token=' not in url:
            return BinaryResp(200, '', url)
        return super().get(url, **kw)


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


async def main():
    ok = []
    buf = io.StringIO()
    h = logging.StreamHandler(buf)
    h.setLevel(logging.DEBUG)
    m.logger.addHandler(h)
    old_level = m.logger.level
    m.logger.setLevel(logging.DEBUG)

    print("\nTest 1: a binary reply to a resolve keeps every log line short")
    prov = FakeProvider()
    prov.binary = {'ACCT0001'}               # source 1 has 'expired'
    p = make_proxy()
    try:
        with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: Sess(prov)):
            r = await p.handle_hls_playlist(R())
        placeholder = False
    except m.web.HTTPFound:
        r, placeholder = None, True
    longest = max((len(l) for l in buf.getvalue().splitlines()), default=0)
    ok.append(report(f"longest log line under 1000 chars (got {longest:,})", longest < 1000))
    # Since Round 9 the body is decoded with replacement characters, so the
    # reply is logged as a non-playlist answer instead of a decode error.
    ok.append(report("the bad reply was still logged",
                     'UnicodeDecodeError' in buf.getvalue() or 'but no playlist' in buf.getvalue()))

    print("\nTest 2: the viewer still gets a playlist from a working account")
    ok.append(report("playlist served", not placeholder and r.text.startswith('#EXTM3U')))

    m.logger.removeHandler(h)
    m.logger.setLevel(old_level)
    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
