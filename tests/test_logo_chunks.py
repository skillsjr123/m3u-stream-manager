"""
A channel logo that arrives in several network pieces is served whole.

Dec 16, 2026: the BBC AMERICA HD logo showed only its top half on the live
dashboard. The fetch read the body with one StreamReader.read(n) call, which
returns as soon as the first piece arrives. This test serves logos from a real
local web server, written out in small pieces with pauses, so the read has to
keep going until the end.

Run from this folder:  python test_logo_chunks.py
"""
import asyncio, os, sys
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from aiohttp import web
from test_serve import make_proxy


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


PNG_HEAD = b'\x89PNG\r\n\x1a\n'
BIG = PNG_HEAD + bytes(range(256)) * 1200            # about 300 KB, under the cap
AT_CAP = PNG_HEAD + b'x' * (m.M3UHLSRedirectProxy.LOGO_MAX_BYTES - len(PNG_HEAD))
OVER = PNG_HEAD + b'x' * (m.M3UHLSRedirectProxy.LOGO_MAX_BYTES + 10)
SMALL = PNG_HEAD + b'y' * 300


async def piecewise(body):
    async def handler(request):
        resp = web.StreamResponse(headers={'Content-Type': 'image/png'})
        await resp.prepare(request)
        for i in range(0, len(body), 16 * 1024):
            await resp.write(body[i:i + 16 * 1024])
            await asyncio.sleep(0.01)
        await resp.write_eof()
        return resp
    return handler


class LReq(dict):
    def __init__(self, ch):
        super().__init__()
        self['user'] = {'name': 'x', 'role': 'admin'}
        self.query = {'channel': ch}; self.path = '/api/logo'; self.method = 'GET'; self.headers = {}


async def main():
    app = web.Application()
    app.router.add_get('/big.png', await piecewise(BIG))
    app.router.add_get('/cap.png', await piecewise(AT_CAP))
    app.router.add_get('/over.png', await piecewise(OVER))
    app.router.add_get('/small.png', await piecewise(SMALL))
    runner = web.AppRunner(app); await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0); await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f'http://127.0.0.1:{port}'

    p = make_proxy()
    p.channel_list = {
        'BIG': {'tvg_logo': f'{base}/big.png'},
        'CAP': {'tvg_logo': f'{base}/cap.png'},
        'OVER': {'tvg_logo': f'{base}/over.png'},
        'SMALL': {'tvg_logo': f'{base}/small.png'},
    }

    async def host_ok(self, url):
        return True
    ok = []
    print("\nTest 1: a logo sent in pieces arrives whole")
    with patch.object(m.M3UHLSRedirectProxy, '_logo_host_ok', host_ok):
        r_big = await p.handle_logo(LReq('BIG'))
        r_cap = await p.handle_logo(LReq('CAP'))
        r_over = await p.handle_logo(LReq('OVER'))
        r_small = await p.handle_logo(LReq('SMALL'))
    ok.append(report(f"300 KB logo served whole ({len(r_big.body or b'')} of {len(BIG)} bytes)",
                     r_big.status == 200 and r_big.body == BIG))
    ok.append(report("a logo exactly at the 512 KB cap is served whole",
                     r_cap.status == 200 and r_cap.body == AT_CAP))
    ok.append(report("a logo over the cap is still refused", r_over.status == 404))
    ok.append(report("a small logo still works", r_small.status == 200 and r_small.body == SMALL))

    await runner.cleanup()
    print(f"\n{sum(ok)}/{len(ok)} passed")
    sys.exit(0 if all(ok) else 1)


if __name__ == '__main__':
    asyncio.run(main())
