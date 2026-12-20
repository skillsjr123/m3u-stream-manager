"""'HTTP 0' wording: a playlist fetch with no HTTP answer is logged in words."""
import asyncio, sys, importlib.util, aiohttp, logging, io
spec = importlib.util.spec_from_file_location('m', 'm3u_stream_manager.py')
m = importlib.util.module_from_spec(spec); sys.modules['m'] = m; spec.loader.exec_module(m)
ok = 0; bad = 0
def check(name, cond):
    global ok, bad
    print(('PASS ' if cond else 'FAIL ') + name); ok += cond; bad += (not cond)
P = m.M3UProxy if hasattr(m, 'M3UProxy') else None
cls = next(v for v in vars(m).values() if isinstance(v, type) and hasattr(v, '_fetch_playlist_raw'))
r = cls._no_answer_reason
check('timeout', r(asyncio.TimeoutError()) == f"timed out after {m.FailoverTuning.playlist_timeout:g}s")
check('disconnect', r(aiohttp.ServerDisconnectedError()) == 'the provider closed the connection')
check('payload', r(aiohttp.ClientPayloadError('x line.example.com:80')) == 'the reply was cut off')
check('other client error has no raw text', 'example' not in r(aiohttp.ClientOSError(1, 'host line.example.com:80')))
class O: pass
o = O(); o._fetch_errors = {'u': 'timed out after 6s'}
f = lambda s, u: cls._fetch_outcome(o, s, u)
check('real code unchanged', f(403, 'u') == 'HTTP 403')
check('no answer with reason', f(0, 'u') == 'no answer from the provider (timed out after 6s)')
check('reason consumed', 'u' not in o._fetch_errors)
check('no answer without reason', f(0, 'u') == 'no answer from the provider')
# _fetch_playlist_raw records the reason on a real timeout
class Slow:
    pass
async def run():
    from aiohttp import web
    async def h(req):
        await asyncio.sleep(3); return web.Response(text='#EXTM3U')
    app = web.Application(); app.router.add_get('/p', h)
    rn = web.AppRunner(app); await rn.setup(); site = web.TCPSite(rn, '127.0.0.1', 18999); await site.start()
    old = m.FailoverTuning.playlist_timeout; m.FailoverTuning.playlist_timeout = 1
    try:
        o2 = O(); o2._fetch_errors = {}
        o2.PROVIDER_UA = 'x'; o2._no_answer_reason = cls._no_answer_reason
        st, body = await cls._fetch_playlist_raw(o2, 'http://127.0.0.1:18999/p')
        check('status 0 on timeout', st == 0 and body is None)
        check('reason stored', o2._fetch_errors.get('http://127.0.0.1:18999/p') == 'timed out after 1s')
        m.FailoverTuning.playlist_timeout = 10
        st, body = await cls._fetch_playlist_raw(o2, 'http://127.0.0.1:1/p')
        check('connect failure reason', o2._fetch_errors.get('http://127.0.0.1:1/p') == 'could not connect')
    finally:
        m.FailoverTuning.playlist_timeout = old
        await rn.cleanup()
asyncio.run(run())
src = open('m3u_stream_manager.py', encoding='utf-8').read()
check('serve line wording', 'f"{self._fetch_outcome(0, serve.edge_url)} "' in src and "f\"(attempt {serve.attempts_on_source})\")" in src)
print(f'{ok}/{ok+bad} passed')
