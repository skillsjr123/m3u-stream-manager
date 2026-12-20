"""
Stalled segment downloads: a provider segment that stops arriving part-way is
given up after segment_stall_seconds and downloaded again at once.

On 2026-12-14 the provider stalled mid-segment three times in 15 minutes
(02:40, 02:42, 02:54); each wait ran the full 30 s and froze CBS for ~40 s.
"""
import asyncio, logging, os, time
import importlib
from aiohttp import web

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
m.FailoverTuning.smooth_timestamps = 1
from test_serve import make_proxy

results = []
BODY = b'\x47' + b'\x00' * 187


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))
    return ok


class Grab(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, r):
        self.lines.append(r.getMessage())


hits = {}
# The fake provider writes after the proxy has hung up on it; that is the point.
logging.getLogger('aiohttp.server').disabled = True


async def edge(request):
    name = request.match_info['name']
    hits[name] = hits.get(name, 0) + 1
    if name == 'gone':
        return web.Response(status=404)
    if name == 'refused':
        return web.Response(status=407)
    resp = web.StreamResponse(headers={'Content-Type': 'video/mp2t'})
    await resp.prepare(request)
    await resp.write(BODY * 10)
    stall = (name == 'stall_once' and hits[name] == 1) or name == 'stall_always'
    if stall:
        await asyncio.sleep(30)
    if name == 'slow':                      # keeps sending, just slowly
        for _ in range(4):
            await asyncio.sleep(1.0)
            await resp.write(BODY)
    await resp.write(BODY * 10)
    await resp.write_eof()
    return resp


async def main():
    app = web.Application()
    app.router.add_get('/{name}.ts', edge)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f'http://127.0.0.1:{port}/'

    p = make_proxy()
    grab = Grab()
    m.logger.addHandler(grab)
    m.FailoverTuning.segment_stall_seconds = 2

    print("\nTest 1: a download that stalls once is retried and arrives")
    t = time.monotonic()
    st, data = await p._fetch_segment(base + 'stall_once.ts', 'CBS EAST HD')
    took = time.monotonic() - t
    report("arrives on the second try (200, full body)", st == 200 and data == BODY * 20)
    report(f"given up after the stall time, not 30 s ({took:.1f}s)", 1.5 < took < 6)
    report("downloaded twice", hits.get('stall_once') == 2)
    report("logs the stall", any("'CBS EAST HD' segment download stalled (nothing sent for 2s) - trying it again" in l for l in grab.lines))
    report("logs the recovery", any("'CBS EAST HD' segment arrived on the second try" in l for l in grab.lines))

    print("\nTest 2: a download that stalls every time is given up after two tries")
    grab.lines.clear()
    t = time.monotonic()
    st, data = await p._fetch_segment(base + 'stall_always.ts', 'CBS EAST HD')
    took = time.monotonic() - t
    report("returns no answer (0)", st == 0 and data is None)
    report(f"two stall periods, about 4 s ({took:.1f}s)", 3 < took < 9)
    report("warns once, saying the media server will ask again",
           sum('stalled (nothing sent for 2s) again - the media server will ask for it again' in l for l in grab.lines) == 1)

    print("\nTest 3: a slow download that keeps sending is not cut off")
    grab.lines.clear()
    st, data = await p._fetch_segment(base + 'slow.ts', 'CBS EAST HD')
    report("slow but steady download arrives whole", st == 200 and data == BODY * 24)
    report("downloaded once, nothing logged", hits.get('slow') == 1 and not grab.lines)

    print("\nTest 4: HTTP answers pass through without a retry")
    st404, _ = await p._fetch_segment(base + 'gone.ts', 'CBS EAST HD')
    st407, _ = await p._fetch_segment(base + 'refused.ts', 'CBS EAST HD')
    report("404 passes through", st404 == 404)
    report("407 passes through", st407 == 407)
    report("each asked only once", hits.get('gone') == 1 and hits.get('refused') == 1)

    print("\nTest 5: could not connect is retried and then reported in words")
    grab.lines.clear()
    st, _ = await p._fetch_segment('http://127.0.0.1:9/x.ts', 'CBS EAST HD')
    report("no answer", st == 0)
    print('    logged:', grab.lines)
    report("says 'could not connect', no address", any('could not connect' in l and 'again - the media server' in l for l in grab.lines)
           and not any('127.0.0.1' in l for l in grab.lines))

    print("\nTest 6: setting 0 restores the old behaviour (no stall limit, no retry)")
    m.FailoverTuning.segment_stall_seconds = 0
    hits.clear()
    st, data = await p._fetch_segment(base + 'slow.ts', 'CBS EAST HD')
    report("slow download still arrives", st == 200 and data == BODY * 24)
    st, _ = await p._fetch_segment(base + 'gone.ts', None)
    report("404 still passes through", st == 404)
    m.FailoverTuning.segment_stall_seconds = 2

    print("\nTest 7: the /aac/ route uses the same download")
    hits.clear()
    grab.lines.clear()
    tok = p._aac_token(base + 'stall_once.ts')

    class Req:
        match_info = {'token': tok}
        headers = {}
    r = await p.handle_aac_segment(Req())
    report("old /aac/ link recovers from a stall", r.status == 200 and hits.get('stall_once') == 2)
    report("logged without a channel name", any("a channel segment download stalled" in l for l in grab.lines))

    print("\nTest 8: the setting is listed and the export counts it")
    keys = [f['key'] if isinstance(f, dict) else getattr(f, 'key', None) for f in getattr(m, 'SETTINGS_FIELDS', [])]
    report("segment_stall_seconds in the settings keys", 'segment_stall_seconds' in m.FailoverTuning.KEYS
           if hasattr(m.FailoverTuning, 'KEYS') else 'segment_stall_seconds' in open(m.__file__, encoding='utf-8').read())
    src = open(m.__file__, encoding='utf-8').read()
    report("export summary line present", 'Segment downloads that stalled or failed' in src)

    m.logger.removeHandler(grab)
    await runner.cleanup()
    print(f"\n{sum(results)}/{len(results)} checks passed")


asyncio.run(main())
