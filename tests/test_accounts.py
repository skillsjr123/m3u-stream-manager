"""
Adding and removing accounts from the dashboard while the proxy runs.

An account that is carrying a stream must not be removed; an idle one is
removed from config.ini and from every place the proxy remembers it.

Run from this folder:  python test_accounts.py
"""
import asyncio, configparser, json, os, sys
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, get_body

CH = 'BIG TEN NETWORK HD'


class Req:
    def __init__(self, body):
        self._body = body
        self.headers = {'X-Requested-With': 'm3u-dashboard'}
        self.host = '127.0.0.1:8080'

    async def json(self):
        return self._body


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


async def remove(p, key):
    r = await p.handle_source_remove(Req({'key': key}))
    return r.status, json.loads(r.text)


async def main():
    results = []
    p = make_proxy()
    prov = FakeProvider()
    cfg_text = open(p.config_file).read()

    print("\nTest 1: an account serving a channel is kept")
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(2)
    p.channel_serves[CH] = serve
    await get_body(p, prov, serve)
    status, body = await remove(p, 'source2')
    results.append(report("refused with 409", status == 409))
    results.append(report("message says it is playing", 'playing' in body.get('error', '')))
    results.append(report("still loaded", p.get_source_by_priority(2) is not None))
    results.append(report("config.ini unchanged", open(p.config_file).read() == cfg_text))

    print("\nTest 2: an account with an active stream is kept")
    key = '10.0.0.5:' + CH
    p.active_streams[key] = p.get_source_by_priority(3).add_stream(key, CH, '10.0.0.5')
    status, _ = await remove(p, 'source3')
    results.append(report("refused with 409", status == 409))

    print("\nTest 3: an idle account is removed everywhere")
    p.stream_source_map['old:' + CH] = 4
    p.stream_assign_time['old:' + CH] = m.utcnow()
    p.failed_sources[CH] = {4, 5}
    p.channel_cache[4] = {CH: 'x'}
    p.round_robin_index = len(p.sources) - 1
    status, body = await remove(p, 'source4')
    results.append(report("accepted", status == 200 and body.get('ok')))
    results.append(report("gone from the source list", p.get_source_by_priority(4) is None))
    results.append(report("stale stream mapping dropped", 'old:' + CH not in p.stream_source_map
                          and 'old:' + CH not in p.stream_assign_time))
    results.append(report("failed-source sets cleaned", p.failed_sources[CH] == {5}))
    results.append(report("channel cache entry dropped", 4 not in p.channel_cache))
    c = configparser.ConfigParser()
    c.read(p.config_file)
    results.append(report("options removed from config.ini",
                          not [o for o in c.options('sources') if o.startswith('source4_')]))
    results.append(report("other options kept", c.get('sources', 'source5_url') == '/tmp/fake_src5.m3u'))
    results.append(report("settings payload no longer lists it",
                          'source4' not in [a['key'] for a in body['settings']['accounts']]))
    picked = p._get_next_available_source()
    results.append(report("account selection still works", picked is not None))

    print("\nTest 4: the stream on the kept account plays on")
    out = await get_body(p, prov, serve)
    results.append(report("playlist still served", out is not None and out.startswith('#EXTM3U')))
    results.append(report("still on its account", serve.source.priority == 2))

    print("\nTest 5: the last account cannot be removed")
    del p.channel_serves[CH]
    p.get_source_by_priority(3).active_streams.clear()
    p.active_streams.clear()
    for src in list(p.sources)[1:]:
        status, _ = await remove(p, src.config_key)
    results.append(report("all but one removed", len(p.sources) == 1))
    status, body = await remove(p, p.sources[0].config_key)
    results.append(report("last one refused", status == 409 and 'last' in body.get('error', '')))

    os.remove(p.config_file + '.bak') if os.path.exists(p.config_file + '.bak') else None
    print(f"\n{sum(results)}/{len(results)} passed")


asyncio.run(main())
