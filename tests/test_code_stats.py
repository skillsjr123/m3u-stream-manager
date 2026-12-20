"""
The Provider responses helper: counts what the provider sends, judges each
code by how it behaved, and suggests a meaning. It never changes settings.

Run from this folder:  python test_code_stats.py
"""
import asyncio, json, os, sys, tempfile
from tempclean import remove_at_exit
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, get_body

S = m.ProviderCodeStats
T0 = 1_800_000_000.0
CH = 'BIG TEN NETWORK HD'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


def item(stats, key, now):
    return next((i for i in stats.summary(now=now) if i['key'] == key), None)


class Req:
    def __init__(self, body=None, headers=None):
        self._body = body
        self.headers = {'X-Requested-With': 'm3u-dashboard'} if headers is None else headers
        self.host = '127.0.0.1:8080'

    async def json(self):
        return self._body


def isolated_run(stats, code, n, start=T0):
    """`code` hits one account at a time while the others keep working."""
    t = start
    for i in range(n):
        acct = f'source{i % 3 + 1}'
        for other in ('source7', 'source8'):
            stats.record_ok(other, now=t + 5)
        stats.record_fail(code, acct, now=t)
        t += 300
    return t


def burst_run(stats, code, n, start=T0, body=None):
    """`code` hits several accounts within a few seconds."""
    t = start
    for i in range(n):
        for k in range(3):
            stats.record_fail(code, f'source{k + 1}', body, now=t + k)
        t += 300
    return t


async def main():
    results = []
    old = (set(m.ProviderResponses.refused_codes), set(m.ProviderResponses.rate_limit_codes),
           set(m.ProviderResponses.provider_error_codes), list(m.ProviderResponses.provider_error_text))
    m.ProviderResponses.refused_codes = {401, 403}
    m.ProviderResponses.rate_limit_codes = {429}
    m.ProviderResponses.provider_error_codes = set()
    m.ProviderResponses.provider_error_text = []

    print("\nTest 1: one account at a time while others work -> Account refused")
    s = S(path=None)
    end = isolated_run(s, 509, 6)
    it = item(s, '509', end + 120)
    results.append(report("all six judged isolated", it['pattern']['isolated'] == 6))
    results.append(report("suggests refused", it['meaning'] == 'refused'))
    results.append(report("no change needed when unlisted codes already count as refused",
                          it['change'] is False or it['current'] != 'refused'))
    results.append(report("unlisted and seen often -> needs attention", it['attention'] is True))
    results.append(report("explicit flag false (falls under any other code)", it['explicit'] is False))

    print("\nTest 2: 5xx across accounts -> provider error, a change")
    s = S(path=None)
    end = burst_run(s, 502, 5)
    it = item(s, '502', end + 120)
    results.append(report("judged widespread", it['pattern']['widespread'] == 15))
    results.append(report("suggests provider_error", it['meaning'] == 'provider_error'))
    results.append(report("flagged as a change", it['change'] is True and it['attention'] is True))
    results.append(report("strength strong at 15", it['strength'] == 'strong'))

    print("\nTest 3: a widespread non-5xx code keeps its current meaning")
    s = S(path=None)
    end = burst_run(s, 407, 4)
    it = item(s, '407', end + 120)
    results.append(report("suggests refused (current)", it['meaning'] == 'refused'))
    results.append(report("not a change", it['change'] is False))
    results.append(report("429 burst -> rate_limit",
                          item((lambda x: (burst_run(x, 429, 3), x)[1])(S(path=None)), '429', end + 99999)['meaning'] == 'rate_limit'))

    print("\nTest 4: a 200 error page across accounts -> provider-side phrase")
    s = S(path=None)
    page = '<html><body>FAILED TO CONNECT to http://10.1.2.3/abc?u=secret 42</body></html>'
    end = burst_run(s, 200, 3, body=page)
    it = next(i for i in s.summary(now=end + 120) if i['body'])
    results.append(report("link masked in sample", 'secret' not in it['sample'] and '[link]' in it['sample']))
    results.append(report("suggests provider_error", it['meaning'] == 'provider_error'))
    results.append(report("phrase taken from the page", it['phrase'] and 'FAILED TO CONNECT' in it['phrase']))
    m.ProviderResponses.provider_error_text = ['failed to connect']
    it = next(i for i in s.summary(now=end + 120) if i['body'])
    results.append(report("no change once the phrase is listed", it['change'] is False))
    m.ProviderResponses.provider_error_text = []

    print("\nTest 4b: a listed page that hits one account at a time is flagged, not 'looks right'")
    s = S(path=None)
    t = T0
    for i in range(9):
        for other in ('source7', 'source8'):
            s.record_ok(other, now=t + 5)
        s.record_fail(200, f'source{i % 3 + 1}', 'FAILED TO CONNECT', now=t)
        t += 300
    m.ProviderResponses.provider_error_text = ['Failed to connect', 'maintenance']
    it = next(i for i in s.summary(now=t + 120) if i['body'])
    results.append(report("treated as provider-side error today", it['current'] == 'provider_error'))
    results.append(report("suggests account refused", it['meaning'] == 'refused'))
    results.append(report("a change is suggested", it['change'] is True))
    results.append(report("needs a look", it['attention'] is True))
    results.append(report("names the listed phrase to take off", it.get('remove') == ['Failed to connect']))
    results.append(report("reason says why it is treated that way",
                          'Provider-side error text' in it['reason'] and 'Failed to connect' in it['reason']))
    m.ProviderResponses.provider_error_text = []
    it = next(i for i in s.summary(now=t + 120) if i['body'])
    results.append(report("unlisted, the same page needs no change", it['change'] is False
                          and it.get('remove') == []))

    print("\nTest 5: too little evidence -> no suggestion")
    s = S(path=None)
    end = isolated_run(s, 509, 4)
    it = item(s, '509', end + 120)
    results.append(report("meaning None", it['meaning'] is None))
    results.append(report("says how many more are needed", '4 of 5' in it['reason']))
    s.record_fail(0, 'source1', now=end)
    results.append(report("a hang (status 0) is not counted", '0' not in s.codes))

    print("\nTest 6: not judged until the window has passed")
    s = S(path=None)
    s.record_fail(403, 'source1', now=T0)
    s.evaluate(now=T0 + 10)
    results.append(report("still pending at +10s", s.codes['403']['unclear'] + s.codes['403']['isolated'] == 0
                          and len(s.pending) == 1))
    s.evaluate(now=T0 + S.WINDOW + 1)
    results.append(report("judged after the window", len(s.pending) == 0))

    print("\nTest 7: Keep hides it until the advice changes")
    s = S(path=None)
    end = burst_run(s, 502, 5)
    results.append(report("dismiss known key", s.dismiss('502', now=end + 120)))
    results.append(report("dismiss unknown key refused", not s.dismiss('nope')))
    it = item(s, '502', end + 120)
    results.append(report("no longer needs attention", it['attention'] is False and it['dismissed']))
    m.ProviderResponses.provider_error_codes = {502}
    it = item(s, '502', end + 120)
    results.append(report("after applying, nothing left to do", it['change'] is False))
    m.ProviderResponses.provider_error_codes = set()

    print("\nTest 8: saved and loaded; clear empties it")
    d = remove_at_exit(tempfile.mkdtemp())
    path = os.path.join(d, 'provider_codes.json')
    s = S(path=path)
    burst_run(s, 502, 2)
    s.save(force=True)
    s2 = S(path=path)
    results.append(report("counts survive a restart", s2.codes.get('502', {}).get('count') == 6))
    s2.clear()
    results.append(report("clear empties memory and file",
                          not s2.codes and json.load(open(path))['codes'] == {}))
    open(path, 'w').write('{not json')
    s3 = S(path=path)
    results.append(report("a broken file starts fresh", s3.codes == {}))

    print("\nTest 9: the proxy records what its fetches saw")
    if os.path.exists('provider_codes.json'):
        os.remove('provider_codes.json')
    p = make_proxy()
    prov = FakeProvider()
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(1)
    p.channel_serves[CH] = serve
    await get_body(p, prov, serve)
    results.append(report("a good fetch is counted as working",
                          bool(p.code_stats.recent_ok.get('source1'))))
    prov.dead.add('ACCT0001')
    await get_body(p, prov, serve)
    results.append(report("a refusal and its quick retries count once against the account",
                          p.code_stats.codes.get('403', {}).get('accounts', {}).get('source1', 0) == 1))

    print("\nTest 9b: repeats from one account within seconds are one incident")
    s = S(path=None)
    for dt in (0, 0.3, 0.8, 4):
        s.record_fail(509, 'source1', now=T0 + dt)
    results.append(report("four hits in 4s count once", s.codes['509']['count'] == 1 and len(s.pending) == 1))
    results.append(report("last seen still moves forward", s.codes['509']['last'] == T0 + 4))
    s.record_fail(509, 'source1', now=T0 + 30)
    s.record_fail(509, 'source2', now=T0 + 4.5)
    results.append(report("a later hit or another account counts", s.codes['509']['count'] == 3))

    print("\nTest 10: the API")
    r = await p.handle_provider_codes(Req())
    data = json.loads(r.text)
    results.append(report("GET lists the 403 with account names",
                          any(c['key'] == '403' and c['accounts'][0]['name'] for c in data['codes'])))
    r = await p.handle_provider_codes_dismiss(Req({'key': '403'}, headers={}))
    results.append(report("dismiss without the dashboard header refused", r.status == 403))
    r = await p.handle_provider_codes_dismiss(Req({'key': 'zzz'}))
    results.append(report("dismiss unknown key -> 404", r.status == 404))
    r = await p.handle_provider_codes_dismiss(Req({'key': '403'}))
    results.append(report("dismiss known key -> 200", r.status == 200))
    r = await p.handle_provider_codes_clear(Req(headers={'X-Requested-With': 'm3u-dashboard',
                                                         'Origin': 'http://evil.example'}))
    results.append(report("clear from a foreign site refused", r.status == 403))
    r = await p.handle_provider_codes_clear(Req())
    results.append(report("clear works", r.status == 200 and not p.code_stats.codes))
    if os.path.exists('provider_codes.json'):
        os.remove('provider_codes.json')

    (m.ProviderResponses.refused_codes, m.ProviderResponses.rate_limit_codes,
     m.ProviderResponses.provider_error_codes, m.ProviderResponses.provider_error_text) = old
    print(f"\n{sum(results)}/{len(results)} passed")
    return all(results)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
