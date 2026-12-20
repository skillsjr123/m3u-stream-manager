"""
Round 5 (F14): a server whose Provider-side error list is empty is offered
500, 502, 503, 504 once, under Settings, Provider responses. Keep hides the
offer for good. New installs get those codes through the sample config.ini.
Run from this folder:  python test_round5.py
"""
import asyncio, configparser, json, os, re, sys, tempfile
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r5test'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

HERE = os.path.dirname(os.path.realpath(__file__))   # realpath: the suite may run from a subst drive
# docker/config.ini in the public repository, release/docker/config.ini in the dev tree.
SAMPLE = next((x for x in (os.path.join(HERE, '..', 'docker', 'config.ini'),
                           os.path.join(HERE, '..', 'release', 'docker', 'config.ini')) if os.path.exists(x)),
              os.path.join(HERE, '..', 'docker', 'config.ini'))
results = []
H = {'X-Requested-With': 'm3u-dashboard', 'Content-Type': 'application/json'}
PW = 'correct horse battery'
P = m.ProviderResponses
KEY = 'default:provider_error'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


async def post(c, path, body=None, headers=H):
    r = await c.post(path, data=json.dumps(body or {}), headers=headers)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


async def hint(c):
    r = await c.get('/api/provider-codes')
    j = await r.json()
    return j.get('hint')


async def main():
    saved = (P.refused_codes, P.rate_limit_codes, P.provider_error_codes)
    p = make_proxy()
    stats_path = os.path.join(TMP, 'provider_codes.json')
    p.code_stats = m.ProviderCodeStats(stats_path)
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    try:
        setup = open(m.AuthMixin.SETUP_FILE).read().strip()
        await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
        await post(c, '/api/auth/onboard/done')

        P.refused_codes, P.rate_limit_codes, P.provider_error_codes = frozenset({403, 407}), frozenset({429, 888}), frozenset()
        h = await hint(c)
        report(f"empty list: the offer is there ({h})",
               bool(h) and h.get('key') == KEY and h.get('codes') == [500, 502, 503, 504]
               and h.get('list') == 'provider.provider_error_codes')

        P.provider_error_codes = frozenset({500})
        report("a list with any code: no offer", await hint(c) is None)
        P.provider_error_codes = frozenset()
        saved_other = P.other_codes
        P.other_codes = 'provider_error'
        report("Any other code already = Provider-side error: no offer", await hint(c) is None)
        P.other_codes = saved_other

        P.provider_error_codes = frozenset()
        P.refused_codes = frozenset({403, 407, 503})
        h = await hint(c)
        report(f"503 already under Account refused is left out ({h and h.get('codes')})",
               bool(h) and h.get('codes') == [500, 502, 504])
        P.refused_codes = frozenset({403, 407, 500, 502, 503, 504})
        report("every code already elsewhere: no offer", await hint(c) is None)
        P.refused_codes = frozenset({403, 407})

        r, j = await post(c, '/api/provider-codes/dismiss', {'key': KEY}, headers={'Content-Type': 'application/json'})
        report(f"Keep without the dashboard header is refused ({r.status})", r.status == 403)
        report("...and the offer is still there", await hint(c) is not None)

        await post(c, '/api/users/add', {'name': 'kid', 'password': PW + '1', 'role': 'viewer'})
        await post(c, '/api/auth/logout')
        await post(c, '/api/auth/login', {'name': 'kid', 'password': PW + '1'})
        r, j = await post(c, '/api/provider-codes/dismiss', {'key': KEY})
        report(f"a viewer cannot Keep ({r.status})", r.status == 403)
        await post(c, '/api/auth/logout')
        await post(c, '/api/auth/login', {'name': 'avery', 'password': PW})
        report("...and the offer is still there", await hint(c) is not None)

        r, j = await post(c, '/api/provider-codes/dismiss', {'key': KEY})
        report(f"Keep works ({r.status}, {j})", r.status == 200 and j.get('ok') is True)
        report("after Keep: no offer", await hint(c) is None)
        fresh = m.ProviderCodeStats(stats_path)
        fresh.load()
        p.code_stats = fresh
        report("after a restart: still no offer", await hint(c) is None)
        p.code_stats.clear()
        report("Clear history keeps the Keep", await hint(c) is None)

        r, j = await post(c, '/api/provider-codes/dismiss', {'key': 'default:nonsense'})
        report(f"an unknown offer key is a 404 ({r.status})", r.status == 404)
    finally:
        P.refused_codes, P.rate_limit_codes, P.provider_error_codes = saved
        await c.close()

    # The sample config.ini for new installs.
    ok = os.path.exists(SAMPLE)
    report("the sample config.ini exists", ok)
    if ok:
        text = open(SAMPLE, encoding='utf-8').read()
        cp = configparser.ConfigParser()
        cp.read_string(text)
        report("it has server, sources, emby and provider",
               all(cp.has_section(s) for s in ('server', 'sources', 'emby', 'provider')))
        report("no home addresses or keys in it",
               not re.search(r'192\.168\.|10\.\d+\.\d+\.\d+|[0-9a-f]{32}|password\s*=\s*\S', text, re.I)
               and cp.get('emby', 'api_key', fallback='') == '')
        P.provider_error_codes = frozenset()
        q = m.M3UHLSRedirectProxy(SAMPLE)
        report(f"loading it gives Provider-side error 500, 502, 503, 504 ({m.format_codes(P.provider_error_codes)})",
               P.provider_error_codes == frozenset({500, 502, 503, 504}))
        P.refused_codes, P.rate_limit_codes, P.provider_error_codes = saved
        report("its sources load in order", [s.priority for s in q.sources] == [1, 2])
    for junk in ('null', '[[1]]', '"text"', '{"a": 1}'):
        path = os.path.join(TMP, 'junk_codes.json')
        with open(path, 'w') as f:
            f.write('{"version": 1, "codes": {}, "hints_dismissed": %s}' % junk)
        try:
            st = m.ProviderCodeStats(path)
            st.load()
            ok = st.hints_dismissed == set()
        except Exception as e:
            ok = False
        report(f"a hand-edited hints_dismissed of {junk} loads as nothing dismissed", ok)
    app_src = open(m.__file__, encoding='utf-8').read()
    dash = open(os.path.join(os.path.dirname(m.__file__), 'dashboard.html'), encoding='utf-8').read()
    stale = [t for t in ('Your account, Users', 'Your account, Media server key') if t in app_src or t in dash]
    report(f"nothing points at Your account for Users or the media server key ({stale})", not stale)
    report("the code default for Provider-side error stays empty",
           m._SETTINGS_BY_KEY['provider.provider_error_codes'].default in ('', None))

    passed = sum(results)
    print(f"{passed}/{len(results)} passed")
    sys.exit(0 if passed == len(results) else 1)


if __name__ == '__main__':
    asyncio.run(main())
