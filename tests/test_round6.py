"""
Round 6: leftovers from Rounds 4-5 and the second critique (server side).
- A blank password on a change to someone's way in is asked for again, not counted as a wrong one.
- While sign-in is locked out for too many wrong tries, that check waits like every other one.
- Settings carry an advanced flag, and no label uses the old engineer terms.
Run from this folder:  python test_round6.py
"""
import asyncio, json, os, sys, tempfile
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r6test'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

results = []
H = {'X-Requested-With': 'm3u-dashboard', 'Content-Type': 'application/json'}
PW = 'correct horse battery'
JARGON = ('zombie', 'ghost', 'coalesce', 'starvation', 'blip', 'probe', 're-mint', 'lock wait', 'polls missing')


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


async def post(c, path, body=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


async def main():
    p = make_proxy()
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    try:
        setup = open(m.AuthMixin.SETUP_FILE).read().strip()
        await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
        await post(c, '/api/auth/onboard/done')
        await post(c, '/api/users/add', {'name': 'jim', 'password': PW + '1', 'role': 'viewer'})

        struck = []
        real = p._login_failed
        p._login_failed = lambda *a, **k: (struck.append(a), real(*a, **k))[1]
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': ''})
        report(f"blank password: asked again ({r.status}, {j})",
               r.status == 403 and j.get('field') == 'confirm' and 'password' in (j.get('error') or '').lower())
        report(f"...and not counted as a wrong password ({len(struck)})", not struck)

        p.login_throttle.wait = lambda *keys: 120
        before = p.auth.user('jim')['pw']
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': PW})
        report(f"locked out: waits like sign-in ({r.status}, {j.get('error')})", r.status == 429 and 'Wait' in (j.get('error') or ''))
        report("...and nothing changed", p.auth.user('jim')['pw'] == before)
        del p.login_throttle.wait
        # A burst of parallel guesses: tries still being checked count toward the limit.
        p.login_throttle.inflight["user:avery"] = p.login_throttle.LIMIT
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': PW})
        report(f"tries in flight count toward the limit ({r.status}, {j.get('error')})", r.status == 429)
        p.login_throttle.inflight.pop("user:avery", None)
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': PW})
        report(f"after the wait the right password works ({r.status})", r.status == 200)

        r = await c.get('/api/settings')
        j = await r.json()
        fields = j.get('fields', [])
        report(f"settings carry an advanced flag ({len(fields)} fields)", fields and all('advanced' in f for f in fields))
        adv = {f['key'] for f in fields if f.get('advanced')}
        report(f"some settings are advanced ({len(adv)})", 15 <= len(adv) <= 35)
        report("the everyday ones are not", not adv & {'accounts.watch_cap_hours', 'emby.url', 'emby.api_key',
                                                         'provider.refused_codes', 'security.require_login'})
    finally:
        await c.close()

    bad = [s.label for s in m.SETTINGS if any(w in (s.label + ' ' + s.help).lower() for w in JARGON)]
    report(f"no engineer terms in labels or help ({bad})", not bad)
    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
