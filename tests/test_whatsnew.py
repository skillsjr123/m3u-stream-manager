"""What's new: /api/changelog serves the CHANGELOG.md that shipped with the build."""
import asyncio, json, os, tempfile
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='wntest'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

results = []
H = {'X-Requested-With': 'm3u-dashboard', 'Content-Type': 'application/json'}
PW = 'correct horse battery'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


async def post(c, path, body=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=H)
    return r, await r.json()


async def main():
    beside = os.path.join(os.path.dirname(os.path.abspath(m.__file__)), 'CHANGELOG.md')
    report("the build ships a CHANGELOG.md beside the app", os.path.exists(beside))
    p = make_proxy()
    p.sec_login = 1
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    r = await c.get('/api/changelog')
    report("not shown before sign-in", r.status == 401)
    setup = open(m.AuthMixin.SETUP_FILE).read().strip()
    await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
    await post(c, '/api/auth/onboard/done')
    r = await c.get('/api/changelog')
    j = await r.json()
    report("an admin gets the history and the running version",
           r.status == 200 and j['version'] == m.APP_VERSION and f"## [{m.APP_VERSION}]" in j['text'])
    report("it is the same file as the one in the build", j['text'] == open(beside, encoding='utf-8').read())
    report("not cached", r.headers.get('Cache-Control') == 'no-store')
    await post(c, '/api/users/add', {'name': 'vee', 'password': PW + '1', 'role': 'viewer'})
    c2 = TestClient(c.server)
    await c2.start_server()
    await post(c2, '/api/auth/login', {'name': 'vee', 'password': PW + '1'})
    await post(c2, '/api/auth/password', {'new_password': PW + '22'})
    await post(c2, '/api/auth/onboard/done')
    r = await c2.get('/api/changelog')
    report("a viewer can read it too", r.status == 200)
    r = await c2.get('/api/settings')
    report("...but still can't read settings", r.status == 403)
    real = p.CHANGELOG_MAX
    p.CHANGELOG_MAX = 50
    r = await c.get('/api/changelog')
    report("a huge file is cut, not loaded whole", len((await r.json())['text']) == 50)
    p.CHANGELOG_MAX = real
    await c2.close()
    await c.close()
    print(f"\n{sum(results)}/{len(results)} checks passed")


asyncio.run(main())
