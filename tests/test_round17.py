"""
Round 17: color themes, saved per sign-in.

Run from this folder:  python test_round17.py
"""
import asyncio, json, os, sys, tempfile
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r17test'))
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


async def post(c, path, body=None, headers=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=headers or H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


async def main():
    print("\nTest 1: the lists")
    report("five themes, Dark first", tuple(getattr(m, 'THEME_MODES', ())) == ('dark', 'dim', 'tinted', 'black', 'light'))
    report("eight accents, Indigo first", tuple(getattr(m, 'THEME_ACCENTS', ())) == ('indigo', 'violet', 'pink', 'rose', 'orange', 'green', 'teal', 'blue'))

    p = make_proxy()
    p.sec_login = 1
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    c2 = None
    try:
        setup = open(m.AuthMixin.SETUP_FILE).read().strip()
        await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
        await post(c, '/api/auth/onboard/done')

        print("\nTest 2: defaults and saving")
        r = await c.get('/api/auth/state')
        st = await r.json()
        report("a new person gets Dark and Indigo", (st.get('user') or {}).get('theme') == {'mode': 'dark', 'accent': 'indigo'})
        r, j = await post(c, '/api/auth/theme', {'mode': 'light', 'accent': 'teal'})
        report("a choice is saved", r.status == 200 and j.get('theme') == {'mode': 'light', 'accent': 'teal'})
        with open(m.AuthMixin.AUTH_FILE, encoding='utf-8') as f:
            saved = json.load(f)
        users = saved.get('users') if isinstance(saved, dict) else saved
        me = next((u for u in users if u.get('name') == 'avery'), {})
        report("and kept with the person", me.get('theme') == {'mode': 'light', 'accent': 'teal'})
        r = await c.get('/api/auth/state')
        report("and sent back on the next load", ((await r.json()).get('user') or {}).get('theme') == {'mode': 'light', 'accent': 'teal'})

        print("\nTest 3: what is refused")
        bad = []
        for body in ({'mode': 'neon', 'accent': 'teal'}, {'mode': 'dark', 'accent': '#ff0000'},
                     {'mode': ['dark'], 'accent': 'teal'}, {}, {'mode': 'dark'}):
            r, _ = await post(c, '/api/auth/theme', body)
            if r.status != 400:
                bad.append((body, r.status))
        report("anything not on the lists (400)", not bad)
        r, _ = await post(c, '/api/auth/theme', {'mode': 'dark', 'accent': 'pink'},
                          headers={'Content-Type': 'application/json'})
        report("a request not from the dashboard (403)", r.status == 403)
        r = await c.get('/api/auth/state')
        report("refusals changed nothing", ((await r.json()).get('user') or {}).get('theme') == {'mode': 'light', 'accent': 'teal'})

        print("\nTest 4: viewers pick their own")
        r, _ = await post(c, '/api/users/add', {'name': 'jim', 'password': PW + '1', 'role': 'viewer'})
        c2 = TestClient(c.server)
        await c2.start_server()
        await post(c2, '/api/auth/login', {'name': 'jim', 'password': PW + '1'})
        await post(c2, '/api/auth/password', {'new_password': PW + '1b'})
        await post(c2, '/api/auth/onboard/done')
        r, j = await post(c2, '/api/auth/theme', {'mode': 'black', 'accent': 'violet'})
        report("a viewer can save a theme", r.status == 200)
        r = await c.get('/api/auth/state')
        report("without changing anyone else's", ((await r.json()).get('user') or {}).get('theme') == {'mode': 'light', 'accent': 'teal'})
        r = await c2.get('/api/auth/state')
        report("and gets theirs back", ((await r.json()).get('user') or {}).get('theme') == {'mode': 'black', 'accent': 'violet'})

        print("\nTest 5: an odd saved value")
        for u in p.auth.users:
            if u['name'] == 'avery':
                u['theme'] = {'mode': 'plaid', 'accent': 7}
        r = await c.get('/api/auth/state')
        report("a hand-edited theme falls back to the defaults",
               ((await r.json()).get('user') or {}).get('theme') == {'mode': 'dark', 'accent': 'indigo'})
    finally:
        if c2 is not None:
            await c2.close()
        await c.close()
    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
