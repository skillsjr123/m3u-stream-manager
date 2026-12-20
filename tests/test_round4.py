"""
Round 4: making someone an admin needs the acting admin's password, whether
or not "Ask again before admin changes" is on. The answer carries
confirm_needed so the dashboard asks for it.
Run from this folder:  python test_round4.py
"""
import asyncio, json, os, sys, tempfile
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r4test'))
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
        r, j = await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
        await post(c, '/api/auth/onboard/done')
        r, j = await post(c, '/api/users/add', {'name': 'jim', 'password': PW + '1', 'role': 'viewer'})
        report("adding a viewer needs no password", r.status == 200)

        r, j = await post(c, '/api/users/update', {'name': 'jim', 'role': 'admin'})
        report(f"promote without a password: 403 asking for it ({r.status}, {j})",
               r.status == 403 and j.get('confirm_needed') is True and j.get('field') == 'confirm')
        report("...and jim is still a viewer", p.auth.user('jim')['role'] == 'viewer')
        p.login_throttle = m.LoginThrottle()
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'role': 'admin', 'confirm': 'not my password'})
        report(f"promote with a wrong password refused ({r.status})", r.status == 403 and p.auth.user('jim')['role'] == 'viewer')
        p.login_throttle = m.LoginThrottle()
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'role': 'admin', 'confirm': PW})
        report(f"promote with the password works ({r.status})", r.status == 200 and p.auth.user('jim')['role'] == 'admin')
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'role': 'viewer'})
        report(f"demote needs no password ({r.status})", r.status == 200 and p.auth.user('jim')['role'] == 'viewer')

        r, j = await post(c, '/api/users/add', {'name': 'ann', 'password': PW + '3', 'role': 'admin'})
        report(f"adding an admin without a password: 403 asking for it ({r.status})",
               r.status == 403 and j.get('confirm_needed') is True and not p.auth.user('ann'))
        r, j = await post(c, '/api/users/add', {'name': 'ann', 'password': PW + '3', 'role': 'admin', 'confirm': PW})
        report(f"adding an admin with the password works ({r.status})", r.status == 200 and p.auth.user('ann')['role'] == 'admin')

        p.sec_confirm_admin = 1
        p.login_throttle = m.LoginThrottle()
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'role': 'admin', 'confirm': PW})
        report(f"with Ask again on: one request with the password is enough ({r.status}, {j.get('error')})",
               r.status == 200 and p.auth.user('jim')['role'] == 'admin')
    finally:
        await c.close()
    # The Settings text and the changelog follow the move to People.
    sec = dict((g[0], g[2]) for g in m.SETTINGS_GROUPS)['security']
    report(f"Settings no longer sends users to Your account ({sec[-90:]})", 'Your account' not in sec and 'People' in sec)
    here = os.path.dirname(os.path.abspath(__file__))
    log = open(os.path.join(here, 'CHANGELOG.md'), encoding='utf-8').read()
    report("CHANGELOG has no 'Your account, Users' or 'What's new under Your account'",
           'Your account, Users' not in log and "What's new under Your account" not in log)
    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
