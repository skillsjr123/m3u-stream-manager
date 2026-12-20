"""
Who must use two-step sign-in: the three-way policy (Optional / Required for
admins / Required for everyone) and the lasting per-person requirement.
"""
import asyncio, json, os, tempfile, time
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='twosteptest'))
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
    return ok


async def post(c, path, body=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


def code_for(secret, ahead=0):
    return m.totp_code(secret, int(time.time() // 30) + ahead)


async def enroll(c):
    r, j = await post(c, '/api/auth/2fa/start', {})
    secret = j['secret']
    r, j = await post(c, '/api/auth/2fa/confirm', {'code': code_for(secret)})
    return r.status == 200, secret


async def signed_in_viewer(srv, name, pw):
    c = TestClient(srv)
    await c.start_server()
    r, j = await post(c, '/api/auth/login', {'name': name, 'password': pw})
    return c, r, j


async def main():
    p = make_proxy()
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()

    print("\nTest 1: the setting is a three-way choice")
    s = next(x for x in m.SETTINGS if x.section == 'security' and x.option == 'require_2fa')
    report("kind is choice with Optional / admins / everyone",
           s.kind == 'choice' and [o[0] for o in s.options] == ['0', '2', '1'] and s.default in ('0', 0))

    print("\nTest 2: first admin and a viewer")
    setup = open(m.AuthMixin.SETUP_FILE).read().strip()
    r, j = await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
    r, j = await post(c, '/api/auth/onboard/done')
    report("admin set up, two-step skipped", r.status == 200)
    r, j = await post(c, '/api/users/add', {'name': 'pat', 'password': PW + 'p', 'role': 'viewer'})
    c2, r, j = await signed_in_viewer(c.server, 'pat', PW + 'p')
    await post(c2, '/api/auth/password', {'new_password': PW + 'q'})
    r, j = await post(c2, '/api/auth/onboard/done')
    report("viewer set up, two-step skipped", r.status == 200 and (await c2.get('/status')).status == 200)
    st = await (await c.get('/api/auth/state')).json()
    report("state reports policy 0 and nothing required",
           st['two_step_policy'] == 0 and st['require_2fa'] is False and not st['user']['two_step_required'])

    print("\nTest 3: Required for admins (settings round-trip)")
    r, j = await post(c, '/api/settings', {'changes': {'security.require_2fa': '2'}})
    report("saved through the settings API", r.status == 200 and p.sec_require_2fa == 2)
    st = await (await c.get('/api/auth/state')).json()
    report("state: policy 2, legacy require_2fa false, admin must enroll",
           st['two_step_policy'] == 2 and st['require_2fa'] is False and st['enroll'] and st['user']['two_step_required'])
    report("the admin is held until set up (403 enroll)", (await c.get('/status')).status == 403)
    report("the viewer is not covered", (await c2.get('/status')).status == 200)
    ok, admin_secret = await enroll(c)
    report("admin sets it up and is let through", ok and (await c.get('/status')).status == 200)
    js = await (await c.get('/api/settings')).json()

    def find(o):
        if isinstance(o, dict):
            if o.get('key') == 'security.require_2fa' or (o.get('section') == 'security' and o.get('option') == 'require_2fa'):
                return o
            for v in o.values():
                f = find(v)
                if f: return f
        if isinstance(o, list):
            for v in o:
                f = find(v)
                if f: return f
    item = find(js) or {}
    report("settings read back '2' as a string", item.get('value') == '2')
    r, j = await post(c, '/api/settings', {'changes': {'security.require_2fa': '5'}})
    report("a value outside the three is refused", r.status == 400 and p.sec_require_2fa == 2)
    r, j = await post(c, '/api/auth/2fa/disable', {'password': PW, 'code': code_for(admin_secret)})
    report("admin can't turn it off while admins must use it",
           r.status == 409 and 'admins' in (j.get('error') or ''))
    r, j = await c.get('/api/users'), None
    users = {u['name']: u for u in (await r.json())['users']}
    report("users list marks the admin as required, the viewer not",
           users['avery']['two_step_required'] and not users['pat']['two_step_required'])

    print("\nTest 4: Required for everyone")
    r, j = await post(c, '/api/settings', {'changes': {'security.require_2fa': '1'}})
    st = await (await c2.get('/api/auth/state')).json()
    report("state: legacy require_2fa true, viewer must enroll", st['require_2fa'] is True and st['enroll'])
    report("viewer held until set up", (await c2.get('/status')).status == 403)
    r, j = await post(c, '/api/settings', {'changes': {'security.require_2fa': '0'}})
    report("back to Optional lets the viewer through again", (await c2.get('/status')).status == 200)

    print("\nTest 5: required for one person")
    r, j = await post(c, '/api/users/update', {'name': 'pat', 'require_two_step': 'yes'})
    report("non-boolean refused", r.status == 400)
    r, j = await post(c, '/api/users/update', {'name': 'pat', 'require_two_step': True})
    report("admin requires it for pat", r.status == 200 and j['user']['require_two_step'] and j['user']['two_step_required'])
    report("pat is held until set up", (await c2.get('/status')).status == 403)
    st = await (await c.get('/api/auth/state')).json()
    report("the admin (policy Optional) is not affected", not st['enroll'])
    ok, pat_secret = await enroll(c2)
    report("pat sets it up and is let through", ok and (await c2.get('/status')).status == 200)
    r, j = await post(c2, '/api/auth/2fa/disable', {'password': PW + 'q', 'code': code_for(pat_secret)})
    report("pat can't turn it off; the reason names the admin",
           r.status == 409 and 'admin requires' in (j.get('error') or ''))
    r, j = await post(c2, '/api/users/update', {'name': 'pat', 'require_two_step': False})
    report("a viewer can't lift it", r.status == 403)
    raw = json.load(open(m.AuthMixin.AUTH_FILE))
    report("the requirement is stored", any(u['name'] == 'pat' and u.get('require_two_step') for u in raw['users']))

    print("\nTest 6: Ask again before admin changes covers it")
    p.sec_confirm_admin = 1
    r, j = await post(c, '/api/users/update', {'name': 'pat', 'require_two_step': False})
    report("lifting it asks for the password again", r.status == 403)
    r, j = await post(c, '/api/users/update', {'name': 'pat', 'require_two_step': False,
                                               'confirm': PW, 'confirm_code': code_for(admin_secret, 1)})
    report("with the password (and code) it is lifted", r.status == 200 and not j['user']['require_two_step'])
    p.sec_confirm_admin = 0
    r, j = await post(c2, '/api/auth/2fa/disable', {'password': PW + 'q', 'code': code_for(pat_secret, 1)})
    report("now pat may turn it off", r.status == 200)

    print("\nTest 7: an unknown stored level falls back to Optional")
    p._apply_security_setting('require_2fa', '9') if hasattr(p, '_apply_security_setting') else None
    report("value 9 becomes 0", p.sec_require_2fa == 0)

    await c2.close()
    await c.close()
    print(f"\n{sum(results)}/{len(results)} passed")
    if not all(results):
        raise SystemExit(1)


asyncio.run(main())
