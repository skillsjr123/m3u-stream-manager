"""
The two admin-enabled options from 2026-12-14:
  security.confirm_admin  - password (and two-step code) again before admin changes
  security.seg_expire / seg_minutes - sealed segment links that stop working
Both are off by default and change nothing until an admin turns them on.
"""
import asyncio, base64, json, os, tempfile, time
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='opttest'))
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


class Grab(m.logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, r):
        self.lines.append(r.getMessage())


async def post(c, path, body=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


async def main():
    grab = Grab()
    m.logger.addHandler(grab)
    p = make_proxy()
    p.sec_login = 1
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    setup = open(m.AuthMixin.SETUP_FILE).read().strip()
    await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
    await post(c, '/api/auth/onboard/done')

    print("\nTest 1: off by default, nothing changes")
    report("both options start off, lifetime 60 min",
           p.sec_confirm_admin == 0 and p.sec_seg_expire == 0 and p.sec_seg_minutes == 60)
    r, j = await post(c, '/api/users/add', {'name': 'kim', 'password': PW + '1', 'role': 'admin'})
    report("adding an admin needs the password even while it is off (no code)", r.status == 403 and j.get('confirm_needed')
           and not j.get('code_needed'))
    r, j = await post(c, '/api/users/add', {'name': 'kim', 'password': PW + '1', 'role': 'admin', 'confirm': PW})
    report("...and works with it", r.status == 200)
    r, j = await post(c, '/api/settings', {'changes': {'security.host_reset': False}})
    report("security settings save without it while it is off", r.status == 200)
    await post(c, '/api/settings', {'changes': {'security.host_reset': True}})
    tok = p._seg_token('http://prov.example/a/1.ts', 'Sky News', 1, False)
    report("segment links keep the old signed form", tok.count('.') == 1 and len(tok.rsplit('.', 1)[1]) == 20
           and p._seg_info(tok) == ('http://prov.example/a/1.ts', 'Sky News', 1, False))
    settings = await (await c.get('/api/settings')).json()
    keys = json.dumps(settings)
    report("all three appear in Settings", all(k in keys for k in ('confirm_admin', 'seg_expire', 'seg_minutes')))

    print("\nTest 2: Ask again before admin changes")
    r, j = await post(c, '/api/settings', {'changes': {'security.confirm_admin': True}})
    report("an admin can turn it on", r.status == 200 and p.sec_confirm_admin)
    r, j = await post(c, '/api/users/add', {'name': 'lee', 'password': PW + '1', 'role': 'admin'})
    report("adding an admin now asks for the password", r.status == 403 and j.get('confirm_needed')
           and j.get('field') == 'confirm' and not p.auth.user('lee'))
    r, j = await post(c, '/api/users/add', {'name': 'lee', 'password': PW + '1', 'role': 'admin', 'confirm': 'nope nope'})
    report("a wrong password is refused and counted", r.status == 403 and not p.auth.user('lee')
           and any('confirming an admin change' in l for l in grab.lines))
    r, j = await post(c, '/api/users/add', {'name': 'lee', 'password': PW + '1', 'role': 'admin', 'confirm': PW})
    report("the right password lets it through", r.status == 200 and p.auth.user('lee'))
    r, j = await post(c, '/api/users/add', {'name': 'viewer1', 'password': PW + '1', 'role': 'viewer'})
    report("adding a viewer is not asked about", r.status == 200)
    r, j = await post(c, '/api/users/update', {'name': 'viewer1', 'role': 'admin'})
    report("promoting asks", r.status == 403 and j.get('confirm_needed') and p.auth.user('viewer1')['role'] == 'viewer')
    r, j = await post(c, '/api/users/update', {'name': 'viewer1', 'role': 'admin', 'confirm': PW})
    report("promoting with the password works", r.status == 200 and p.auth.user('viewer1')['role'] == 'admin')
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'enabled': False})
    report("turning an account off asks", r.status == 403 and j.get('confirm_needed'))
    r, j = await post(c, '/api/users/remove', {'name': 'viewer1'})
    report("removing an admin asks", r.status == 403 and p.auth.user('viewer1'))
    r, j = await post(c, '/api/users/remove', {'name': 'viewer1', 'confirm': PW})
    report("removing with the password works", r.status == 200 and not p.auth.user('viewer1'))
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'password': PW + '2', 'confirm': PW})
    report("a password reset still uses its own check, once", r.status == 200)
    r, j = await post(c, '/api/settings', {'changes': {'security.host_reset': False}})
    report("Sign-in and access settings ask", r.status == 403 and j.get('confirm_needed') and p.sec_host_reset)
    r, j = await post(c, '/api/settings', {'changes': {'email.smtp_host': 'smtp.example.com'}})
    report("Email settings ask", r.status == 403 and j.get('confirm_needed'))
    r, j = await post(c, '/api/settings', {'changes': {'logging.backups': 4}})
    report("other settings don't", r.status == 200)
    r, j = await post(c, '/api/settings', {'changes': {'security.host_reset': True}})
    report("saving a security value unchanged doesn't ask", r.status == 200)

    print("\nTest 3: with two-step on, the code is asked for too")
    me = p.auth.user('avery')
    secret = m.new_totp_secret()
    me['totp'] = secret
    me['recovery'] = [m.hashlib.sha256(m._recovery_norm('abcd-efgh-ijkl').encode()).hexdigest()]
    p.auth.save()
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'role': 'viewer', 'confirm': PW})
    report("password alone asks for the code", r.status == 403 and j.get('code_needed') and j.get('field') == 'confirm_code')
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'role': 'viewer', 'confirm': PW, 'confirm_code': '000000'})
    report("a wrong code is refused", r.status == 403 and p.auth.user('kim')['role'] == 'admin')
    code = m.totp_code(secret, int(time.time()) // 30)
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'role': 'viewer', 'confirm': PW, 'confirm_code': code})
    report("password plus a current code works", r.status == 200 and p.auth.user('kim')['role'] == 'viewer')
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'role': 'admin', 'confirm': PW, 'confirm_code': code})
    report("the same code can't be used twice", r.status == 403)
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'role': 'admin', 'confirm': PW,
                                               'confirm_code': 'ABCD-EFGH-IJKL'})
    report("a recovery code works and is used up", r.status == 200 and not me['recovery'])
    me['totp'] = ''
    p.auth.save()

    print("\nTest 4: wrong passwords lock like sign-in does")
    p.login_throttle = m.LoginThrottle()
    for i in range(5):
        await post(c, '/api/users/update', {'name': 'kim', 'enabled': False, 'confirm': f'wrong {i}'})
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'enabled': False, 'confirm': PW})
    report("after 5 wrong tries even the right one waits", r.status == 429 and p.auth.user('kim')['enabled'])
    p.login_throttle = m.LoginThrottle()
    r, j = await post(c, '/api/settings', {'changes': {'security.confirm_admin': False}})
    report("turning the option off also asks", r.status == 403)
    r, j = await post(c, '/api/settings', {'changes': {'security.confirm_admin': False}, 'confirm': PW})
    report("...and works with the password", r.status == 200 and not p.sec_confirm_admin)

    print("\nTest 5: Segment links expire")
    r, j = await post(c, '/api/settings', {'changes': {'security.seg_expire': True}})
    report("an admin can turn it on", r.status == 200 and p.sec_seg_expire)
    url = 'http://prov.example:8080/live/USERNAME/PASSWORD/12345/seg-001.ts'
    tok = p._seg_token(url, 'Sky News', 3, True)
    raw = tok.rsplit('.', 1)[0][1:]
    clear = base64.urlsafe_b64decode(raw + '=' * (-len(raw) % 4))
    report("the link no longer shows the provider's address",
           tok.startswith('x') and b'prov.example' not in clear and b'PASSWORD' not in clear and 'prov' not in tok)
    report("it still opens to the same segment", p._seg_info(tok) == (url, 'Sky News', 3, True))
    t2 = p._seg_token(url, 'Sky News', 3, True)
    report("two links for the same segment differ", t2 != tok)
    bad = tok[:-1] + ('0' if tok[-1] != '0' else '1')
    report("a changed signature is refused", p._seg_info(bad) is None and p._open_token(bad)[0] == 'bad')
    flipped = tok[:5] + ('A' if tok[5] != 'A' else 'B') + tok[6:]
    report("a changed body is refused", p._open_token(flipped)[0] == 'bad')
    aac = p._aac_token(url)
    report("/aac/ links are sealed too", aac.startswith('x') and p._aac_url(aac) == url)

    real = time.time
    m.time.time = lambda: real() + 59 * 60
    still = p._open_token(tok)[0]
    m.time.time = lambda: real() + 61 * 60
    old = p._open_token(tok)[0]
    m.time.time = real
    report("works at 59 minutes, refused at 61", still == 'ok' and old == 'expired')

    p.sec_seg_minutes = 5
    m.time.time = lambda: real() + 6 * 60
    grab.lines.clear()
    r = await c.get(f'/seg/{tok}.ts')
    body = await r.text()
    r2 = await c.get(f'/seg/{tok}.ts')
    r3 = await c.get(f'/aac/{aac}.ts')
    m.time.time = real
    report("an expired /seg/ link gets 410 without touching the provider", r.status == 410 and 'expired' in body.lower())
    report("/aac/ too", r3.status == 410)
    warn = [l for l in grab.lines if 'segment link older than' in l]
    report("logged once per channel, without the address", r2.status == 410 and len(warn) == 2
           and "'Sky News'" in warn[0] and 'prov.example' not in ' '.join(warn))
    p.sec_seg_minutes = 60

    r = await c.get(f'/seg/{bad}.ts')
    report("a forged link is a plain 404", r.status == 404)
    p.sec_seg_expire = 0
    plain = p._seg_token(url, 'Sky News', 3, False)
    p.sec_seg_expire = 1
    report("links handed out before it was turned on stop working", p._open_token(plain)[0] == 'expired')
    p.sec_seg_expire = 0
    report("sealed links keep working (until their time) after it is turned off", p._open_token(tok)[0] == 'ok')
    r, j = await post(c, '/api/settings', {'changes': {'security.seg_minutes': 2}})
    report("the lifetime can't go below 5 minutes", r.status == 400)
    r, j = await post(c, '/api/settings', {'changes': {'security.seg_minutes': 90}})
    report("and can be changed", r.status == 200 and p.sec_seg_minutes == 90)

    await c.close()
    print(f"\n{sum(results)}/{len(results)} checks passed")


asyncio.run(main())
