"""
Sign-in, users, two-step codes, the media server key and public-facing mode.

Runs the real app (build_app with its middleware) on a local test server, so
every check goes through the same guard a browser or a media server would.
"""
import asyncio, base64, contextlib, io, json, os, re, tempfile, time
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='authtest'))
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


async def client_for(p):
    app = p.build_app()
    app.on_startup.clear()          # no Emby polling or provider work in tests
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    return c


async def post(c, path, body=None, headers=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=headers or H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


def fresh_client_cookies(c):
    c.session.cookie_jar.clear()


async def main():
    grab = Grab()
    m.logger.addHandler(grab)

    print("\nTest 1: building blocks")
    secret = base64.b32encode(b'12345678901234567890').decode()
    report("RFC 6238 test vector (T=59 -> 287082)", m.totp_code(secret, 59 // 30) == '287082'
           and m.totp_code(secret, 59 // 30, 8) == '94287082')
    now = 1_700_000_000
    code = m.totp_code(secret, now // 30)
    report("current code accepted", m.totp_match(secret, code, 0, now) == now // 30)
    report("one step of drift accepted", m.totp_match(secret, m.totp_code(secret, now // 30 - 1), 0, now) is not None)
    report("two steps off refused", m.totp_match(secret, m.totp_code(secret, now // 30 - 2), 0, now) is None)
    report("a code already used is refused", m.totp_match(secret, code, now // 30, now) is None)
    h = m.hash_password(PW)
    report("password hash verifies, wrong one does not", m.verify_password(PW, h) and not m.verify_password(PW + 'x', h))
    report("hash holds no password", PW not in h and h.startswith('scrypt$'))
    report("short password refused", m.password_problem('short') is not None and m.password_problem(PW) is None)
    codes, hashes = m.new_recovery_codes()
    report("10 recovery codes, kept only as hashes", len(codes) == 10 and all(c not in json.dumps(hashes) for c in codes))
    report("names: 3+ chars, no spaces", m.USERNAME_RE.match('avery') and not m.USERNAME_RE.match('jo')
           and not m.USERNAME_RE.match('a b c'))

    print("\nTest 2: every route has a known kind; unknown routes need a session")
    p = make_proxy()
    app = p.build_app()
    paths = sorted({r.resource.canonical for r in app.router.routes()})
    kinds = {path: p._route_kind(path.replace('{channel}', 'x').replace('{token}', 't')
                                 .replace('{filename}', 'f').replace('{id}', 'i')) for path in paths}
    report("dashboard data routes need a session",
           all(kinds[x] == 'session' for x in ('/status', '/logs', '/api/settings', '/api/users',
                                                '/api/support/build', '/api/security/stream-key')))
    report("tuner routes are media", kinds['/playlist.m3u'] == 'media' and kinds['/stream/{channel}.m3u8'] == 'media')
    report("signed segment routes", kinds['/seg/{token}.ts'] == 'signed' and kinds['/aac/{token}.ts'] == 'signed')
    report("only page, health and sign-in are open",
           {x for x, k in kinds.items() if k == 'open'} == {'/', '/health', '/api/auth/state', '/api/auth/login', '/api/auth/setup',
            '/api/auth/forgot', '/api/auth/forgot/confirm'})
    report("a route nobody listed needs a session", p._route_kind('/api/something-new') == 'session')

    print("\nTest 3: first-time setup with the code from the data folder")
    c = await client_for(p)
    r = await c.get('/status')
    report("status refused before setup (401)", r.status == 401)
    st = await (await c.get('/api/auth/state')).json()
    report("state says setup is needed", st['setup_needed'] and st['login_required'] and not st['signed_in'])
    setup = open(m.AuthMixin.SETUP_FILE).read().strip()
    report("setup code written, never logged", setup and not any(setup in l for l in grab.lines)
           and any('setup code from' in l for l in grab.lines))
    r, j = await post(c, '/api/auth/setup', {'code': 'wrong-code-here', 'name': 'avery', 'password': PW})
    report("wrong setup code refused", r.status == 403)
    r, j = await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW}, headers={'Content-Type': 'application/json'})
    report("setup without the dashboard header refused", r.status == 403)
    r, j = await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': 'short'})
    report("weak password refused", r.status == 400 and j.get('field') == 'password')
    r, j = await post(c, '/api/auth/setup', {'code': setup.upper(), 'name': 'avery', 'password': PW})
    report("setup works (code case-insensitive)", r.status == 200 and j['user']['role'] == 'admin')
    report("setup code removed", not os.path.exists(m.AuthMixin.SETUP_FILE))
    ck = r.cookies.get(m.SESSION_COOKIE)
    report("session cookie HttpOnly, SameSite=Lax, not Secure on plain http",
           ck and ck['httponly'] and ck['samesite'] == 'Lax' and not ck['secure'])
    report("setup reply starts the account setup", j.get('onboard') and j['user']['onboarding'] and not j['user']['pw_temp'])
    r = await c.get('/status')
    report("until it is finished, nothing else answers (403 onboard)", r.status == 403 and (await r.json()).get('onboard'))
    st = await (await c.get('/api/auth/state')).json()
    report("state says the account setup is unfinished", st['signed_in'] and st['onboard'])
    r, _ = await post(c, '/api/users/add', {'name': 'sneaky', 'password': PW, 'role': 'admin'})
    report("admin actions are refused during it", r.status == 403)
    r, j = await post(c, '/api/auth/onboard/done')
    report("finishing it (two-step skipped) works", r.status == 200 and not j['user']['onboarding'])
    report("finishing is logged", any("finished account setup (two-step sign-in skipped for now)" in l for l in grab.lines))
    report("signed in: status 200", (await c.get('/status')).status == 200)
    r, j = await post(c, '/api/auth/setup', {'code': setup, 'name': 'x2y', 'password': PW})
    report("setup cannot run twice", r.status == 409)
    raw = open(m.AuthMixin.AUTH_FILE).read()
    report("auth.json holds no password or cookie", PW not in raw and ck.value not in raw)

    print("\nTest 4: sign out, sign in, lockout")
    r, _ = await post(c, '/api/auth/logout')
    report("signed out: status 401", (await c.get('/status')).status == 401)
    grab.lines.clear()
    p.login_throttle = m.LoginThrottle()     # the wrong setup code above counted against this address
    for _ in range(4):
        r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': 'not the password'})
    report("wrong password: 401, same message as unknown name", r.status == 401 and j['error'] == 'Wrong name or password')
    r, j = await post(c, '/api/auth/login', {'name': 'nobody-here', 'password': 'whatever12345'})
    report("unknown name: same message", j.get('error') == 'Wrong name or password')
    report("attempted unknown names are not logged", not any('nobody-here' in l for l in grab.lines))
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': 'not the password'})
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW})
    report("5 failures lock sign-in, even with the right password (429)", r.status == 429)
    report("lockout logged", any('sign-in locked for 15 min' in l for l in grab.lines))
    p.login_throttle = m.LoginThrottle()
    r, j = await post(c, '/api/auth/login', {'name': 'AVERY', 'password': PW, 'remember': True})
    report("sign-in works after the lock (name case-insensitive)", r.status == 200)
    ck = r.cookies.get(m.SESSION_COOKIE)
    report("'keep me signed in' sets a 30-day cookie", ck and str(ck['max-age']) == str(30 * 86400))

    print("\nTest 5: users and roles")
    r, j = await post(c, '/api/users/add', {'name': 'jim', 'password': PW + '1', 'role': 'viewer'})
    report("admin adds a viewer", r.status == 200 and j['user']['role'] == 'viewer')
    r, j = await post(c, '/api/users/add', {'name': 'JIM', 'password': PW, 'role': 'viewer'})
    report("names are unique regardless of case", r.status == 409)
    r, j = await post(c, '/api/users/update', {'name': 'avery', 'role': 'viewer'})
    report("the last admin cannot be made a viewer", r.status == 409)
    r, j = await post(c, '/api/users/update', {'name': 'avery', 'enabled': False})
    report("the last admin cannot be turned off", r.status == 409)
    r, j = await post(c, '/api/users/remove', {'name': 'avery'})
    report("the last admin cannot be removed", r.status == 409)
    c2 = TestClient(c.server)
    await c2.start_server()
    r, j = await post(c2, '/api/auth/login', {'name': 'jim', 'password': PW + '1'})
    report("viewer signs in", r.status == 200 and j['user']['role'] == 'viewer')
    report("a password an admin set is temporary", j.get('onboard') and j['user']['pw_temp'])
    report("...so the dashboard waits", (await c2.get('/status')).status == 403)
    r, j = await post(c2, '/api/auth/onboard/done')
    report("setup can't finish before choosing a password", r.status == 409 and j.get('step') == 'password')
    r, j = await post(c2, '/api/auth/password', {'new_password': PW + '1'})
    report("the temporary password can't be kept", r.status == 400 and j.get('field') == 'new_password')
    r, j = await post(c2, '/api/auth/password', {'new_password': PW + '1b'})
    report("a fresh sign-in replaces it without retyping it", r.status == 200)
    r, j = await post(c2, '/api/auth/onboard/done')
    report("then setup finishes", r.status == 200 and not j['user']['pw_temp'])
    report("viewer sees status", (await c2.get('/status')).status == 200)
    codes403 = [(await c2.get(x)).status for x in ('/api/settings', '/logs', '/api/users', '/api/security/stream-key')]
    report("viewer may not read settings, logs, users or the key", codes403 == [403] * 4)
    r, _ = await post(c2, '/api/settings', {'changes': {}})
    report("viewer may not change settings", r.status == 403)
    r, _ = await post(c2, '/api/support/build', {})
    report("viewer may not build exports", r.status == 403)
    r, _ = await post(c2, '/api/reports', {'note': 'test mark'})
    report("viewer may mark a problem", r.status != 403)
    r, j = await post(c2, '/api/auth/password', {'password': PW + '1', 'new_password': PW + '2'})
    report("later changes need the current password", r.status == 403)
    r, j = await post(c2, '/api/auth/password', {'password': PW + '1b', 'new_password': PW + '2'})
    report("viewer changes own password", r.status == 200)
    r, j = await post(c, '/api/users/update', {'name': 'jim', 'enabled': False})
    report("admin turns jim off", r.status == 200 and not j['user']['enabled'])
    report("jim's open session stops working", (await c2.get('/status')).status == 401)
    r, j = await post(c2, '/api/auth/login', {'name': 'jim', 'password': PW + '2'})
    report("jim cannot sign in while off", r.status == 403)
    r, j = await post(c, '/api/users/update', {'name': 'jim', 'enabled': True, 'role': 'admin', 'confirm': PW})
    r, j = await post(c, '/api/users/update', {'name': 'avery', 'role': 'viewer'})
    report("with a second admin, the first can step down", r.status == 200)
    r, j = await post(c, '/api/users/update', {'name': 'avery', 'role': 'admin'})
    report("...but is now a viewer and cannot change roles", r.status == 403)
    r, j = await post(c2, '/api/auth/login', {'name': 'jim', 'password': PW + '2'})
    r, j = await post(c2, '/api/users/update', {'name': 'avery', 'role': 'admin', 'confirm': PW + '2'})
    report("jim (admin) makes avery admin again", r.status == 200)
    r, j = await post(c2, '/api/users/update', {'name': 'jim', 'role': 'viewer'})

    print("\nTest 6: two-step sign-in")
    r, j = await post(c, '/api/auth/2fa/start', {})
    report("starting right after sign-in needs no password", r.status == 200 and j['secret'] and j['uri'].startswith('otpauth://totp/'))
    sec = j['secret']
    r, j = await post(c, '/api/auth/2fa/confirm', {'code': '000000'})
    report("wrong code does not turn it on", r.status == 400)
    r, j = await post(c, '/api/auth/2fa/confirm', {'code': m.totp_code(sec, int(time.time() // 30))})
    report("right code turns it on and returns 10 recovery codes", r.status == 200 and len(j['recovery_codes']) == 10)
    rec = j['recovery_codes']
    raw = open(m.AuthMixin.AUTH_FILE).read()
    report("recovery codes are not stored as text", not any(x in raw for x in rec))
    fresh_client_cookies(c)
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW})
    report("password alone now asks for a code (no session yet)", j.get('need_code') and not r.cookies.get(m.SESSION_COOKIE))
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW, 'code': '123456'})
    report("wrong code refused", r.status == 401 and j.get('need_code'))
    used = m.totp_code(sec, int(time.time() // 30) + 1)
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW, 'code': used})
    report("right code signs in", r.status == 200)
    fresh_client_cookies(c)
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW, 'code': used})
    report("the same code cannot be used twice", r.status == 401)
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW, 'code': rec[0].upper().replace('-', ' ')})
    report("a recovery code works", r.status == 200)
    fresh_client_cookies(c)
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW, 'code': rec[0]})
    report("...only once", r.status == 401)
    p.login_throttle = m.LoginThrottle()
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': PW, 'code': rec[1]})

    print("\nTest 7: requiring two-step for everyone")
    p.sec_require_2fa = 1
    r, j = await post(c2, '/api/auth/login', {'name': 'jim', 'password': PW + '2'})
    report("jim (no two-step) is signed in but told to set it up", r.status == 200 and j.get('enroll'))
    r = await c2.get('/status')
    report("...and can do nothing else until he does", r.status == 403 and (await r.json()).get('enroll'))
    r, j = await post(c2, '/api/auth/2fa/start', {})
    r, j = await post(c2, '/api/auth/2fa/confirm', {'code': m.totp_code(j['secret'], int(time.time() // 30))})
    report("after setting it up, jim can see the dashboard", (await c2.get('/status')).status == 200)
    r, j = await post(c2, '/api/auth/2fa/disable', {'password': PW + '2', 'code': '000000'})
    report("cannot turn it off while it is required", r.status == 409)
    p.sec_require_2fa = 0
    r, j = await post(c, '/api/users/update', {'name': 'jim', 'reset_two_step': True})
    report("changing someone's two-step needs the admin's own password", r.status == 403 and j.get('field') == 'confirm')
    r, j = await post(c, '/api/users/update', {'name': 'jim', 'reset_two_step': True, 'confirm': PW})
    report("admin can reset someone's two-step", r.status == 200 and not j['user']['two_step'])

    print("\nTest 8: the media server key")
    report("key off: playlist open", (await c2.get('/playlist.m3u')).status == 200)
    fresh_client_cookies(c2)
    report("key off: playlist works with no sign-in", (await c2.get('/playlist.m3u')).status == 200)
    p.sec_stream_key = 1
    grab.lines.clear()
    report("key on: playlist without key refused (401)", (await c2.get('/playlist.m3u')).status == 401)
    report("refusal logged once, without the key", sum('refused a playlist request' in l for l in grab.lines) == 1)
    j = await (await c.get('/api/security/stream-key')).json()
    key = j['key']
    report("admin sees the key and the tuner URL", key and j['tuner_url'].endswith(f'/playlist.m3u?key={key}'))
    report("wrong key refused", (await c2.get('/playlist.m3u?key=nope')).status == 401)
    r = await c2.get(f'/playlist.m3u?key={key}')
    body = await r.text()
    urls = [l for l in body.splitlines() if l.startswith('http')]
    report("right key: playlist served, every channel link carries the key",
           r.status == 200 and urls and all(u.endswith(f'.m3u8?key={key}') for u in urls))
    report("channel route without key refused", (await c2.get('/stream/QklH.m3u8')).status == 401)
    report("signed segment routes are not blocked by the key (forged token -> 404)",
           (await c2.get('/seg/abc.def.ts')).status == 404)
    report("the dashboard key is not the session: no key access to status", (await c2.get(f'/status?key={key}')).status == 401)
    r, j = await post(c, '/api/security/stream-key/new')
    report("a new key replaces the old one", j['key'] != key and (await c2.get(f'/playlist.m3u?key={key}')).status == 401)
    p.sec_stream_key = 0

    print("\nTest 9: public-facing mode and the reverse proxy")
    p.sec_public_mode, p.sec_login = 1, 0
    report("public mode forces sign-in and the key", p.login_required and p.stream_key_required)
    report("...so status needs a session even with sign-in set off", (await c2.get('/status')).status == 401)
    p.sec_public_mode, p.sec_login = 0, 1
    p.sec_public_url = 'https://tv.example.com'
    p._trusted_nets = m.parse_cidrs('127.0.0.1')
    r = await c2.get('/playlist.m3u', headers={'X-Forwarded-Host': 'tv.example.com', 'X-Forwarded-Proto': 'https'})
    urls = [l for l in (await r.text()).splitlines() if l.startswith('http')]
    report("through the public URL, links use it", urls and all(u.startswith('https://tv.example.com/stream/') for u in urls))
    r = await c2.get('/playlist.m3u')
    urls = [l for l in (await r.text()).splitlines() if l.startswith('http')]
    report("from home, links keep the local address", urls and all(u.startswith('http://127.0.0.1:') for u in urls))
    r, j = await post(c2, '/api/auth/login', {'name': 'jim', 'password': PW + '2'},
                      headers={**H, 'X-Forwarded-Proto': 'https', 'X-Forwarded-For': '203.0.113.9'})
    ck = r.cookies.get(m.SESSION_COOKIE)
    report("behind trusted HTTPS proxy the cookie is Secure", r.status == 200 and ck['secure'])
    report("the real visitor address is logged", any("'jim' signed in from 203.0.113.9" in l for l in grab.lines))
    p._trusted_nets = []
    grab.lines.clear()
    r, j = await post(c2, '/api/auth/login', {'name': 'jim', 'password': PW + '2'},
                      headers={**H, 'X-Forwarded-Proto': 'https', 'X-Forwarded-For': '203.0.113.9'})
    ck = r.cookies.get(m.SESSION_COOKIE)
    report("an untrusted sender cannot claim HTTPS or another address",
           not ck['secure'] and any("'jim' signed in from 127.0.0.1" in l for l in grab.lines))
    r = await c2.get('/playlist.m3u', headers={'X-Forwarded-Host': 'tv.example.com'})
    urls = [l for l in (await r.text()).splitlines() if l.startswith('http')]
    report("...or the public host", urls and all(u.startswith('http://127.0.0.1:') for u in urls))
    p.sec_public_url = ''
    r = await c.post('/api/auth/login', data='{}', headers={**H, 'Origin': 'https://evil.example'})
    report("cross-site sign-in attempt refused", r.status == 403)

    print("\nTest 10: settings for this group")
    S = m._SETTINGS_BY_KEY
    try:
        m.coerce_setting(S['security.public_url'], 'https://tv.example.com/m3u')
        report("public URL with a folder refused", False)
    except ValueError:
        report("public URL with a folder refused", True)
    report("public URL trimmed to scheme and host", m.coerce_setting(S['security.public_url'], 'https://tv.example.com/') == 'https://tv.example.com')
    report("proxy list normalised", m.coerce_setting(S['security.trusted_proxies'], '172.17.0.1 172.18.0.0/16')
           == '172.17.0.1, 172.18.0.0/16')
    try:
        m.coerce_setting(S['security.trusted_proxies'], 'my-router')
        report("proxy list rejects names", False)
    except ValueError:
        report("proxy list rejects names", True)
    r, j = await post(c, '/api/settings', {'changes': {'security.login': False}})
    report("an admin can turn sign-in off from Settings", r.status == 200 and p.sec_login == 0)
    fresh_client_cookies(c2)
    report("...and the dashboard is open again", (await c2.get('/status')).status == 200)
    r, j = await post(c2, '/api/auth/password', {'password': 'x', 'new_password': 'y'})
    report("account routes say sign-in is off", r.status == 409)
    p.sec_login = 1

    print("\nTest 11: command-line reset")
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        rc = m.reset_login_cli('avery', m.AuthMixin.AUTH_FILE)
    tmp_pw = re.search(r'Temporary password: (\S+)', out.getvalue()).group(1)
    report("prints a temporary password", rc == 0 and len(tmp_pw) >= 16)
    report("never logged", not any(tmp_pw in l for l in grab.lines))
    fresh_client_cookies(c)
    r, j = await post(c, '/api/auth/login', {'name': 'avery', 'password': tmp_pw})
    report("running app picks it up; two-step cleared", r.status == 200 and not j.get('need_code'))
    report("...and the account setup starts again", j.get('onboard') and j['user']['pw_temp'])
    report("two-step was on, so it must be set up again", j['user']['must_enroll'] and j.get('enroll'))
    r, j = await post(c, '/api/auth/password', {'new_password': PW})
    r, j = await post(c, '/api/auth/onboard/done')
    report("setup can't finish without it", r.status == 409 and j.get('step') == 'twostep')
    r, j = await post(c, '/api/auth/2fa/start', {})
    dsec = j['secret']
    r, j = await post(c, '/api/auth/2fa/confirm', {'code': m.totp_code(dsec, int(time.time() // 30))})
    r, j = await post(c, '/api/auth/onboard/done')
    report("choosing a password and setting up two-step finishes it", r.status == 200 and not j['user']['must_enroll'])
    r, j = await post(c, '/api/users/update', {'name': 'jim', 'password': PW + '3', 'confirm': PW})
    report("an admin setting someone's password makes it temporary", r.status == 200 and j['user']['pw_temp']
           and j['user']['onboarding'])
    raw = open(m.AuthMixin.AUTH_FILE).read()
    report("auth.json still holds no password", PW not in raw and tmp_pw not in raw)
    p.sec_require_2fa = 1
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        m.reset_login_cli('ann', m.AuthMixin.AUTH_FILE)
    ann_pw = re.search(r'Temporary password: (\S+)', out.getvalue()).group(1)
    c3 = TestClient(c.server)
    await c3.start_server()
    r, j = await post(c3, '/api/auth/login', {'name': 'ann', 'password': ann_pw})
    r, j = await post(c3, '/api/auth/password', {'new_password': PW + 'ann'})
    r, j = await post(c3, '/api/auth/onboard/done')
    report("with two-step required, setup can't skip it", r.status == 409 and j.get('step') == 'twostep')
    r, j = await post(c3, '/api/auth/2fa/start', {})
    r, j = await post(c3, '/api/auth/2fa/confirm', {'code': m.totp_code(j['secret'], int(time.time() // 30))})
    r, j = await post(c3, '/api/auth/onboard/done')
    report("...and finishes once it is on", r.status == 200 and j['user']['two_step'])
    report("...logged as on", any("'ann' finished account setup (two-step sign-in on)" in l for l in grab.lines))
    await c3.session.close()
    p.sec_require_2fa = 0

    print("\nTest 12: exports hide the key and the sign-in names")
    red = m.Redactor()
    p._register_secrets(red)
    key = p.auth.stream_key()
    t = red.text(f"[AUTH] 'avery' signed in from 192.168.1.5; GET /playlist.m3u?key={key}")
    report("key and names replaced", key not in t and 'avery' not in t)

    print("\nTest 13: admin resets and recovery")
    p.login_throttle = m.LoginThrottle()
    r, j = await post(c, '/api/users/add', {'name': 'kim', 'password': PW + 'k', 'role': 'viewer'})
    c4 = TestClient(c.server)
    await c4.start_server()
    r, j = await post(c4, '/api/auth/login', {'name': 'kim', 'password': PW + 'k'})
    r, j = await post(c4, '/api/auth/password', {'new_password': PW + 'k2'})
    r, j = await post(c4, '/api/auth/2fa/start', {})
    ksec = j['secret']
    kstep = int(time.time() // 30)
    r, j = await post(c4, '/api/auth/2fa/confirm', {'code': m.totp_code(ksec, kstep)})
    krec = j['recovery_codes']
    r, j = await post(c4, '/api/auth/onboard/done')
    report("kim is set up with two-step", r.status == 200 and j['user']['two_step'])
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'force_enroll': True, 'confirm': 'wrong password'})
    report("a wrong admin password is refused and counted", r.status == 403
           and any("wrong password while changing another account" in l for l in grab.lines))
    p.login_throttle = m.LoginThrottle()
    r, j = await post(c, '/api/users/update', {'name': 'avery', 'force_enroll': True, 'confirm': PW})
    report("an admin can't force it on themselves here", r.status == 400)
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'force_enroll': True, 'confirm': PW})
    report("admin forces kim to set up two-step again", r.status == 200 and j['user']['must_enroll']
           and not j['user']['two_step'])
    report("...kim is signed out everywhere", (await c4.get('/status')).status == 401)
    r, j = await post(c4, '/api/auth/login', {'name': 'kim', 'password': PW + 'k2', 'code': krec[0]})
    report("...her password still works and old codes are gone (no code asked)", r.status == 200
           and j.get('onboard') and j.get('enroll'))
    report("...and nothing else answers until she sets it up", (await c4.get('/status')).status == 403)
    r, j = await post(c4, '/api/auth/onboard/done')
    report("...setup can't be skipped", r.status == 409 and j.get('step') == 'twostep')
    r, j = await post(c4, '/api/auth/2fa/start', {})
    ksec = j['secret']
    kstep = int(time.time() // 30)
    r, j = await post(c4, '/api/auth/2fa/confirm', {'code': m.totp_code(ksec, kstep)})
    r, j = await post(c4, '/api/auth/onboard/done')
    report("...and finishes once she has", r.status == 200 and j['user']['two_step'] and not j['user']['must_enroll'])

    r, j = await post(c, '/api/users/update', {'name': 'kim', 'temp_password': True, 'confirm': PW})
    temp = j.get('temp_password', '')
    report("admin makes a temporary password, shown once", r.status == 200 and len(temp) >= 16 and j['user']['pw_temp']
           and r.headers.get('Cache-Control') == 'no-store')
    report("...never logged or stored", not any(temp in l for l in grab.lines) and temp not in open(m.AuthMixin.AUTH_FILE).read())
    r, j = await post(c4, '/api/auth/login', {'name': 'kim', 'password': temp, 'code': m.totp_code(ksec, kstep + 1)})
    report("...kim signs in with it (two-step unchanged) and must choose her own", r.status == 200 and j.get('onboard')
           and j['user']['pw_temp'])
    r, j = await post(c4, '/api/auth/password', {'new_password': PW + 'k3'})
    r, j = await post(c4, '/api/auth/onboard/done')
    report("...which finishes her setup", r.status == 200)

    st = await (await c4.get('/api/auth/state')).json()
    report("the sign-in page knows server resets are on", st.get('host_reset') is True)
    fresh_client_cookies(c2)
    grab.lines.clear()
    r, j = await post(c2, '/api/auth/forgot', {'name': 'nobody-here'})
    report("unknown name: same answer, no file", r.status == 200 and j.get('ok') and not os.path.exists(m.AuthMixin.RESET_FILE))
    report("...and not logged", not any('nobody-here' in l for l in grab.lines))
    r, j2 = await post(c2, '/api/auth/forgot', {'name': 'KIM'})
    report("real name: the same answer", r.status == 200 and j2 == j)
    text = open(m.AuthMixin.RESET_FILE, encoding='utf-8').read()
    code = re.search(r": (\S+)\n", text).group(1)
    report("a code is written to the data folder", "'kim'" in text and len(code) == 14)
    report("...never logged or stored as text", not any(code in l for l in grab.lines)
           and code not in open(m.AuthMixin.AUTH_FILE).read()
           and any("password reset code for 'kim' written" in l for l in grab.lines))
    r, j = await post(c2, '/api/auth/forgot/confirm', {'name': 'kim', 'code': 'aaaa-bbbb-cccc'})
    report("a wrong code is refused", r.status == 401)
    r, j = await post(c2, '/api/auth/forgot/confirm', {'name': 'jim', 'code': code})
    report("kim's code does not work for another name", r.status == 401)
    r, j = await post(c2, '/api/auth/forgot/confirm', {'name': 'kim', 'code': code.upper()})
    report("the right code signs kim in to account setup", r.status == 200 and j.get('onboard') and j['user']['pw_temp']
           and j['user']['must_enroll'] and r.cookies.get(m.SESSION_COOKIE))
    report("...two-step is reset and must be set up again", not j['user']['two_step'])
    report("...the file is gone", not os.path.exists(m.AuthMixin.RESET_FILE))
    report("...her other sign-ins ended", (await c4.get('/status')).status == 401)
    report("...it is logged", any("'kim' reset their password with the code from the server" in l for l in grab.lines))
    r, j = await post(c4, '/api/auth/login', {'name': 'kim', 'password': PW + 'k3'})
    report("...her old password no longer works", r.status == 401)
    r, j = await post(c2, '/api/auth/password', {'new_password': PW + 'k4'})
    report("...she chooses a new one without knowing the old", r.status == 200)
    fresh_client_cookies(c2)
    r, j = await post(c2, '/api/auth/forgot/confirm', {'name': 'kim', 'code': code})
    report("a used code doesn't work again", r.status == 401)

    p.login_throttle = m.LoginThrottle()
    p.reset_throttle = m.LoginThrottle()
    r, j = await post(c2, '/api/auth/forgot', {'name': 'kim'})
    code = re.search(r": (\S+)\n", open(m.AuthMixin.RESET_FILE, encoding='utf-8').read()).group(1)
    for _ in range(5):
        await post(c2, '/api/auth/forgot/confirm', {'name': 'kim', 'code': 'zzzz-zzzz-zzzz'})
    p.login_throttle = m.LoginThrottle()
    r, j = await post(c2, '/api/auth/forgot/confirm', {'name': 'kim', 'code': code})
    report("5 wrong tries use the code up", r.status == 401 and not os.path.exists(m.AuthMixin.RESET_FILE))
    r, j = await post(c2, '/api/auth/forgot', {'name': 'kim'})
    code = re.search(r": (\S+)\n", open(m.AuthMixin.RESET_FILE, encoding='utf-8').read()).group(1)
    p.auth.user('kim')['reset']['expires'] = time.time() - 1
    r, j = await post(c2, '/api/auth/forgot/confirm', {'name': 'kim', 'code': code})
    report("an expired code is refused", r.status == 401)
    p.reset_throttle = m.LoginThrottle()
    for _ in range(5):
        r, j = await post(c2, '/api/auth/forgot', {'name': 'someone-else'})
    r, j = await post(c2, '/api/auth/forgot', {'name': 'someone-else'})
    report("asking for codes is limited (5 in 15 min)", r.status == 429)
    p.reset_throttle = m.LoginThrottle()
    r, j = await post(c, '/api/users/update', {'name': 'jim', 'enabled': False})
    r, j = await post(c2, '/api/auth/forgot', {'name': 'jim'})
    report("a turned-off account gets no code", r.status == 200 and not os.path.exists(m.AuthMixin.RESET_FILE))
    p.sec_host_reset = 0
    r, j = await post(c2, '/api/auth/forgot', {'name': 'kim'})
    r2, _ = await post(c2, '/api/auth/forgot/confirm', {'name': 'kim', 'code': 'aaaa-bbbb-cccc'})
    report("turned off in Settings: both refused", r.status == 403 and r2.status == 403)
    p.sec_host_reset = 1
    await c4.session.close()

    await c2.close()
    await c.close()
    m.logger.removeHandler(grab)
    print(f"\n{sum(results)}/{len(results)} checks passed")


asyncio.run(main())
