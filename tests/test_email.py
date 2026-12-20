"""
Email association: linking an address to an account, confirming it, signing
in with it, reset codes by email (two-step stays on), notices, and the
settings. Sending is replaced by a fake that keeps each message.
"""
import asyncio, json, os, re, smtplib, tempfile, time
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='mailtest'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

results = []
H = {'X-Requested-With': 'm3u-dashboard', 'Content-Type': 'application/json'}
PW = 'correct horse battery'
APP_PW = 'abcd efgh ijkl mnop'
sent = []          # (to, subject, body)
fail_with = []     # an exception to raise on the next send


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


def fake_send(self, to, subject, body):
    if fail_with:
        raise fail_with.pop()
    sent.append((to, subject, body))


async def post(c, path, body=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


def code_in(body, n=8):
    pat = r'\b([a-z0-9]{4}-[a-z0-9]{4})\b' if n == 8 else r'\b([a-z0-9]{4}-[a-z0-9]{4}-[a-z0-9]{4})\b'
    found = re.search(pat, body)
    return found.group(1) if found else None


async def settle():
    for _ in range(5):
        await asyncio.sleep(0.02)


async def main():
    grab = Grab()
    m.logger.addHandler(grab)
    m.M3UHLSRedirectProxy._send_mail_sync = fake_send

    print("\nTest 1: building blocks")
    report("valid addresses", m.valid_email('kim@example.com') and m.valid_email('a.b+c@sub.example.org'))
    report("not addresses", not m.valid_email('kim') and not m.valid_email('kim@') and not m.valid_email('a b@x.com')
           and not m.valid_email('kim@example.com\nBcc: x@y.z'))
    report("masked for the log", m.mask_email('kim@example.com') == 'k***@example.com')
    smtp_err = m.M3UHLSRedirectProxy._mail_error(smtplib.SMTPAuthenticationError(535, b'5.7.8 Username and Password not accepted'))
    report("a refused login says so, without the password", 'refused the username or app password' in smtp_err
           and APP_PW not in smtp_err)
    report("an unreachable server says so", 'could not reach' in m.M3UHLSRedirectProxy._mail_error(ConnectionRefusedError(111, 'refused')))

    p = make_proxy()
    p.sec_login = 1
    p.sec_host_reset = 1
    report("off by default", not p.mail_enabled and not p.mail_ready)
    by_key = {(s.section, s.option): s for s in m.SETTINGS}
    report("settings exist, password is a secret, port defaults to 587",
           by_key[('email', 'password')].kind == 'secret' and by_key[('email', 'smtp_port')].default == 587
           and by_key[('email', 'security')].default == 'starttls')
    report("no unencrypted choice", {o for o, _ in by_key[('email', 'security')].options} == {'starttls', 'ssl'})

    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    setup = open(m.AuthMixin.SETUP_FILE).read().strip()
    await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
    await post(c, '/api/auth/onboard/done')

    print("\nTest 2: settings")
    st = await (await c.get('/api/auth/state')).json()
    report("state says email is off", st.get('email') is False)
    r, j = await post(c, '/api/users/add', {'name': 'kim', 'password': PW + '1', 'role': 'viewer', 'email': 'kim@example.com'})
    report("linking an address needs email set up first", r.status == 400 and j.get('field') == 'email')
    r, j = await post(c, '/api/settings', {'changes': {'email.smtp_host': 'smtp.example.com', 'email.username': 'sender@example.com',
                                                       'email.password': APP_PW, 'email.enabled': 1}})
    report("email settings save", r.status == 200, ) or print('   ', r.status, j)
    report("applied live", p.mail_ready and p.mail_smtp_host == 'smtp.example.com' and p.mail_password == APP_PW.replace(' ', ''))
    r, j = await post(c, '/api/settings', {'changes': {'email.from_address': 'not an address'}})
    report("a bad Send from address is refused", r.status == 400)
    r, j = await post(c, '/api/settings', {'changes': {'email.smtp_host': 'smtp.example.com with space'}})
    report("a server name with spaces is refused", r.status == 400)
    cfg = await (await c.get('/api/settings')).json()
    report("the app password is never sent to the page", APP_PW.replace(' ', '') not in json.dumps(cfg))
    report("not in the log", not any(APP_PW.replace(' ', '') in l for l in grab.lines))
    st = await (await c.get('/api/auth/state')).json()
    report("state says email is on", st.get('email') is True)

    print("\nTest 3: test email")
    r, j = await post(c, '/api/email/test', {'to': 'nope'})
    report("needs an address", r.status == 400)
    r, j = await post(c, '/api/email/test', {'to': 'avery@example.com'})
    report("sends", r.status == 200 and sent and sent[-1][0] == 'avery@example.com')
    fail_with.append(smtplib.SMTPAuthenticationError(535, b'5.7.8 Username and Password not accepted'))
    r, j = await post(c, '/api/email/test', {'to': 'avery@example.com'})
    report("a failure is explained (502)", r.status == 502 and 'app password' in j.get('error', ''))
    report("log masks the address", any('[EMAIL] could not send' in l and 'a***@example.com' in l for l in grab.lines)
           and not any('avery@example.com' in l for l in grab.lines))

    print("\nTest 4: an admin links an address")
    sent.clear()
    r, j = await post(c, '/api/users/add', {'name': 'kim', 'password': PW + '1', 'role': 'viewer', 'email': 'kim@example.com'})
    report("admin adds kim with an address", r.status == 200 and j['user']['email'] == 'kim@example.com'
           and not j['user']['email_verified'] and j['user']['email_pending'])
    report("a confirm code goes to it", len(sent) == 1 and sent[0][0] == 'kim@example.com' and code_in(sent[0][2]))
    kim_code = code_in(sent[0][2])
    report("the code is stored only as a hash", kim_code not in open(m.AuthMixin.AUTH_FILE).read())
    r, j = await post(c, '/api/users/add', {'name': 'lee', 'password': PW + '1', 'role': 'viewer', 'email': 'KIM@example.com'})
    report("two accounts cannot share an address", r.status == 400 and 'Another account' in j.get('error', ''))
    r, j = await post(c, '/api/users/add', {'name': 'lee', 'password': PW + '1', 'role': 'viewer'})
    r, j = await post(c, '/api/users/update', {'name': 'lee', 'email': 'lee@example.com'})
    report("changing an address needs the admin's password", r.status == 403 and j.get('field') == 'confirm')
    r, j = await post(c, '/api/users/update', {'name': 'lee', 'email': 'bad', 'confirm': PW})
    report("a bad address is refused", r.status == 400 and j.get('field') == 'email')

    c2 = TestClient(c.server)
    await c2.start_server()
    r, j = await post(c2, '/api/auth/login', {'name': 'kim@example.com', 'password': PW + '1'})
    report("an unconfirmed address can't be used to sign in", r.status == 401)
    r, j = await post(c2, '/api/auth/login', {'name': 'kim', 'password': PW + '1'})
    report("kim signs in by name", r.status == 200 and j.get('onboard'))
    r, j = await post(c2, '/api/auth/email/confirm', {'code': 'zzzz-zzzz'})
    report("a wrong code is refused", r.status == 400 and j.get('field') == 'code')
    r, j = await post(c2, '/api/auth/email/confirm', {'code': kim_code.upper()})
    report("the right code confirms it (any case), even during setup", r.status == 200 and j['user']['email_verified'])
    report("confirmation logged with the address masked",
           any("'kim' confirmed their email address k***@example.com" in l for l in grab.lines))
    await post(c2, '/api/auth/password', {'new_password': PW + '2'})
    await post(c2, '/api/auth/onboard/done')
    await post(c2, '/api/auth/logout')
    r, j = await post(c2, '/api/auth/login', {'name': 'Kim@Example.com', 'password': PW + '2'})
    report("kim signs in with the address (any case)", r.status == 200 and j['user']['name'] == 'kim')
    await post(c2, '/api/auth/logout')
    p.login_throttle = m.LoginThrottle()
    for _ in range(5):
        await post(c2, '/api/auth/login', {'name': 'kim@example.com', 'password': 'wrong one here'})
    r, j = await post(c2, '/api/auth/login', {'name': 'kim', 'password': PW + '2'})
    report("failures by address count against the same account", r.status == 429)
    p.login_throttle = m.LoginThrottle()

    print("\nTest 5: resend, change and unlink")
    sent.clear()
    r, j = await post(c, '/api/users/update', {'name': 'lee', 'email': 'lee@example.com', 'confirm': PW})
    report("admin links lee's address", r.status == 200 and j['user']['email_pending'] and sent and sent[-1][0] == 'lee@example.com')
    c3 = TestClient(c.server)
    await c3.start_server()
    await post(c3, '/api/auth/login', {'name': 'lee', 'password': PW + '1'})
    r, j = await post(c3, '/api/auth/email/resend')
    report("lee can ask for a new code", r.status == 200 and len(sent) == 2)
    for _ in range(5):
        r, j = await post(c3, '/api/auth/email/resend')
    report("asking again is limited", r.status == 429)
    p.reset_throttle = m.LoginThrottle()
    lee_code = code_in(sent[-1][2])
    old_code = code_in(sent[0][2])
    r, j = await post(c3, '/api/auth/email/confirm', {'code': old_code})
    report("an older code stops working", r.status == 400 or old_code == lee_code)
    r, j = await post(c3, '/api/auth/email/confirm', {'code': lee_code})
    report("the newest works", r.status == 200 and j['user']['email_verified'])
    sent.clear()
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'email': 'kim2@example.com', 'confirm': PW})
    await settle()
    report("changing kim's address: new one waits to be confirmed", r.status == 200 and j['user']['email'] == 'kim2@example.com'
           and not j['user']['email_verified'])
    report("...the old address is told", any(t == 'kim@example.com' and 'changed' in s for t, s, _ in sent))
    report("...the new one gets a code", any(t == 'kim2@example.com' and code_in(b) for t, s, b in sent))
    r, j = await post(c2, '/api/auth/login', {'name': 'kim@example.com', 'password': PW + '2'})
    report("the old address no longer signs in", r.status == 401)
    r, j = await post(c3, '/api/auth/email/unlink', {'password': PW + '1'})
    report("during account setup, unlinking waits", r.status == 403 and j.get('onboard'))
    await post(c3, '/api/auth/password', {'new_password': PW + '3'})
    await post(c3, '/api/auth/onboard/done')
    await settle()
    sent.clear()
    r, j = await post(c3, '/api/auth/email/unlink', {'password': 'wrong one here'})
    report("unlinking your own needs your password", r.status == 403)
    r, j = await post(c3, '/api/auth/email/unlink', {'password': PW + '3'})
    await settle()
    report("lee unlinks", r.status == 200 and not j['user']['email'])
    report("...and the old address is told", any(t == 'lee@example.com' for t, _, _ in sent))

    print("\nTest 6: reset by email keeps two-step sign-in")
    # kim: confirm the new address, turn on two-step
    p.auth.user('kim')['email'] = 'kim@example.com'
    p.auth.user('kim')['email_verified'] = True
    p.auth.user('kim').pop('email_code', None)
    import base64
    secret = base64.b32encode(os.urandom(20)).decode()
    p.auth.user('kim')['totp'] = secret
    p.auth.save()
    sent.clear()
    c4 = TestClient(c.server)
    await c4.start_server()
    r, j = await post(c4, '/api/auth/forgot', {'name': 'kim@example.com'})
    await settle()
    report("forgot by address: same reply shape", r.status == 200 and j.get('email') is True and j.get('file'))
    report("a code is emailed", len(sent) == 1 and sent[0][0] == 'kim@example.com' and code_in(sent[0][2], 12))
    report("and one is written to the server file", os.path.exists(m.AuthMixin.RESET_FILE))
    report("the email mentions two-step stays on", 'Two-step sign-in stays on' in sent[0][2])
    mail_code = code_in(sent[0][2], 12)
    report("log names where it went, masked, never the code",
           any("emailed to k***@example.com" in l for l in grab.lines) and not any(mail_code in l for l in grab.lines))
    r, j = await post(c4, '/api/auth/forgot/confirm', {'name': 'kim@example.com', 'code': mail_code})
    report("the emailed code asks for the two-step code too", r.status == 200 and j.get('need_code'))
    report("...without using the code up", p.auth.user('kim').get('reset_mail'))
    r, j = await post(c4, '/api/auth/forgot/confirm', {'name': 'kim', 'code': mail_code, 'otp': '000000'})
    report("a wrong two-step code is refused", r.status == 401 and j.get('field') == 'otp')
    sent.clear()
    good = m.totp_code(secret, int(time.time()) // 30)
    r, j = await post(c4, '/api/auth/forgot/confirm', {'name': 'kim', 'code': mail_code, 'otp': good})
    await settle()
    report("emailed code + two-step code resets the password", r.status == 200 and j.get('onboard'))
    u = p.auth.user('kim')
    report("two-step sign-in is still on", bool(u.get('totp')) and not u.get('must_enroll'))
    report("both codes are used up (the file too)", not u.get('reset') and not u.get('reset_mail')
           and not os.path.exists(m.AuthMixin.RESET_FILE))
    report("a notice goes to the address", any('was reset' in s for _, s, _ in sent))
    r, j = await post(c4, '/api/auth/forgot/confirm', {'name': 'kim', 'code': mail_code, 'otp': good})
    report("the emailed code can't be used again", r.status == 401)

    print("\nTest 7: the server-file code still works as before")
    p.login_throttle = m.LoginThrottle()
    p.reset_throttle = m.LoginThrottle()
    await post(c4, '/api/auth/forgot', {'name': 'kim'})
    file_code = re.search(r": (\S+)\n", open(m.AuthMixin.RESET_FILE, encoding='utf-8').read()).group(1)
    r, j = await post(c4, '/api/auth/forgot/confirm', {'name': 'kim', 'code': file_code})
    u = p.auth.user('kim')
    report("file code: no two-step code needed, two-step must be set up again",
           r.status == 200 and not u.get('totp') and u.get('must_enroll'))
    report("...and the emailed code from the same request is used up too", not u.get('reset_mail'))
    await settle()

    print("\nTest 8: email only (server-file reset off)")
    p.sec_host_reset = 0
    p.reset_throttle = m.LoginThrottle()
    sent.clear()
    os.path.exists(m.AuthMixin.RESET_FILE) and os.remove(m.AuthMixin.RESET_FILE)
    r, j = await post(c4, '/api/auth/forgot', {'name': 'kim'})
    await settle()
    report("forgot still works by email", r.status == 200 and j.get('file') is None and j.get('email'))
    report("no server file is written", not os.path.exists(m.AuthMixin.RESET_FILE) and len(sent) == 1)
    r, j = await post(c4, '/api/auth/forgot', {'name': 'lee'})
    await settle()
    report("an account with no confirmed address: same reply, nothing sent", r.status == 200 and len(sent) == 1)
    p.mail_enabled = 0
    r, j = await post(c4, '/api/auth/forgot', {'name': 'kim'})
    report("both off: refused", r.status == 403)
    p.mail_enabled = 1
    p.sec_host_reset = 1

    print("\nTest 9: notices")
    sent.clear()
    r, j = await post(c, '/api/users/update', {'name': 'kim', 'temp_password': True, 'confirm': PW})
    await settle()
    report("an admin reset tells the account's address", any(t == 'kim@example.com' and 'admin changed' in s for t, s, _ in sent))

    print("\nTest 10: export")
    red = m.Redactor() if hasattr(m, 'Redactor') else None
    if red is not None:
        p._register_secrets(red)
        text = red.text(f"mail via sender@example.com to kim@example.com with {APP_PW.replace(' ', '')}") \
            if hasattr(red, 'text') else None
        if text is not None:
            report("export hides addresses and the app password", 'kim@example.com' not in text
                   and 'sender@example.com' not in text and APP_PW.replace(' ', '') not in text)

    await c4.session.close()
    await c3.session.close()
    await c2.session.close()
    await c.close()
    m.logger.removeHandler(grab)
    print(f"\n{sum(results)}/{len(results)} checks passed")


asyncio.run(main())
