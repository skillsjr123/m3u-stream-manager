"""
Regression checks for the 2026-12-14 security review: placeholder path
traversal, security headers, settings line injection, parallel sign-in
guesses, X-Forwarded-For with ports, Secure cookie through the public URL,
credentials in logged URLs, and one account change at a time.
"""
import asyncio, json, os, tempfile
from tempclean import remove_at_exit
import importlib
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='sectest'))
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


async def post(c, path, body=None, headers=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=headers or H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


async def main():
    grab = Grab()
    m.logger.addHandler(grab)

    print("\nTest 1: building blocks")
    report("ports and brackets come off X-Forwarded-For hops",
           m._strip_port('1.2.3.4:5678') == '1.2.3.4' and m._strip_port('[2001:db8::1]:80') == '2001:db8::1'
           and m._strip_port('2001:db8::1') == '2001:db8::1' and m._strip_port('1.2.3.4') == '1.2.3.4')
    report("log_safe removes line breaks", '\n' not in m.log_safe('a\nb c') and m.log_safe('Sky News') == 'Sky News')
    import dataclasses
    base = next(s for s in m.SETTINGS if s.kind == 'phrases')
    text_setting = dataclasses.replace(base, kind='text') if dataclasses.is_dataclass(base) else base._replace(kind='text')
    for bad in ('a [security]', 'a b', 'a\x85b', 'a\nb'):
        try:
            m.coerce_setting(text_setting, bad)
            ok = False
        except ValueError:
            ok = True
        if not ok:
            break
    report("settings refuse line separators (U+2028, U+2029, NEL, newline)", ok)
    ini = '[a]\nx = 1 [security]\nlogin = 0\n'
    out = m.ini_update(ini, {('a', 'y'): '2'})
    report("the INI writer splits only on real line ends", out.count('[security]') == 1 and ' ' in out
           and out.splitlines()[0] == '[a]')
    report("CRLF files stay CRLF", m.ini_update('[a]\r\nx = 1\r\n', {('a', 'x'): '2'}) == '[a]\r\nx = 2\r\n')
    t = m.LoginThrottle()
    took = [t.begin('k') for _ in range(8)]
    report("only 5 tries can be in flight for one key", took.count(True) == 5)
    for _ in range(5):
        t.end('k')
    report("finished tries free their slots", t.begin('k'))

    p = make_proxy()
    p.sec_login = 1
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()

    print("\nTest 2: placeholder files")
    os.makedirs('placeholder', exist_ok=True)
    with open(os.path.join('placeholder', 'channel_down.ts'), 'wb') as f:
        f.write(b'\x47' * 188)
    with open('secret_probe.txt', 'w') as f:
        f.write('NOT-FOR-YOU')
    # The channel-down video is now a live loop: a playlist at the old
    # address, and segments by kind / version / number. Nothing reads a file
    # named in the URL any more.
    r = await c.get('/placeholder/channel_down.m3u8')
    text = await r.text()
    report("the channel-down video is served", r.status == 200 and '#EXTINF' in text)
    seg = next((ln for ln in text.splitlines() if ln.endswith('.ts')), '')
    seg_path = seg[seg.index('/placeholder/'):] if '/placeholder/' in seg else '/placeholder/x'
    r = await c.get(seg_path)
    report("and its segments", r.status == 200 and (await r.read())[:1] == b'\x47')
    leaked = []
    for path in ('/placeholder/..%2Fsecret_probe.txt', '/placeholder/%2E%2E%2Fsecret_probe.txt',
                 '/placeholder/..%5Csecret_probe.txt', '/placeholder/%2Fetc%2Fpasswd',
                 '/placeholder/..%2Fconfig.ini', '/placeholder/..%2F..%2Fsecret_probe.txt',
                 '/placeholder/channel_down.ts', '/placeholder/..%2F/1/1.ts',
                 '/placeholder/channel_down/1/..%2F..%2Fsecret_probe.txt',
                 '/placeholder/channel_down/999/1.ts', '/placeholder/channel_down/1/-1.ts'):
        r = await c.get(path)
        body = await r.read()
        if r.status != 404 or b'NOT-FOR-YOU' in body:
            leaked.append(path)
    report("no file outside it can be read (../, %2E%2E, \\, absolute)", not leaked) or print('    ', leaked)
    os.remove('secret_probe.txt')

    print("\nTest 3: headers")
    r = await c.get('/')
    report("dashboard: CSP with frame-ancestors 'none' and X-Frame-Options",
           "frame-ancestors 'none'" in r.headers.get('Content-Security-Policy', '')
           and r.headers.get('X-Frame-Options') == 'DENY')
    csp = r.headers.get('Content-Security-Policy', '')
    # Since Round 21 the page's own scripts are named by hash and no other inline script may run.
    script_src = next((part for part in csp.split(';') if part.strip().startswith('script-src')), '')
    report("dashboard: the built-in font may load (font-src 'self' data:), nothing else is loosened",
           "font-src 'self' data:" in csp and "default-src 'self';" in csp
           and "'self'" in script_src and "'sha256-" in script_src and 'unsafe' not in script_src)
    report("dashboard: nosniff, no-referrer, no-store", r.headers.get('X-Content-Type-Options') == 'nosniff'
           and r.headers.get('Referrer-Policy') == 'no-referrer' and r.headers.get('Cache-Control') == 'no-store')
    r = await c.get('/api/auth/state')
    report("API replies are not cached", r.headers.get('Cache-Control') == 'no-store')
    r = await c.get('/placeholder/channel_down.m3u8')
    report("media replies get nosniff", r.headers.get('X-Content-Type-Options') == 'nosniff')

    print("\nTest 4: parallel sign-in guesses")
    setup = open(m.AuthMixin.SETUP_FILE).read().strip()
    await post(c, '/api/auth/setup', {'code': setup, 'name': 'avery', 'password': PW})
    await post(c, '/api/auth/onboard/done')
    p.login_throttle = m.LoginThrottle()
    c2 = TestClient(c.server)
    await c2.start_server()
    rs = await asyncio.gather(*[post(c2, '/api/auth/login', {'name': 'avery', 'password': f'wrong guess {i:03d}'})
                                for i in range(20)])
    checked = sum(1 for r, _ in rs if r.status == 401)
    report(f"a burst of 20 wrong passwords gets at most 5 checked (got {checked})", checked <= 5)
    r, _ = await post(c2, '/api/auth/login', {'name': 'avery', 'password': PW})
    report("...and the name is then locked", r.status == 429)
    p.login_throttle = m.LoginThrottle()
    r, _ = await post(c2, '/api/auth/login', {'name': 'avery', 'password': PW})
    report("the right password works once the lock is lifted", r.status == 200)
    r, _ = await post(c2, '/api/auth/login', {'name': 'x' * 100000, 'password': 'whatever12345'})
    report("a huge name is cut short before it becomes a throttle key",
           all(len(k) < 300 for k in list(p.login_throttle.fails) + list(p.login_throttle.locked)))

    print("\nTest 5: one account change at a time")
    await post(c, '/api/users/add', {'name': 'kim', 'password': PW + '1', 'role': 'admin'})
    rs = await asyncio.gather(post(c, '/api/users/add', {'name': 'lee', 'password': PW + '1', 'role': 'viewer'}),
                              post(c, '/api/users/add', {'name': 'LEE', 'password': PW + '2', 'role': 'viewer'}))
    report("two adds of the same name at once make one account",
           sorted(r.status for r, _ in rs) == [200, 409] and sum(u['name'].lower() == 'lee' for u in p.auth.users) == 1)

    print("\nTest 6: public URL and proxies")
    p.sec_public_mode = 1
    p.sec_public_url = 'https://tv.example.com'
    c3 = TestClient(c.server)
    await c3.start_server()
    r, _ = await post(c3, '/api/auth/login', {'name': 'avery', 'password': PW},
                      headers={**H, 'Host': 'tv.example.com'})
    ck = r.cookies.get(m.SESSION_COOKIE)
    report("signing in through the https public URL sets a Secure cookie", ck is not None and bool(ck['secure']))
    r, _ = await post(c3, '/api/auth/login', {'name': 'avery', 'password': PW})
    ck = r.cookies.get(m.SESSION_COOKIE)
    report("signing in at the local address does not (it is plain http)", ck is not None and not ck['secure'])
    p.sec_public_mode = 0
    p.sec_public_url = ''
    p._trusted_nets = m.parse_cidrs('127.0.0.1/32')

    grab.lines.clear()
    p.login_throttle = m.LoginThrottle()
    await post(c3, '/api/auth/login', {'name': 'avery', 'password': 'wrong one here'},
               headers={**H, 'X-Forwarded-For': '203.0.113.7:5555'})
    report("a client address with a port is still found behind a trusted proxy",
           any('from 203.0.113.7' in l and 'failed sign-in' in l for l in grab.lines))
    p._trusted_nets = []

    print("\nTest 7: logs")
    red = p._LOG_REDACTIONS
    line = 'HTTP 403 fetching M3U from http://bob:hunter2@provider.example/get.php'
    for rx, sub in red:
        line = rx.sub(sub, line)
    report("the log viewer hides user:password@ in URLs", 'hunter2' not in line and 'bob' not in line)
    report("the M3U fetch error masks credentials before logging",
           'mask_credentials(url) or url' in open(m.__file__, encoding='utf-8').read())

    await c3.session.close()
    await c2.session.close()
    await c.close()
    m.logger.removeHandler(grab)
    print(f"\n{sum(results)}/{len(results)} checks passed")


asyncio.run(main())
