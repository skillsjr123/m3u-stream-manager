"""
1.1.0: the dashboard can be shown inside pages the admin names (Organizr
and the like). Blank keeps the old rule: never inside another page.

Run from this folder:  python test_round24.py
"""
import asyncio, logging, os, re, sys, tempfile
sys.argv = ['t']
import importlib
from tempclean import remove_at_exit
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r24test'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8') as f:
    HTML = f.read()
with open(os.path.join(HERE, 'CHANGELOG.md'), encoding='utf-8') as f:
    CHANGELOG = f.read()

ORGANIZR = 'http://192.168.1.10:8080'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


class Grab(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, r):
        self.lines.append(r.getMessage())


def refused(s, value):
    try:
        m.coerce_setting(s, value)
        return False
    except ValueError:
        return True


def setting_checks(ok):
    print("\nTest 1: the setting")
    S = {s.key: s for s in m.SETTINGS}
    s = S.get('security.frame_from')
    ok.append(report("Sign-in and access has 'Show inside other pages' (security.frame_from)",
                     s is not None and s.section == 'security' and s.kind == 'origins' and s.default == ''))
    if s is None:
        return
    ok.append(report("its help names Organizr and says blank keeps it out of every other page",
                     'Organizr' in s.help and 'blank' in s.help.lower()))
    ok.append(report("its help says sign-in needs the same address or domain",
                     'same' in s.help and 'domain' in s.help))
    ok.append(report("blank stays blank", m.coerce_setting(s, '') == ''))
    ok.append(report("an address is kept as scheme://host:port",
                     m.coerce_setting(s, ORGANIZR) == ORGANIZR))
    ok.append(report("case and a trailing slash are tidied",
                     m.coerce_setting(s, 'HTTPS://Home.Example.com/') == 'https://home.example.com'))
    ok.append(report("a list is tidied and repeats dropped",
                     m.coerce_setting(s, f'{ORGANIZR} https://home.example.com,{ORGANIZR}')
                     == f'{ORGANIZR}, https://home.example.com'))
    ok.append(report("an IPv6 address with a port is accepted",
                     m.coerce_setting(s, 'http://[fd00::5]:8080') == 'http://[fd00::5]:8080'))
    bad = {'no scheme': 'home.example.com', 'a folder': 'https://home.example.com/organizr',
           'a query': 'https://home.example.com?x=1', 'a fragment': 'https://home.example.com#x',
           'a name and password': 'https://u:p@home.example.com', 'a wildcard': 'https://*.example.com',
           'a quoted keyword': "'self'", 'a semicolon': 'https://a.com;script-src *',
           'another scheme': 'javascript:alert(1)', 'a quote': 'https://a.com"', 'a bare star': '*',
           'a bad port': 'https://a.com:99999', 'six addresses': ', '.join(f'https://h{i}.com' for i in range(6))}
    wrong = [k for k, v in bad.items() if not refused(s, v)]
    ok.append(report("refused: " + ', '.join(bad), not wrong) or print('    accepted:', wrong))


async def header_checks(ok):
    print("\nTest 2: what the browser is told")
    p = make_proxy()
    p.sec_login = 1
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    try:
        r = await c.get('/')
        base = r.headers.get('Content-Security-Policy', '')
        ok.append(report("blank: never inside another page (frame-ancestors 'none', X-Frame-Options DENY)",
                         "frame-ancestors 'none'" in base and r.headers.get('X-Frame-Options') == 'DENY'))
        apply = getattr(p, '_apply_security_setting')
        apply('frame_from', f'{ORGANIZR}, https://home.example.com')
        r = await c.get('/')
        csp = r.headers.get('Content-Security-Policy', '')
        fa = next((x.strip() for x in csp.split(';') if x.strip().startswith('frame-ancestors')), '')
        ok.append(report(f"set: only the dashboard itself and the named pages ({fa})",
                         fa == f"frame-ancestors 'self' {ORGANIZR} https://home.example.com"))
        ok.append(report("set: no X-Frame-Options, which cannot name pages and would block them",
                         'X-Frame-Options' not in r.headers))
        strip = lambda x: ';'.join(y for y in x.split(';') if not y.strip().startswith('frame-ancestors'))
        ok.append(report("the rest of the policy is unchanged, script hashes included",
                         strip(csp) == strip(base) and "'sha256-" in csp))
        apply('frame_from', '')
        r = await c.get('/')
        ok.append(report("cleared again: back to never, without a restart",
                         "frame-ancestors 'none'" in r.headers.get('Content-Security-Policy', '')
                         and r.headers.get('X-Frame-Options') == 'DENY'))
    finally:
        await c.close()


def config_checks(ok):
    print("\nTest 3: a value written straight into config.ini")
    grab = Grab()
    m.logger.addHandler(grab)
    try:
        p = make_proxy()
        p.config.read_dict({'security': {'frame_from': ORGANIZR}})
        p._init_security()
        ok.append(report("a good value is read at start", getattr(p, '_frame_origins', None) == [ORGANIZR]))
        p = make_proxy()
        p.config.read_dict({'security': {'frame_from': "https://a.com; script-src * 'unsafe-inline'"}})
        p._init_security()
        ok.append(report("a bad one is ignored, so nothing extra reaches the header",
                         getattr(p, '_frame_origins', None) == []))
        ok.append(report("and the log says so", any('frame_from' in ln for ln in grab.lines)))
    finally:
        m.logger.removeHandler(grab)
    ok.append(report("frame_from has a default with the other security settings",
                     m.SECURITY_DEFAULTS.get('frame_from') == ''))


def dashboard_checks(ok):
    print("\nTest 4: the Settings page")
    ok.append(report("page addresses show in the monospace face like other addresses",
                     re.search(r"f\.kind === 'origins'", HTML) is not None))
    part = HTML.split('<div class="ssub">Inside another page</div>')
    ok.append(report("the Guide has an 'Inside another page' part", len(part) == 2))
    if len(part) == 2:
        body = part[1].split('<div class="ssub">')[0]
        ok.append(report("it names the setting, links to Sign-in and access and says what stays blocked",
                         'Show inside other pages' in body and 'data-settings="security"' in body
                         and 'every other' in body.lower()))


def version_checks(ok):
    print("\nTest 5: version 1.1.0")
    ok.append(report("APP_VERSION is 1.1.0 or later", tuple(map(int, m.APP_VERSION.split('.'))) >= (1, 1, 0)))
    first = re.search(r'^## \[([^\]]+)\]', CHANGELOG, re.M)
    ok.append(report("the changelog's newest entry is this version", first and first.group(1) == m.APP_VERSION))
    ok.append(report("and it mentions Show inside other pages", 'Show inside other pages' in CHANGELOG.split('## [1.0.1]')[0]))


def main():
    ok = []
    setting_checks(ok)
    asyncio.run(header_checks(ok))
    config_checks(ok)
    dashboard_checks(ok)
    version_checks(ok)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    sys.exit(0 if main() else 1)
