"""
Round 7: deferred minors (server side).
- A log excerpt is made of whole entries: it never starts on a traceback line
  and never stops part way through one.
- A right password at a password re-check clears earlier wrong tries, as sign-in does.
Run from this folder:  python test_round7.py
"""
import asyncio, json, os, sys, tempfile
from tempclean import remove_at_exit
import importlib
from datetime import datetime
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r7test'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

results = []
H = {'X-Requested-With': 'm3u-dashboard', 'Content-Type': 'application/json'}
PW = 'correct horse battery'
TB = ['Traceback (most recent call last):', '  File "x.py", line 1, in f', '    g()',
      '  File "x.py", line 2, in g', 'ValueError: boom']


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


async def post(c, path, body=None):
    r = await c.post(path, data=json.dumps(body or {}), headers=H)
    try:
        return r, await r.json()
    except Exception:
        return r, {}


def excerpt_checks():
    path = os.path.join(TMP, 'm3u_manager.log')
    lines = []
    for s in range(0, 40):
        lines.append(f'2026-12-15 10:00:{s:02d},123 - INFO - line {s}')
        if s == 20:
            lines[-1] = '2026-12-15 10:00:20,123 - ERROR - it broke'
            lines += TB
    open(path, 'w').write('\n'.join(lines) + '\n')
    at = lambda s: datetime(2026, 12, 15, 10, 0, s).timestamp()
    got = m.M3UHLSRedirectProxy._read_log_around([path], at(17), 8)['lines']
    i = next((k for k, l in enumerate(got) if 'it broke' in l), None)
    report(f"a traceback after the moment is kept whole ({len(got)} lines)",
           i is not None and got[i + 1:i + 1 + len(TB)] == TB)
    got = m.M3UHLSRedirectProxy._read_log_around([path], at(22), 6)
    report(f"an excerpt never starts on a traceback line ({got['lines'][:1]})",
           bool(m.LOG_LINE_TS.match(got['lines'][0])))
    report("...and its focus still points at the moment",
           got['lines'][got['focus']].startswith('2026-12-15 10:00:22'))


async def main():
    excerpt_checks()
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
        for _ in range(m.LoginThrottle.LIMIT - 1):
            await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': 'wrong guess'})
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': PW})
        report(f"the right password still works after {m.LoginThrottle.LIMIT - 1} typos ({r.status})", r.status == 200)
        await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': 'one more typo'})
        r, j = await post(c, '/api/users/update', {'name': 'jim', 'temp_password': True, 'confirm': PW})
        report(f"...and clears them: one more typo does not lock you out ({r.status})", r.status == 200)
    finally:
        await c.close()
    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
