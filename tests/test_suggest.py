"""Problem suggestions: the log is read for moments worth marking, with who was watching."""
import asyncio, json, os, tempfile, time
from tempclean import remove_at_exit
import importlib
from datetime import datetime, timedelta
from aiohttp.test_utils import TestServer, TestClient

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='sgtest'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
m.M3UHLSRedirectProxy.REPORTS_FILE = os.path.join(TMP, 'problem_reports.json')
m.M3UHLSRedirectProxy.VIEWING_FILE = os.path.join(TMP, 'viewing_history.json')
m.LOG_FILE = os.path.join(TMP, 'm3u_manager.log')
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


def stamp(dt):
    return dt.strftime('%Y-%m-%d %H:%M:%S') + ',123'


def unit_checks():
    C = m.ProblemScan.classify
    t = '2026-12-01 10:00:00,001'
    e = C(f"{t} - WARNING - [HOLD] 'FOX 2' refused on every account tried - holding")
    report("a hold is something viewers notice, on the right channel",
           e and e['sev'] == 3 and e['channel'] == 'FOX 2')
    e = C(f"{t} - WARNING - [REFRESH] 'ESPN' switched source 1 -> source 4 mid-stream (rotation #1)")
    report("a mid-stream switch counts as worked around", e and e['sev'] == 2 and e['channel'] == 'ESPN')
    e = C(f"{t} - INFO - [SERVE] 'ESPN' segment download timed out after 8s - trying it again")
    report("a retried download is a small hiccup", e and e['sev'] == 1)
    e = C(f"{t} - WARNING - [BACKOFF] 3 different sources refused within 60s (sources: [1, 2, 3]) - upstream")
    report("provider-wide trouble has no single channel", e and e['sev'] == 3 and e['channel'] is None)
    report("a typed note quoting a log message is not a problem",
           C(f"{t} - INFO - [REPORT] Problem marked at 10:00:00: [HOLD] 'X' refused on every account") is None)
    report("ordinary lines are ignored", C(f"{t} - INFO - [SERVE] 'ESPN' new feed's clock starts") is None
           and C(f"{t} - INFO - Startup cache ready: 10 channels") is None)
    report("debug lines are ignored",
           C(f"{t} - DEBUG - [FAILOVER] 'X' already pending, ignoring: never started") is None)
    ev = [m.ProblemScan.classify(x) for x in (
        "2026-12-01 10:00:00,0 - WARNING - [HOLD] 'A' refused on every account tried",
        "2026-12-01 10:01:30,0 - WARNING - [HOLD] 'A' still refused after 90s - giving up",
        "2026-12-01 10:01:40,0 - WARNING - [REFRESH] 'B' switched source 1 -> source 2 mid-stream",
        "2026-12-01 10:09:00,0 - WARNING - [REFRESH] 'A' switched source 1 -> source 2 mid-stream")]
    g = m.ProblemScan.group(ev)
    report("a burst on one channel is one moment; a later one is another", len(g) == 3
           and sum(g[0]['counts'].values()) == 2 and g[0]['severity'] == 3)

    vh = m.ViewingHistory(os.path.join(TMP, 'vh_unit.json'))
    t0 = 1_800_000_000
    vh.observe([('A', 'avery', 'Living Room'), ('A', 'unknown', 'unknown')], now=t0)
    vh.observe([('A', 'avery', 'Living Room')], now=t0 + 60)
    vh.observe([('A', 'avery', 'Living Room')], now=t0 + 60 + 400)    # gap too long: new sitting
    spans = [s for s in vh.spans if s['u'] == 'avery']
    report("short gaps join, long gaps start a new sitting", len(spans) == 2 and spans[0]['e'] == t0 + 60)
    report("'unknown' names are stored as blank", any(s['u'] == '' and s['d'] == '' for s in vh.spans))
    vh.save()
    again = m.ViewingHistory(vh.path)
    report("the history survives a restart", len(again.spans) == len(vh.spans))
    again.observe([('B', 'x', 'y')], now=t0 + 8 * 86400)
    report("older than a week is dropped", all(s['c'] == 'B' for s in again.spans))
    with open(os.path.join(TMP, 'vh_bad.json'), 'w') as f:
        f.write('[{"c": "A"}, "junk", {"c": "B", "s": 5, "e": 1}]')
    report("a damaged file loads as empty, not a crash", m.ViewingHistory(f.name).spans == [])


async def main():
    unit_checks()
    now = datetime.now().replace(microsecond=0)
    t1, t2, t3 = now - timedelta(minutes=50), now - timedelta(minutes=20), now - timedelta(minutes=5)
    lines = [
        f"{stamp(now - timedelta(days=3))} - WARNING - [HOLD] 'OLD' refused on every account tried",
        f"{stamp(t1)} - WARNING - [HOLD] 'FOX 2' refused on every account tried - holding",
        f"{stamp(t1 + timedelta(seconds=40))} - WARNING - [HOLD] 'FOX 2' still refused after 40s - giving up",
        f"{stamp(t2)} - WARNING - [REFRESH] 'ESPN' switched source 1 -> source 4 mid-stream (rotation #1)",
        f"{stamp(t3)} - INFO - [SERVE] 'ESPN' segment download timed out after 8s - trying it again",
        f"{stamp(t3)} - INFO - Startup cache ready: 10 channels",
    ]
    with open(m.LOG_FILE, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines) + '\n')

    p = make_proxy()
    p.sec_login = 1
    base = time.time()
    p.viewing.observe([('FOX 2', 'avery', 'Living Room TV')], now=base - 3600)
    for k in range(0, 3600, 30):
        p.viewing.observe([('FOX 2', 'avery', 'Living Room TV'), ('ESPN', 'sam', 'Phone')], now=base - 3600 + k)
    app = p.build_app()
    app.on_startup.clear()
    app.on_cleanup.clear()
    c = TestClient(TestServer(app))
    await c.start_server()
    r = await c.get('/api/reports/suggest')
    report("not shown before sign-in", r.status == 401)
    setup = open(m.AuthMixin.SETUP_FILE).read().strip()
    await post(c, '/api/auth/setup', {'code': setup, 'name': 'admin1', 'password': PW})
    await post(c, '/api/auth/onboard/done')

    r = await c.get('/api/reports/suggest?hours=24')
    j = await r.json()
    mo = j['moments']
    report("an admin gets the moments, not cached", r.status == 200 and r.headers.get('Cache-Control') == 'no-store')
    report("only moments inside the window", all(x['channel'] != 'OLD' for x in mo))
    report("viewer-facing first", [x['channel'] for x in mo] == ['FOX 2', 'ESPN'] and mo[0]['severity'] == 3)
    report("the hold and the give-up are one moment", mo[0]['at'] == t1.astimezone().isoformat()
           and mo[0]['until'] == (t1 + timedelta(seconds=40)).astimezone().isoformat()
           and sum(d['count'] for d in mo[0]['details']) == 2)
    report("who was watching is named", mo[0]['viewers'] == [{'user': 'avery', 'device': 'Living Room TV'}])
    report("the suggested note names the channel but not the person",
           'FOX 2' in mo[0]['note'] and 'avery' not in mo[0]['note'] and 'Living' not in mo[0]['note'])
    report("small hiccups are hidden and counted", j['hidden_minor'] == 1)
    report("the boxes get channels, viewers and devices",
           j['options'] == {'channels': ['ESPN', 'FOX 2'], 'users': ['avery', 'sam'],
                            'devices': ['Living Room TV', 'Phone']})
    j = await (await c.get('/api/reports/suggest?hours=24&minor=1')).json()
    report("...and shown when asked for", len(j['moments']) == 3 and j['hidden_minor'] == 0)
    j = await (await c.get('/api/reports/suggest?hours=24&look=user:sam')).json()
    report("look for a viewer", [x['channel'] for x in j['moments']] == ['ESPN'])
    j = await (await c.get('/api/reports/suggest?hours=24&look=device:Living%20Room%20TV')).json()
    report("look for a device", [x['channel'] for x in j['moments']] == ['FOX 2'])
    j = await (await c.get('/api/reports/suggest?hours=24&look=channel:ESPN&minor=1')).json()
    report("look for a channel", {x['channel'] for x in j['moments']} == {'ESPN'} and len(j['moments']) == 2)
    j = await (await c.get('/api/reports/suggest?hours=1&look=nonsense')).json()
    report("a bad look is treated as anything", j['look'] == '' and len(j['moments']) == 2)
    j = await (await c.get('/api/reports/suggest?hours=99999')).json()
    report("the window snaps to one the page offers", j['hours'] == 168
           and any(x['channel'] == 'OLD' for x in j['moments']))
    report("history start is reported", j['history_since'] is not None)

    r, j = await post(c, '/api/reports', {'at': mo[0]['at'], 'note': mo[0]['note']})
    report("Mark this saves the moment at its own time", r.status == 200 and j['report']['time'] == mo[0]['at'])
    log = open(m.LOG_FILE, encoding='utf-8').read()
    report("the mark line does not become a suggestion of its own",
           len((await (await c.get('/api/reports/suggest?hours=24&minor=1')).json())['moments']) == 3)

    await post(c, '/api/users/add', {'name': 'vee', 'password': PW + '1', 'role': 'viewer'})
    c2 = TestClient(c.server)
    await c2.start_server()
    await post(c2, '/api/auth/login', {'name': 'vee', 'password': PW + '1'})
    await post(c2, '/api/auth/password', {'new_password': PW + '22'})
    await post(c2, '/api/auth/onboard/done')
    r = await c2.get('/api/reports/suggest')
    report("a viewer cannot see who watched what", r.status == 403)
    r = await c2.get('/api/reports')
    report("...but can still mark problems", r.status == 200)

    red = m.Redactor()
    p._register_secrets(red)
    out = red.text("avery was on Living Room TV and sam on Phone")
    report("exports hide earlier viewers too, not only the ones watching now",
           'avery' not in out and 'sam' not in out and 'Living Room TV' not in out)
    await c2.close()
    await c.close()
    print(f"\n{sum(results)}/{len(results)} checks passed")


asyncio.run(main())
