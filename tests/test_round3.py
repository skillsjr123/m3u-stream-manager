"""
Round 3 server support for Troubleshoot: a kind key on each Find-it moment,
newest-first order, /logs?around=<epoch>, duplicate marks collapsed, and an
admin route that removes a mark (the [REPORT] log line stays).
Run from this folder:  python test_round3.py
"""
import asyncio, json, os, sys, tempfile
from tempclean import remove_at_exit
from datetime import datetime, timedelta
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r3test'))
m.M3UHLSRedirectProxy.VIEWING_FILE = os.path.join(TMP, 'viewing_history.json')
m.M3UHLSRedirectProxy.REPORTS_FILE = os.path.join(TMP, 'problem_reports.json')
m.LOG_FILE = os.path.join(TMP, 'm3u_manager.log')
from test_serve import make_proxy

results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


class Req(dict):
    def __init__(self, user, query=None, body=None):
        super().__init__(user=user)
        self.query = query or {}
        self.headers = {'X-Requested-With': 'm3u-dashboard'}
        self.host = 'localhost'
        self._body = body

    async def json(self):
        return self._body


ADMIN = {'name': 'demo.admin', 'role': 'admin'}


def stamp(dt):
    return dt.strftime('%Y-%m-%d %H:%M:%S') + ',123'


def write_log(path, rows):
    with open(path, 'w', encoding='utf-8') as f:
        for t, msg in rows:
            f.write((f"{stamp(t)} - {msg}" if t else msg) + "\n")


async def body(resp):
    return resp.status, json.loads(resp.text)


async def main():
    p = make_proxy()
    rules = m.ProblemScan.RULES
    report("every rule has a kind key", all(len(r) == 4 and r[3] for r in rules))
    by_title = {}
    for _, _, title, kind in rules:
        by_title.setdefault(title, set()).add(kind)
    report("one kind per title", all(len(k) == 1 for k in by_title.values()))

    now = datetime.now()
    write_log(m.LOG_FILE, [
        (now - timedelta(hours=3), "WARNING - [HOLD] 'TSN 1' refused on every account"),
        (now - timedelta(hours=1), "WARNING - [ROTATE] 'CH D' moved to source 2 mid-stream"),
    ])
    p._suggest_cache = {}
    s, d = await body(await p.handle_report_suggest(Req(ADMIN, {'hours': '24'})))
    kinds = {x['channel']: x.get('kind') for x in d.get('moments', [])}
    report(f"suggest moments carry a kind ({kinds})", kinds == {'TSN 1': 'refused_all', 'CH D': 'rotate'})
    report("default order is worst first", [x['channel'] for x in d['moments']] == ['TSN 1', 'CH D'])
    s, d = await body(await p.handle_report_suggest(Req(ADMIN, {'hours': '24', 'order': 'newest'})))
    report("order=newest puts the newest first", [x['channel'] for x in d['moments']] == ['CH D', 'TSN 1']
           and d.get('order') == 'newest')

    # ---- /logs?around ----
    base = now - timedelta(hours=2)
    old = [(base - timedelta(minutes=40 - i), f"INFO - old line {i}") for i in range(30)]
    new = [(base + timedelta(minutes=i), f"INFO - new line {i}") for i in range(30)]
    new[1] = (new[1][0], "ERROR - boom on http://x/live/someuser/somepass/1.ts")
    new.insert(2, (None, "Traceback (most recent call last):"))
    write_log(m.LOG_FILE + '.1', old)
    write_log(m.LOG_FILE, new)
    p.log_backups = 2
    focus_t = base + timedelta(minutes=1)
    handler = p.handle_logs
    s, d = await body(await handler(Req(ADMIN, {'around': str(focus_t.timestamp()), 'lines': '20'})))
    lines = d.get('lines', [])
    f = d.get('focus')
    report(f"around: 20 lines, focus at index 10 ({len(lines)}, {f})", s == 200 and len(lines) == 20 and f == 10)
    report("focus line is the line at that time", f is not None and f < len(lines) and 'boom' in lines[f])
    report("joins the rotated file and the current one", any('old line 29' in x for x in lines)
           and any('new line 0' in x for x in lines))
    report("traceback line kept with its entry", f is not None and lines[f + 1].startswith('Traceback'))
    report("credentials masked in the excerpt", 'somepass' not in json.dumps(lines))
    report("answer says around and is not truncated", d.get('around') and d.get('truncated') is False)
    s, d = await body(await handler(Req(ADMIN, {'around': 'abc'})))
    report(f"around=abc is a 400 ({s})", s == 400)
    s, d = await body(await handler(Req(ADMIN, {'around': str((now + timedelta(days=1)).timestamp()), 'lines': '20'})))
    report(f"around in the future: the last lines, focus at the end ({s}, {d.get('focus')}, {len(d.get('lines', []))})",
           s == 200 and len(d['lines']) == 10 and d['focus'] == 10)

    # ---- marks: duplicates and removal ----
    write_log(m.LOG_FILE, [])
    p._reports = []
    at = (now - timedelta(minutes=10)).replace(microsecond=0)
    r1 = await body(await p.handle_report_post(Req(ADMIN, body={'at': at.isoformat(), 'note': 'FOX 2 froze'})))
    r2 = await body(await p.handle_report_post(Req(ADMIN, body={'at': (at + timedelta(seconds=30)).isoformat(),
                                                                     'note': 'FOX 2 froze'})))
    report(f"same note within a minute: one mark ({len(p._reports)})", len(p._reports) == 1)
    report("the second answer says duplicate and returns the first mark",
           r2[1].get('duplicate') is True and r2[1]['report']['time'] == r1[1]['report']['time'])
    await p.handle_report_post(Req(ADMIN, body={'at': at.isoformat(), 'note': 'Other thing'}))
    report("a different note is its own mark", len(p._reports) == 2)
    p._reports.append(dict(p._reports[0]))
    pay = p._reports_payload()
    report(f"stored duplicates are shown once ({len(pay['reports'])})", len(pay['reports']) == 2)

    remove = getattr(p, 'handle_report_remove', None)
    report("handle_report_remove exists", callable(remove))
    if callable(remove):
        s, d = await body(await remove(Req(ADMIN, body={'time': at.isoformat(timespec='seconds'), 'note': 'FOX 2 froze'})))
        notes = [r['note'] for r in p._reports]
        report(f"remove: ok, both copies gone, the other mark at that second stays ({s}, {notes})",
               s == 200 and d.get('ok') and notes == ['Other thing'])
        report("remove answers the reports payload", isinstance(d.get('reports'), list))
        s, d = await body(await remove(Req(ADMIN, body={'time': '2001-01-01T00:00:00'})))
        report(f"remove of an unknown mark is a 404 ({s})", s == 404)
        bad = Req(ADMIN, body={'time': 'x'})
        bad.headers = {}
        s, _ = await body(await remove(bad))
        report(f"remove needs the dashboard header ({s})", s == 403)
    if callable(remove):
        t0 = (now - timedelta(hours=2)).replace(microsecond=0)
        p._reports = [{'time': (t0 + timedelta(seconds=20 * i)).isoformat(), 'note': 'Twice'} for i in range(2)]
        p._reports.append({'time': (t0 + timedelta(minutes=5)).isoformat(), 'note': 'Twice'})
        s, d = await body(await remove(Req(ADMIN, body={'time': t0.isoformat(), 'note': 'Twice'})))
        left = [r['time'] for r in p._reports]
        report(f"remove takes the copies within a minute too, not a later mark ({left})",
               s == 200 and left == [(t0 + timedelta(minutes=5)).isoformat()])
    report("remove is not open to viewers", ('POST', '/api/reports/remove') not in p.VIEWER_ALLOWED)

    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
