"""
Last 24 hours strip: GET /api/recent lists the moments viewers would have
noticed, worst first, at most 3 plus a count. Viewers get first names and a
device type only; admins also get the full detail.
Run from this folder:  python test_recent.py
"""
import asyncio, json, os, sys, tempfile, time
from tempclean import remove_at_exit
from datetime import datetime, timedelta
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='rctest'))
m.M3UHLSRedirectProxy.VIEWING_FILE = os.path.join(TMP, 'viewing_history.json')
m.M3UHLSRedirectProxy.REPORTS_FILE = os.path.join(TMP, 'problem_reports.json')
m.LOG_FILE = os.path.join(TMP, 'm3u_manager.log')
from test_serve import make_proxy

results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


class Req(dict):
    def __init__(self, user, query=None):
        super().__init__(user=user)
        self.query = query or {}
        self.headers = {}


VIEWER = {'name': 'kids.tv', 'role': 'viewer'}
ADMIN = {'name': 'demo.admin', 'role': 'admin'}


def stamp(dt):
    return dt.strftime('%Y-%m-%d %H:%M:%S') + ',123'


async def main():
    p = make_proxy()
    report("/api/recent is open to viewers", ('GET', '/api/recent') in p.VIEWER_ALLOWED)
    handler = getattr(p, 'handle_recent', None)
    report("handle_recent exists", callable(handler))
    if not callable(handler):
        print(f"\n{sum(results)}/{len(results)} passed")
        return 1

    open(m.LOG_FILE, 'w').close()
    empty = json.loads((await handler(Req(VIEWER))).text)
    report("empty log: no moments, nothing more", empty.get('moments') == [] and empty.get('more') == 0)

    now = datetime.now()
    lines = [
        (now - timedelta(hours=5), "WARNING - [ROTATE] 'CH A' moved to source 2 mid-stream"),
        (now - timedelta(hours=4), "WARNING - [ROTATE] 'CH B' moved to source 3 mid-stream"),
        (now - timedelta(hours=3), "WARNING - [HOLD] 'TSN 1' refused on every account"),
        (now - timedelta(hours=2), "WARNING - [ROTATE] 'CH C' moved to source 1 mid-stream"),
        (now - timedelta(hours=1), "WARNING - [ROTATE] 'CH D' moved to source 2 mid-stream"),
        (now - timedelta(minutes=30), "INFO - [ZOMBIE] 'CH E' restarted"),
        (now - timedelta(hours=30), "WARNING - [HOLD] 'OLD' refused on every account"),
    ]
    with open(m.LOG_FILE, 'w', encoding='utf-8') as f:
        for t, msg in lines:
            f.write(f"{stamp(t)} - {msg}\n")
    t0 = (now - timedelta(hours=3, minutes=5)).timestamp()
    p.viewing.spans.append({'c': 'TSN 1', 'u': 'jim.harris', 'd': 'Living Room TV', 's': t0, 'e': t0 + 900})
    p._suggest_cache = {}

    raw = (await handler(Req(VIEWER))).text
    v = json.loads(raw)
    ms = v.get('moments', [])
    report(f"viewer: 3 moments shown, 2 more ({len(ms)}, {v.get('more')})", len(ms) == 3 and v.get('more') == 2)
    report("worst first: TSN 1", ms and ms[0].get('channel') == 'TSN 1')
    report("then newest first among the rest", [x.get('channel') for x in ms[1:]] == ['CH D', 'CH C'])
    report("minor and older-than-24h moments left out", 'CH E' not in raw and 'OLD' not in raw)
    report("each moment has a plain sentence", all(x.get('sentence') for x in ms))
    report(f"TSN 1 watcher is a first name and device type ({ms[0].get('people') if ms else None})",
           ms and ms[0].get('people') == [{'name': 'Jim', 'device': 'TV'}])
    report("viewer moment has only time, channel, sentence, people",
           all(set(x) == {'at', 'channel', 'sentence', 'people'} for x in ms))
    report("no login or device name reaches a viewer", 'jim.harris' not in raw and 'Living Room' not in raw
           and 'source 2' not in raw)

    a = json.loads((await handler(Req(ADMIN))).text)
    am = a.get('moments', [])
    report("admin gets the same moments with full detail",
           [x['channel'] for x in am] == [x['channel'] for x in ms]
           and am[0].get('viewers') == [{'user': 'jim.harris', 'device': 'Living Room TV'}]
           and am[0].get('severity') == 3 and 'until' in am[0] and 'details' in am[0])
    a2 = json.loads((await handler(Req(None))).text)
    report("sign-in off gets the admin version", a2.get('moments', [{}])[0].get('viewers') is not None)
    report("reports 24 hours", v.get('hours') == 24)

    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1

sys.exit(asyncio.run(main()))
