"""
Round 14: seven days of play history - account report card, channel
history and start-up times.

Run from this folder:  python test_round14.py
"""
import asyncio, base64, json, os, sys, time
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession

CH = 'BIG TEN NETWORK HD'
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'
FILE = 'play_history_test.json'


class T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class R:
    def __init__(self, e):
        self.match_info = {'channel': e}; self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'; self.transport = T()


class SegReq:
    def __init__(self, token):
        self.match_info = {'token': token}; self.headers = {}


class AReq(dict):
    def __init__(self, admin, path='/api/play-history'):
        super().__init__()
        self['user'] = {'name': 'x', 'role': 'admin' if admin else 'viewer'}
        self.path = path; self.method = 'GET'; self.headers = {}; self.query = {}


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


def fresh(path=FILE):
    for f in (path, path + '.tmp'):
        if os.path.exists(f):
            os.remove(f)
    return m.PlayStats(path)


def unit_checks(ok):
    print("\nTest 1: the store on its own")
    now = time.time()
    s = fresh()
    for _ in range(8):
        s.request('acct1', 'ok', now=now)
    s.request('acct1', 'refused', now=now)
    s.request('acct1', 'failed', now=now)
    s.request('acct2', 'ok', now=now)
    s.note('start', 'acct1', CH, 2.0, now=now)
    s.note('start', 'acct1', 'CNN', 4.0, now=now)
    r = s.account_report(now=now)
    a = r.get('acct1') or {}
    ok.append(report("requests counted per account", a.get('requests') == 10))
    ok.append(report("share that worked", abs((a.get('ok_share') or 0) - 0.8) < 1e-9))
    ok.append(report("refusals and other failures kept apart", a.get('refused') == 1 and a.get('failed') == 1))
    ok.append(report("average start-up per account", a.get('starts') == 2 and abs(a.get('startup_avg') - 3.0) < 1e-9))
    ok.append(report("an account with no starts has no average", r['acct2']['startup_avg'] is None))

    su = s.startup(hours=24, now=now)
    ok.append(report("start-up summary for 24 hours", su['count'] == 2 and abs(su['avg'] - 3.0) < 1e-9))
    ok.append(report("slowest start named with its channel", su['slowest'] == {'channel': 'CNN', 'seconds': 4.0}))
    ok.append(report("no starts, no summary numbers", m.PlayStats(None).startup(now=now) == {'count': 0, 'avg': None, 'slowest': None}))

    print("\nTest 2: channel history, worst first")
    s2 = fresh()
    for _ in range(2):
        s2.note('freeze', 'acct1', 'A', now=now)
    for _ in range(3):
        s2.note('switch', 'acct1', 'B', now=now)
    s2.note('hold', 'acct2', 'C', now=now)
    s2.note('start', 'acct2', 'D', 1.5, now=now)
    ch = s2.channel_history(now=now)
    names = [c['channel'] for c in ch]
    ok.append(report("worst first: freezes weigh most", names == ['A', 'B', 'C']))
    ok.append(report("a channel that only started cleanly is not listed", 'D' not in names))
    ok.append(report("counts per kind", ch[0]['freezes'] == 2 and ch[1]['switches'] == 3 and ch[2]['holds'] == 1))
    ok.append(report("last seen time given", all(isinstance(c.get('last'), (int, float)) for c in ch)))

    print("\nTest 3: seven days, then gone")
    s3 = fresh()
    old = now - 8 * 86400
    s3.request('acct1', 'ok', now=old)
    s3.note('freeze', 'acct1', 'OLD', now=old)
    s3.request('acct1', 'refused', now=now)
    s3.note('hold', 'acct1', 'NEW', now=now)
    ok.append(report("old requests leave the report", s3.account_report(now=now)['acct1']['requests'] == 1))
    ok.append(report("old events leave channel history", [c['channel'] for c in s3.channel_history(now=now)] == ['NEW']))

    print("\nTest 4: saved and read back")
    s4 = fresh()
    s4.request('acct1', 'ok', now=now)
    s4.request('acct1', 'refused', now=now)
    s4.note('start', 'acct1', CH, 2.5, now=now)
    s4.note('switch', 'acct1', CH, now=now)
    s4.save(force=True)
    ok.append(report("file written, no tmp left", os.path.exists(FILE) and not os.path.exists(FILE + '.tmp')))
    s5 = m.PlayStats(FILE)
    ok.append(report("report survives a restart", s5.account_report(now=now) == s4.account_report(now=now)))
    ok.append(report("channel history survives a restart", s5.channel_history(now=now) == s4.channel_history(now=now)))
    with open(FILE, 'w') as f:
        f.write('{not json')
    s6 = m.PlayStats(FILE)
    ok.append(report("a broken file starts fresh", s6.account_report(now=now) == {} and s6.channel_history(now=now) == []))
    with open(FILE, 'w') as f:
        json.dump({'req': {'x': {'acct1': [1, 'a', 0]}, str(int(now // 3600)): {'acct1': [2, 0, 0], 'bad': 'no'}},
                   'ev': [[now, 'hold', 'acct1', 'OK'], ['t', 'hold'], [now, 'nonsense', 'a', 'b', None],
                          [now, 'start', 'acct1', 'S', 'slow']]}, f)
    s7 = m.PlayStats(FILE)
    ok.append(report("bad entries skipped, good ones kept",
                     s7.account_report(now=now).get('acct1', {}).get('requests') == 2
                     and [c['channel'] for c in s7.channel_history(now=now)] == ['OK']
                     and s7.startup(now=now)['count'] == 0))
    s8 = fresh()
    for i in range(m.PlayStats.MAX_EVENTS + 50):
        s8.note('hold', 'a', 'X', now=now)
    ok.append(report("event count is capped", len(s8.events) <= m.PlayStats.MAX_EVENTS))
    s9 = fresh()
    s9.request('acct1', 'ok', now=now)
    s9.save()
    ok.append(report("not saved again before SAVE_EVERY unless forced",
                     not os.path.exists(FILE) or s9._saved >= now - 1))
    for f in (FILE, FILE + '.tmp'):
        if os.path.exists(f):
            os.remove(f)


async def tune(p, prov):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        r = await p.handle_hls_playlist(R(ENC))
    return r


def seg_lines(body):
    return [l for l in body.splitlines() if l.startswith('/seg/')]


async def proxy_checks(ok):
    print("\nTest 5: the proxy feeds the store")
    p = make_proxy(); prov = FakeProvider()
    p.play_stats = m.PlayStats(None)
    # Start-up is timed where segments pass through the proxy (Smooth feed
    # restarts, on by default; the test config leaves it off).
    m.FailoverTuning.mark_feed_restarts = 1
    m.FailoverTuning.smooth_timestamps = 1
    r = await tune(p, prov)
    body = r.text
    acct = p._acct_id(p.channel_serves[CH].source)
    rep = p.play_stats.account_report()
    ok.append(report("a good playlist fetch is counted as worked", rep.get(acct, {}).get('requests', 0) >= 1
                     and rep[acct]['refused'] == 0))
    lines = seg_lines(body)
    ok.append(report("the tuned playlist has segments", bool(lines)))
    if lines:
        token = lines[0][len('/seg/'):-len('.ts')]
        with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
            await p.handle_segment(SegReq(token))
            await p.handle_segment(SegReq(token))
        su = p.play_stats.startup()
        ok.append(report("first segment served records one start", su['count'] == 1))
        ok.append(report("start-up time is small and real", su['avg'] is not None and 0 <= su['avg'] < 5))
        ok.append(report("start is put on the serving account", p.play_stats.account_report()[acct]['starts'] == 1))

    print("\nTest 6: account switches, holds and freezes")
    serve = p.channel_serves[CH]
    old = serve.source
    new = p._rotate_serve_source(serve)
    hist = p.play_stats.channel_history()
    ok.append(report("a switch to another account is counted",
                     new is not None and new is not old and hist and hist[0]['switches'] == 1))
    p._note_play('hold', serve)
    p._note_play('freeze', serve)
    hist = p.play_stats.channel_history()
    ok.append(report("holds and freezes counted on the channel", hist[0]['holds'] == 1 and hist[0]['freezes'] == 1))
    p._note_play('hold', serve)       # the card shown during that same hold
    hist = p.play_stats.channel_history()
    ok.append(report("one hold that also shows the card counts once", hist[0]['holds'] == 1))
    serve.hold_noted = time.monotonic() - 600
    p._note_play('hold', serve)
    ok.append(report("a later hold counts again", p.play_stats.channel_history()[0]['holds'] == 2))

    print("\nTest 6b: review fixes")
    kept = p.play_stats
    p.play_stats = m.PlayStats(None)
    sv = p.channel_serves[CH]
    sv.freeze_noted = None              # Test 6 counted one a moment ago
    for _ in range(5):
        p._note_segment_freeze(CH)
    ok.append(report("one stall's lost segments count as one freeze",
                     p.play_stats.channel_history()[0]['freezes'] == 1))
    sv.freeze_noted = time.monotonic() - 600
    sv.refusal_hold_since = m.utcnow()
    p._note_segment_freeze(CH)
    ok.append(report("a lost segment during a hold is not a freeze",
                     p.play_stats.channel_history()[0]['freezes'] == 1))
    sv.refusal_hold_since = None
    p._note_segment_freeze(CH)
    ok.append(report("a later stall counts again", p.play_stats.channel_history()[0]['freezes'] == 2))
    # Cleanup ends the serve while the same ingest keeps reloading: not a new press of play.
    p._end_serve(CH)
    p.recent_cleanups[CH] = (m.utcnow(), 0)
    await tune(p, prov)
    ok.append(report("a serve rebuilt for a running ingest is not timed as a start",
                     p.channel_serves[CH].start_noted is True))
    rep0 = p.play_stats.account_report()
    ok.append(report("a resolve that works is counted as worked too",
                     sum(v['ok'] for v in rep0.values()) >= 2))
    with open(FILE, 'w') as f:
        f.write('{"req": {}, "ev": [[%f, "start", "a", "X", Infinity], [NaN, "hold", "a", "Y"]]}' % time.time())
    sb = m.PlayStats(FILE)
    ok.append(report("non-finite numbers in the file are skipped",
                     sb.startup()['count'] == 0 and sb.channel_history() == []))
    os.remove(FILE)
    p.play_stats = kept

    print("\nTest 7: a refused account is counted as refused")
    p2 = make_proxy(); prov2 = FakeProvider()
    p2.play_stats = m.PlayStats(None)
    prov2.dead.add('ACCT0001')        # the first account's playlists are refused
    await tune(p2, prov2)
    rep2 = p2.play_stats.account_report()
    refused = sum(v['refused'] for v in rep2.values())
    ok.append(report("refusals reach the report card", refused >= 1))

    print("\nTest 8: routes")
    p.play_stats.request(acct, 'refused')
    resp = await p.handle_play_history(AReq(True))
    data = json.loads(resp.text)
    a = next((x for x in data.get('accounts', []) if x['id'] == acct), None)
    ok.append(report("admin route lists the account with its name", a is not None and a.get('name')))
    ok.append(report("admin route lists channel history", data.get('channels') and data['channels'][0]['channel'] == CH))
    ok.append(report("no caching", resp.headers.get('Cache-Control') == 'no-store'))
    ok.append(report("viewers are not let into the route", ('GET', '/api/play-history') not in p.VIEWER_ALLOWED))
    routes = {(r.method, r.resource.canonical) for r in p.build_app().router.routes()
              if getattr(r, 'resource', None) is not None}
    ok.append(report("route is registered", ('GET', '/api/play-history') in routes))
    rec = json.loads((await p.handle_recent(AReq(False, '/api/recent'))).text)
    su = rec.get('startup') or {}
    ok.append(report("Last 24 hours carries start-up times", su.get('count') == 1 and su.get('avg') is not None))
    ok.append(report("viewers see no account names in it", 'account' not in json.dumps(su)))

    print("\nTest 9: saved with the other state")
    p3 = make_proxy()
    ok.append(report("the proxy has a play history on disk", isinstance(p3.play_stats, m.PlayStats)
                     and p3.play_stats.path == p3.PLAY_FILE))


async def main():
    ok = []
    unit_checks(ok)
    await proxy_checks(ok)
    for f in ('play_history.json', 'play_history.json.tmp'):
        if os.path.exists(f):
            os.remove(f)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    sys.exit(0 if all(ok) else 1)


if __name__ == '__main__':
    asyncio.run(main())
