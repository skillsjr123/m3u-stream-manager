"""
Round 18: fixes from the first look at the Night sky build.

Run from this folder:  python test_round18.py
"""
import asyncio, json, logging, os, re, sys, time
from datetime import timedelta
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8') as f:
    HTML = f.read()


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


def style_checks(ok):
    """Task 1: nothing but CSS inside the style blocks."""
    print("\nTask 1: style blocks hold only CSS")
    bad = []
    for block in re.findall(r'<style[^>]*>(.*?)</style>', HTML, re.S):
        text = re.sub(r'/\*.*?\*/', lambda mm: '\n' * mm.group(0).count('\n'), block, flags=re.S)
        for line in text.split('\n'):
            s = line.strip()
            if s and not re.match(r'''^([@a-z\[:.#*}{>,~+()-]|--|\d|"|'|%)''', s, re.I):
                bad.append(s)
            elif s and re.match(r'^[a-z]+( [a-z]+)+ [0-9.:]+$', s, re.I) and ';' not in s and '{' not in s:
                bad.append(s)
    ok.append(report(f"no stray text in a style block ({bad[:2] if bad else 'none'})", not bad))
    ok.append(report("the dark Rose rule is present", 'html[data-accent="rose"] {' in HTML))


def statusissues_body():
    i = HTML.find('function statusIssues(')
    j = HTML.find('\n        }\n', i)
    return HTML[i:j]


def cap_checks(ok):
    """Task 2: an account at its watch cap is not a problem."""
    print("\nTask 2: watch cap is not in Needs a look")
    body = statusissues_body()
    ok.append(report("statusIssues found", 'const items = []' in body))
    ok.append(report("statusIssues does not list the watch-time cap", 'watch-time cap' not in body
                     and 'marked_sources' not in body))
    ok.append(report("no free account still warns", "can't start right now" in body))


class LogList(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


def capture(p):
    calls = []
    p.notify = lambda event, title, message, key=None: calls.append((event, title, message, key))
    return calls


async def alert_checks(ok):
    """Task 4: the provider-down alert goes out only after 2 minutes."""
    print("\nTask 4: provider-down alert after 2 minutes")
    from test_serve import make_proxy
    logging.disable(logging.NOTSET)
    h = LogList()
    m.logger.addHandler(h)
    try:
        p = make_proxy()
        calls = capture(p)
        p.outage_suspected = True
        p._probe_channels = lambda: ['CH A', 'CH B']

        async def dead(channel, *a, **k):
            return False
        p.test_channel_health = dead
        await p.check_provider_outage()
        ok.append(report("confirming an outage still marks the provider down", p.provider_down()))
        ok.append(report("and still logs it", any('[OUTAGE] the provider is down' in ln for ln in h.lines)))
        ok.append(report(f"but sends no alert at once ({calls})", calls == []))
        ok.append(report("the alert wait is 2 minutes", getattr(p, 'OUTAGE_ALERT_SECONDS', None) == 120))
        p.outage_since = m.utcnow() - timedelta(seconds=119)
        p._maybe_alert_outage()
        ok.append(report("at 119 s: no alert", calls == []))
        p.outage_since = m.utcnow() - timedelta(seconds=121)
        p._maybe_alert_outage()
        ok.append(report(f"at 121 s: one provider-down alert ({calls[:1]})", len(calls) == 1
                         and calls[0][:2] == ('provider_down', 'The provider is down')
                         and 'for 2 min' in calls[0][2] and calls[0][3] == 'outage-down'))
        p._maybe_alert_outage()
        ok.append(report("checked again: still one", len(calls) == 1))
        p._clear_outage("'CH A' is playing again")
        ok.append(report("cleared after an alert: one 'back' alert",
                         len(calls) == 2 and calls[1][1] == 'The provider is back'))

        h.lines.clear()
        p.outage_since = m.utcnow() - timedelta(seconds=58)
        p._maybe_alert_outage()
        p._clear_outage("'CH A' is playing again")
        ok.append(report(f"a 58 s outage sends nothing at all ({calls[2:]})", len(calls) == 2))
        ok.append(report("and logs that it was too short to alert",
                         any('[OUTAGE] the provider answered again after 58s - too short to alert' in ln
                             for ln in h.lines)))

        p.outage_since = m.utcnow() - timedelta(seconds=125)
        p._maybe_alert_outage()
        ok.append(report("a new outage after a cleared one alerts again",
                         len(calls) == 3 and calls[2][1] == 'The provider is down'))
        src = open(os.path.join(HERE, 'm3u_stream_manager.py'), encoding='utf-8').read()
        ok.append(report("the periodic outage step checks the alert", '_maybe_alert_outage' in
                         src[src.find("step('provider outage check'") - 400:src.find("step('provider outage check'") + 400]))
    finally:
        m.logger.removeHandler(h)
        logging.disable(logging.CRITICAL)


CH = 'BIG TEN NETWORK HD'


class _T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class _R:
    def __init__(self, enc):
        self.match_info = {'channel': enc}
        self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'
        self.transport = _T()


async def tune(p, prov):
    import base64
    from unittest.mock import patch
    from test_serve import FakeSession
    enc = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'
    try:
        with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
            r = await p.handle_hls_playlist(_R(enc))
    except m.web.HTTPFound as e:
        return e, 'redirect'
    text = getattr(r, 'text', '') or ''
    for kind in ('reconnecting', 'provider_down', 'channel_down'):
        if f'/placeholder/{kind}/' in text:
            return r, kind
    if '#EXT-X-ENDLIST' in text:
        return r, 'endlist'
    return r, 'playlist'


async def burst_checks(ok):
    """Task 5: a first tune-in during a refusal burst gets the reconnecting card."""
    print("\nTask 5: reconnecting card on a first tune-in during a refusal burst")
    from test_serve import make_proxy, FakeProvider
    T = m.FailoverTuning
    saved = (T.playlist_timeout, T.refusal_hold_seconds, T.portal_backoff_seconds)
    T.playlist_timeout, T.refusal_hold_seconds = 1, 0
    logging.disable(logging.NOTSET)
    h = LogList()
    m.logger.addHandler(h)
    try:
        if os.path.exists('down_channels.json'):
            os.remove('down_channels.json')
        p = make_proxy()
        kills = []

        async def kill(channel, reason):
            kills.append((channel, reason))
        p._kill_emby_transcode = kill
        prov = FakeProvider()
        prov.dead = {'ACCT0001', 'ACCT0002', 'ACCT0003'}
        r, kind = await tune(p, prov)
        ok.append(report(f"first tune-in while accounts 1-3 refuse gets the reconnecting card ({kind})",
                         kind == 'reconnecting'))
        ok.append(report("the log says why", any("could not start: the provider refused several accounts "
                                                 "at once" in ln for ln in h.lines)))
        ok.append(report("it is not counted against the channel", CH not in p.serve_failures
                         and not p.is_channel_down(CH)))
        ok.append(report("and is not logged as no account could play it",
                         not any('no playlist available from any source' in ln for ln in h.lines)))
        r, kind = await tune(p, prov)
        ok.append(report(f"a reload while the pause lasts keeps the card ({kind})", kind == 'reconnecting'))
        p.loop_viewers.clear()                        # as if a second player tuned in during the same pause
        fails_before = p.serve_failures.get(CH)
        r, kind = await tune(p, prov)
        ok.append(report(f"a second tune-in during the same pause also gets the card ({kind})",
                         kind == 'reconnecting' and p.serve_failures.get(CH) == fails_before))
        p.portal_backoff_until = m.utcnow() - timedelta(seconds=1)
        r, kind = await tune(p, prov)
        for _ in range(5):
            await asyncio.sleep(0)
        ok.append(report(f"a reload after the pause ends the card ({kind})", kind == 'endlist'))
        ok.append(report("and stops the media server's transcode so the player tunes in again",
                         any(c == CH for c, _ in kills)))
        ok.append(report("the log says the pause is over",
                         any('the provider pause is over: ending the reconnecting card' in ln for ln in h.lines)))
        r, kind = await tune(p, prov)
        serve = p.channel_serves.get(CH)
        acct = serve.source.priority if serve and serve.source else None
        ok.append(report(f"tuning in again skips the accounts that refused and plays ({kind}, account {acct})",
                         kind == 'playlist' and acct is not None and acct > 3))
        p._end_serve(CH)
        p.loop_viewers.clear()
        prov.dead = {f'ACCT{i:04d}' for i in range(1, 13)}
        p.portal_failures.clear()
        p.portal_backoff_until = None
        r, kind = await tune(p, prov)
        ok.append(report(f"a second burst on the same channel soon after is the channel-down video ({kind})",
                         kind == 'channel_down'))

        if os.path.exists('down_channels.json'):
            os.remove('down_channels.json')
        T.portal_backoff_seconds = 0
        p2 = make_proxy()
        p2._kill_emby_transcode = kill
        prov2 = FakeProvider()
        prov2.dead = {f'ACCT{i:04d}' for i in range(1, 13)}
        r, kind = await tune(p2, prov2)
        ok.append(report(f"every account refusing with no pause still gets the channel-down video ({kind})",
                         kind == 'channel_down'))
        title = m.ProblemScan.classify("2026-12-17 22:11:05,123 - WARNING - [SERVE] 'FIGHT NETWORK' could not "
                                       "start: the provider refused several accounts at once - showing the "
                                       "reconnecting card until the pause ends")
        ok.append(report(f"Troubleshoot words the new line ({title})", title is not None
                         and title['title'] == 'Waited for the provider to stop refusing'
                         and title['sev'] == 2 and title['kind'] == 'burst_wait'))
        ok.append(report("the page has words for it", 'burst_wait:' in HTML))
    finally:
        T.playlist_timeout, T.refusal_hold_seconds, T.portal_backoff_seconds = saved
        m.logger.removeHandler(h)
        logging.disable(logging.CRITICAL)


class _InfoResp:
    status = 200

    async def json(self, content_type=None):
        return {'user_info': {'exp_date': '1893456000', 'max_connections': '2', 'status': 'Active'}}

    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


class _InfoSession:
    asked = []

    def __init__(self, *a, **k): pass
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False

    def get(self, url, **k):
        _InfoSession.asked.append(url)
        return _InfoResp()


async def enddate_checks(ok):
    """Task 6: end dates read through the account details in the stream links."""
    print("\nTask 6: end dates from the stream links")
    from unittest.mock import patch
    from test_serve import make_proxy
    f = getattr(m, 'account_info_url_from_stream', None)
    ok.append(report("account_info_url_from_stream exists", f is not None))
    if f is None:
        return
    want = 'http://h.example:8080/player_api.php?username=u1&password=p1'
    ok.append(report("/live/user/pass/id", f('http://h.example:8080/live/u1/p1/123') == want))
    ok.append(report("/live/user/pass/id.ts", f('http://h.example:8080/live/u1/p1/123.ts') == want))
    ok.append(report("/user/pass/id", f('http://h/u1/p1/123') == 'http://h/player_api.php?username=u1&password=p1'))
    for bad in ('http://h.example:8080/live/u1/p1/123.m3u8?token=x', 'file:///x', 'http://h/hls/abc.m3u8', '',
                'http://h/hls/seg/123', None):
        ok.append(report(f"no address from {bad!r}", f(bad) is None))

    logging.disable(logging.NOTSET)
    h = LogList()
    m.logger.addHandler(h)
    try:
        p = make_proxy()
        p.account_info = {}
        p._save_account_info = lambda: None
        p.sources[0].url = '\\\\tower\\media\\a.m3u'
        p.channel_cache = {1: {'FIGHT NETWORK': 'http://h/live/u1/p1/5'}}
        ok.append(report("the source with a file link gets an address from its stream links",
                         p._account_info_url(p.sources[0]) == 'http://h/player_api.php?username=u1&password=p1'))
        _InfoSession.asked = []
        with patch.object(m.aiohttp, 'ClientSession', _InfoSession):
            await p.check_account_info(force=True)
        ok.append(report(f"it asks that address ({len(_InfoSession.asked)} asked)",
                         _InfoSession.asked == ['http://h/player_api.php?username=u1&password=p1']))
        aid = p._acct_id(p.sources[0])
        ok.append(report("and stores the end date", (p.account_info.get(aid) or {}).get('expires_at') == 1893456000))
        st = p._account_info_status(p.sources[0])
        ok.append(report("the account shows as one the provider reports on", st['account_info_reported'] is True))
        dump = json.dumps([p._account_info_status(src) for src in p.sources]) + json.dumps(p.account_info)
        ok.append(report("no password or address in the status or the saved file",
                         'p1' not in dump and 'player_api' not in dump))
        ok.append(report("no password or address in the log",
                         not any('p1' in ln or 'player_api' in ln for ln in h.lines)))

        class _BadSession(_InfoSession):
            def get(self, url, **k):
                raise m.aiohttp.InvalidURL(url)
        h.lines.clear()
        with patch.object(m.aiohttp, 'ClientSession', _BadSession):
            await p.check_account_info(force=True)
        err = (p.account_info.get(aid) or {}).get('error') or ''
        ok.append(report(f"an error naming the address does not store or log it ({err})", err and 'p1' not in err
                         and 'player_api' not in err and not any('p1' in ln for ln in h.lines)))

        p2 = make_proxy()
        p2.channel_cache = {}
        req = type('Q', (), {'headers': {'X-Requested-With': 'm3u-dashboard'}, 'host': 'h'})()
        r = await p2.handle_account_info_check(req)
        body = json.loads(r.text)
        ok.append(report(f"Check now with nothing to ask says so ({r.status})", r.status == 400 and body.get('error') ==
                         "These accounts' links don't include the provider's account details, so there is nothing to ask."))
    finally:
        m.logger.removeHandler(h)
        logging.disable(logging.CRITICAL)


def guide_sec(name):
    i = HTML.find(f'<section class="gsec" data-sec="{name}"')
    return HTML[i:HTML.find('</section>', i)]


def guide_checks(ok):
    """Task 8: the Guide's parts follow its own structure, and say what changed."""
    print("\nTask 8: Guide and changelog")
    probs, dash = guide_sec('problems'), guide_sec('dashboard')
    for part in ('Channel history', 'Test a channel', 'Notifications'):
        i = probs.find(f'<div class="ssub">{part}</div>')
        after = probs[i + len(part) + 24:].lstrip()
        ok.append(report(f"{part}: bold-led points", i >= 0 and after.startswith('<ul>')
                         and '<li><strong>' in after[:after.find('</ul>')]))
    ok.append(report("Themes is not under When things go wrong", '<div class="ssub">Themes</div>' not in probs))
    th = dash[dash.find('<div class="ssub">Themes</div>'):]
    names = ('Dark', 'Dim', 'Tinted', 'Black (OLED)', 'Light', 'Indigo', 'Violet', 'Pink', 'Rose', 'Orange',
             'Green', 'Teal', 'Blue')
    ok.append(report("Themes is in Using this dashboard with all 5 themes and 8 accents",
                     '<div class="ssub">Themes</div>' in dash and all(n in th[:th.find('<div class="ssub">', 10)] for n in names)))
    row = probs[probs.find('<tr><td>Provider down</td>'):]
    row = row[:row.find('</tr>')]
    ok.append(report("Provider down row says the alert waits 2 minutes", '2 minutes' in row))
    row = probs[probs.find('<tr><td>Every account refused</td>'):]
    row = row[:row.find('</tr>')]
    ok.append(report("Every account refused row covers a new tune-in", 'tune' in row and 'Reconnecting card' in row
                     and 'first' in row))
    ok.append(report("the account details are in the Guide", '<strong>Details.</strong>' in
                     dash[dash.find('<div class="ssub">Account states</div>'):]))
    ok.append(report("the status sentence no longer names the cap", 'an account over its cap' not in dash))
    ok.append(report("Last 24 hours row says it shows what fits", 'Up to three moments' not in dash))
    with open(os.path.join(HERE, 'CHANGELOG.md'), encoding='utf-8') as f:
        cl = f.read()
    rel = cl[cl.find('## [1.0.0]'):cl.find('## Earlier builds')]
    added, changed = rel[rel.find('### Added'):rel.find('### Changed')], rel[rel.find('### Changed'):]
    ok.append(report("CHANGELOG Added: the details card", 'details' in added.lower() and 'end date' in added.lower()))
    for word, label in (('Rose', 'Rose'), ('Last 24 hours', 'tiles'), ('watch-time cap', 'cap'),
                        ('2 minutes', 'alert wait'), ('Reconnecting card', 'first tune-in card'),
                        ('stream links', 'end dates')):
        ok.append(report(f"CHANGELOG Changed: {label}", word in changed[:changed.find('- A new look, Night sky')]))


async def main():
    ok = []
    style_checks(ok)
    cap_checks(ok)
    await alert_checks(ok)
    await burst_checks(ok)
    await enddate_checks(ok)
    guide_checks(ok)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    sys.exit(0 if asyncio.run(main()) else 1)
