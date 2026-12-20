"""
Round 20: the pre-release sweep (security, correctness and wording fixes).

Run from this folder:  python test_round20.py
"""
import asyncio, inspect, os, re, sys, time
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy
from test_round13 import CH, FakeEmbySession, LResp, LReq, PNG
from test_round19 import FakeEmby, sess

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8') as f:
    HTML = f.read()
with open(os.path.join(HERE, 'm3u_stream_manager.py'), encoding='utf-8') as f:
    APP = f.read()
P = m.M3UHLSRedirectProxy


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


def src(fn):
    return inspect.getsource(fn)


class Hop(LResp):
    def __init__(self, status, body=b'', location=None):
        super().__init__(status, body)
        if location:
            self.headers['Location'] = location
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


class Hops:
    """A fake web: url -> (status, body, location). Records each get and its options."""
    def __init__(self, table): self.t = table; self.calls = []
    def get(self, url, **k):
        self.calls.append((url, k))
        return Hop(*self.t.get(url, (404, b'', None)))
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


def throttle_checks(ok):
    print("\nTest 1: sign-in throttle keys cannot pile up")
    t = m.LoginThrottle()
    t.fail('user:old', now=0)
    for i in range(5):
        t.fail('user:locked', now=1)
    t.fail('user:new', now=10_000)
    ok.append(report("an expired key is dropped long before 5000 keys exist", 'user:old' not in t.fails))
    ok.append(report("an expired lock is dropped too", 'user:locked' not in t.locked))
    ok.append(report("the fresh key is kept", 'user:new' in t.fails))
    t2 = m.LoginThrottle()
    for i in range(4):
        t2.fail('user:a', now=100 + i)
    ok.append(report("a key still inside its window keeps its count", len(t2.fails['user:a']) == 4))
    t2.fail('user:a', now=105)
    ok.append(report("and still locks at 5", t2.wait('user:a', now=106) > 0))
    for fn in (P.handle_forgot, P.handle_forgot_confirm):
        ok.append(report(f"{fn.__name__} caps the name at 254 characters like sign-in",
                         re.search(r"name = str\(body\.get\('name'\) or ''\)\.strip\(\)\[:254\]", src(fn))))

    print("\nTest 2: wrong setup codes lock the sender, not setup for everyone")
    s = src(P.handle_auth_setup)
    ok.append(report("no shared 'setup' key in the throttle", "'setup'" not in s))
    ok.append(report("still throttled per address", s.count("f'ip:{ip}'") >= 2))


async def logo_checks(ok):
    print("\nTest 3: a logo address that redirects is checked at every hop")
    async def run(table, start):
        p = make_proxy()
        p.channel_list = {'X': {'tvg_logo': start}}
        fake = Hops(table)
        with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: fake):
            r = await p.handle_logo(LReq('X'))
        return r.status, fake
    st, fake = await run({'https://logos.example/a.png': (302, b'', 'http://192.168.1.1/admin.png'),
                          'http://192.168.1.1/admin.png': (200, PNG, None)}, 'https://logos.example/a.png')
    ok.append(report("a redirect to a home network address is refused", st == 404))
    ok.append(report("and the private address is never asked", all('192.168' not in u for u, _ in fake.calls)))
    ok.append(report("redirects are not followed blindly", fake.calls and all(k.get('allow_redirects') is False for _, k in fake.calls)))
    st, fake = await run({'https://logos.example/a.png': (301, b'', 'https://cdn.example/a.png'),
                          'https://cdn.example/a.png': (200, PNG, None)}, 'https://logos.example/a.png')
    ok.append(report("a redirect to another public host still works", st == 200))
    st, fake = await run({'https://logos.example/a.png': (302, b'', '/b.png'),
                          'https://logos.example/b.png': (200, PNG, None)}, 'https://logos.example/a.png')
    ok.append(report("a relative redirect works", st == 200))
    loop = {f'https://logos.example/{i}.png': (302, b'', f'https://logos.example/{i + 1}.png') for i in range(10)}
    st, fake = await run(loop, 'https://logos.example/0.png')
    ok.append(report("a long chain of redirects is given up on", st == 404 and len(fake.calls) <= 4))
    st, fake = await run({'https://logos.example/a.png': (302, b'', 'http://169.254.169.254/latest/meta-data')},
                         'https://logos.example/a.png')
    ok.append(report("a redirect to a link-local address is refused", st == 404 and len(fake.calls) == 1))
    p = make_proxy()
    ok.append(report("carrier-grade NAT addresses count as not public", not await p._logo_host_ok('http://100.64.1.1/a.png')))
    ok.append(report("a plain public address is fine", await p._logo_host_ok('http://93.184.216.34/a.png')))


async def burst_checks(ok):
    print("\nTest 4: after a refusal burst a channel is not put on a capped account while free ones wait")
    p = make_proxy()
    n = len(p.sources)
    capped = p.sources[-1]
    capped.marked_unavailable = True
    burst = {s.priority for s in p.sources[:-1]}
    p._burst_waits['X'] = (time.monotonic(), set(burst), None)
    excl = p._tune_excludes('X')
    got = p._get_next_available_source(excl)
    ok.append(report("the account chosen is not the capped one", got is not None and got.priority != capped.priority))
    ok.append(report("the burst set is dropped when no free account is outside it", excl == set()))
    p = make_proxy()
    p._burst_waits['X'] = (time.monotonic(), {1, 2, 3}, None)
    ok.append(report("with free accounts outside it, the accounts that refused are still skipped",
                     p._tune_excludes('X') == {1, 2, 3}))
    p.failed_sources['X'] = {4}
    ok.append(report("accounts that failed for the channel are skipped with them", p._tune_excludes('X') == {1, 2, 3, 4}))

    print("\nTest 5: old burst records are cleared without the channel being tuned again")
    p = make_proxy()
    p._burst_waits['OLD'] = (time.monotonic() - p.BURST_WAIT_SECONDS - 5, {1}, None)
    p._burst_waits['NEW'] = (time.monotonic(), {2}, None)
    p._prune_burst_waits()
    ok.append(report("an old record goes", 'OLD' not in p._burst_waits))
    ok.append(report("a fresh one stays", 'NEW' in p._burst_waits))
    ok.append(report("the periodic clean-up calls it", '_prune_burst_waits()' in src(P.cleanup_old_failures)))


async def end_viewer_checks(ok):
    print("\nTest 6: End never stops a viewer who has moved to something else")
    p = make_proxy(); emby = FakeEmby()
    moved = sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2')
    moved['NowPlayingItem'] = {'Type': 'TvChannel', 'Name': 'OTHER HD', 'ChannelName': 'OTHER HD'}
    emby.sessions = [moved]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        out = await p._stop_emby_session({'session_id': 'B', 'channel_name': CH})
    posts = [c for c in emby.calls if 'Stop' in str(c) or 'Encodings' in str(c) or 'LiveStreams' in str(c)]
    ok.append(report("a paused session now on another channel reads as gone", out == 'gone'))
    ok.append(report("and nothing is stopped", not posts))
    same = sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2')
    emby2 = FakeEmby(); emby2.sessions = [same]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby2)):
        out2 = await p._stop_emby_session({'session_id': 'B', 'channel_name': CH})
    ok.append(report("a paused session still on the channel is ended as before", out2 == 'ok'))
    ok.append(report("the could-not-end message says media server, not a brand",
                     'Emby' not in P.END_VIEWER_ERRORS['failed'] and 'media server' in P.END_VIEWER_ERRORS['failed']))


def log_and_ffmpeg_checks(ok):
    print("\nTest 7: a playlist address never reaches the log whole")
    f = m.source_log_label
    ok.append(report("a web address is shown as its host only",
                     f('http://lists.example:8080/lists/s3cr3t-token.m3u?u=abc&p=def') == 'http://lists.example/...'))
    ok.append(report("user:pass@ is not shown", 's3cret' not in f('http://bob:s3cret@lists.example/get.php')))
    ok.append(report("a file path is shown as it is", f('/m3u/account1.m3u') == '/m3u/account1.m3u'))
    ok.append(report("a changed account address is logged only as updated",
                     re.search(r"s\.kind == 'secret' or s\.kind == 'source'", APP)))
    ok.append(report("a new account is logged through the label", 'source_log_label(url)' in APP))

    print("\nTest 8: every ffmpeg run on bytes from outside is limited to plain files")
    for fn in (m.probe_card_format, m.probe_picture):
        ok.append(report(f"{fn.__name__} passes -protocol_whitelist file", "'-protocol_whitelist', 'file'" in src(fn)))

    print("\nTest 9: every outage-video piece a player may ask for fits in the cache")
    ok.append(report("the cache holds the whole live window", m.LoopVideo.CACHE_SEGMENTS >= 15))
    ok.append(report("the window is still 12 back and 2 ahead", 'cur - 12 <= seq <= cur + 2' in src(P.handle_loop_segment)))

    print("\nTest 10: nothing from the first household is left in the code")
    for word in ('Grandma', 'Windows VM', 'MSNBC every'):
        ok.append(report(f"no '{word}' in the app", word not in APP))


def dashboard_checks(ok):
    print("\nTest 11: a new install is told what to do first")
    ok.append(report("no accounts is a status item for admins", "short: 'no accounts yet'" in HTML and 'Add a provider account to start.' in HTML))
    ok.append(report("the empty Accounts panel offers Add an account", 'data-settings="accounts">Add an account</button>' in HTML))
    ok.append(report("and that button is wired on the home page", "el('accounts-list').addEventListener('click'" in HTML))

    print("\nTest 12: phone layout and small fixes")
    ok.append(report("the Provider down head wraps its note on phones", '#down-panel .panel-note { order: 3; flex-basis: 100%;' in HTML))
    ok.append(report("small in-line buttons never wrap their label", re.search(r'\.btn\.xs \{[^}]*white-space: nowrap', HTML)))
    ok.append(report("the details card can hold focus, so Esc works after a click on it", 'id="acct-card" role="dialog" aria-labelledby="acct-card-title" tabindex="-1"' in HTML))
    ok.append(report("the card closes when the last account goes", re.search(r"if \(!sources\.length\) \{\s*closeAcctCard\(false\);", HTML)))
    ok.append(report("the start-up line is refitted when the list empties", HTML.count('fitRecent();') >= 3))
    ok.append(report("an unknown Guide page opens the overview", "sec = 'overview';" in HTML))
    ok.append(report("the open-in-app link is only made for an authenticator address", "startsWith('otpauth://')" in HTML))

    print("\nTest 13: wording")
    for bad in ('Portal OK', 'Portal backing off', 'Provider portal', 'turned this channel down', 'turned several accounts down',
                'Emby lists it', 'so Emby may list it', '`and ${n} more', '`for ${mins} min`', 'a <strong>M3U Tuner', '"channel unavailable" video',
                'In the Unraid terminal', 'Mark a problem or export logs'):
        ok.append(report(f"gone: {bad}", bad not in HTML))
    for good in ('Provider OK', 'Provider pause', 'And ${n} more', 'Lasted ${mins} min', 'infoErrorWords(src.account_info_error)',
                 "capFirst(src.account_status)", 'Find or mark a problem (T)'):
        ok.append(report(f"present: {good}", good in HTML))
    ok.append(report("no emoji or pictograph anywhere in the page",
                     not re.search('[\u2190-\u21ff\u2300-\u27bf\u2b00-\u2bff\U0001F000-\U0001FAFF]', HTML)))
    ok.append(report("no em-dash in the page", '\u2014' not in HTML and '&mdash;' not in HTML))


async def main():
    ok = []
    throttle_checks(ok)
    await logo_checks(ok)
    await burst_checks(ok)
    await end_viewer_checks(ok)
    log_and_ffmpeg_checks(ok)
    dashboard_checks(ok)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
