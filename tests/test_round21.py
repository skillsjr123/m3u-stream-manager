"""
Round 21: the follow-ups from the pre-release sweep that need no owner's call.

Run from this folder:  python test_round21.py
"""
import asyncio, hashlib, base64, json, os, re, sys
from pathlib import Path
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession
from test_round13 import R, ENC, CH, JResp, FakeEmbySession

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8') as f:
    HTML = f.read()
RELEASE = os.path.join(HERE, 'release.yml')   # copied in beside CHANGELOG.md, like the app


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


def fn_body(name):
    i = HTML.find(f'function {name}(')
    j = HTML.find('\n        }\n', i)
    return HTML[i:j] if i >= 0 else ''


def release_checks(ok):
    print("\nTest 1: every action in the release workflow is pinned to a commit")
    text = open(RELEASE, encoding='utf-8').read()
    uses = re.findall(r'uses:\s*(\S+)(.*)', text)
    ok.append(report(f"{len(uses)} actions found", len(uses) >= 8))
    bad = [u for u, rest in uses if not re.fullmatch(r'[\w.-]+/[\w.-]+@[0-9a-f]{40}', u) or not re.search(r'#\s*v?\d+\.\d+', rest)]
    ok.append(report(f"each is owner/repo@<40-hex commit> # version ({bad[:2] if bad else 'all'})", not bad))
    tv = re.search(r'aquasecurity/trivy-action@[0-9a-f]{40}\s*#\s*v?(\d+)\.(\d+)\.(\d+)', text)
    ok.append(report("Trivy action at 0.34.1 or later (the injection fix)",
                     tv and tuple(map(int, tv.groups())) >= (0, 34, 1)))
    pa = re.search(r'pip install pip-audit==(\d+)\.(\d+)\.(\d+)\s', text)
    ok.append(report("pip-audit pinned to an exact version", bool(pa)))
    cp = re.search(r'cp [^\n]*\.github/workflows/release\.yml', text)
    ok.append(report("the test step copies release.yml in beside the tests", bool(cp)))
    ok.append(report("the test step copies the bundled videos in", 'cp -r ../videos .' in text))
    ok.append(report("the test step makes the aac/ fixtures when they are missing", '[ -d aac ] || python make_aac_fixtures.py' in text))
    ok.append(report("the test step has an ffmpeg for the playback checks", 'M3U_FFMPEG' in text and 'install -y --no-install-recommends ffmpeg' in text))


class Req:
    def __init__(self):
        self.path = '/'; self.method = 'GET'; self.headers = {}; self.query = {}


async def csp_checks(ok):
    print("\nTest 2: the page carries no inline event handlers")
    found = re.findall(r'<[a-zA-Z][^>]*\son(?:click|error|load|input|change|submit|keydown|focus|blur)\s*=', HTML)
    ok.append(report(f"no on...= attributes ({len(found)} left)", not found))

    print("\nTest 3: the dashboard's script policy names its scripts by hash, no inline allowance")
    p = make_proxy()
    old = os.getcwd()
    os.chdir(HERE)
    try:
        r = await p.handle_dashboard(Req())
    finally:
        os.chdir(old)
    csp = r.headers.get('Content-Security-Policy', '')
    script = next((d for d in csp.split(';') if d.strip().startswith('script-src')), '')
    ok.append(report("script-src present", bool(script)))
    ok.append(report("no 'unsafe-inline' for scripts", "'unsafe-inline'" not in script))
    blocks = re.findall(r'<script>(.*?)</script>', HTML, re.S)
    want = ["'sha256-" + base64.b64encode(hashlib.sha256(b.encode('utf-8')).digest()).decode() + "'" for b in blocks]
    ok.append(report(f"each of the {len(blocks)} inline scripts is listed by its hash", blocks and all(w in script for w in want)))
    ok.append(report("the rest of the policy is kept", "frame-ancestors 'none'" in csp and "object-src 'none'" in csp))
    ok.append(report("the class default has no inline script allowance either",
                     "'unsafe-inline'" not in m.M3UHLSRedirectProxy.DASHBOARD_CSP.split('style-src')[0]))


def dashboard_checks(ok):
    print("\nTest 4: Watching now counts people, not channels")
    ok.append(report("a watchCounts helper exists and the tile uses it",
                     'function watchCounts(' in HTML and 'watchCounts(' in fn_body('renderKpis')))

    print("\nTest 5: the card's End now is End channel")
    ok.append(report("card button says End channel", '>End channel</button>' in HTML and '>End now</button>' not in HTML))
    guide = HTML[HTML.find('id="guide-body"'):]
    ok.append(report("the Guide uses the same words", 'End channel' in guide and 'End now' not in guide))

    print("\nTest 6: the status sub-line dot speaks for the sub-line only")
    body = fn_body('renderStatusLine')
    ok.append(report("its tone is not the band's tone", 'dot ${st.tone}' not in body and 'subTone' in body))

    print("\nTest 7: small fixes")
    sheet = HTML[HTML.find('id="shortcut-sheet"'):][:1500]
    ok.append(report("shortcut sheet has a close X", 'panel-close' in sheet or 'aria-label="Close' in sheet))
    ok.append(report("rows that cannot be clicked do not light up on hover",
                     '.stream:hover' not in HTML and '.acct:hover' not in HTML))
    ok.append(report("footer media server address is set as code", '<code' in fn_body('renderFooter') or
                     re.search(r"footer-emby'\)\.innerHTML\s*=.*<code", HTML) is not None))
    ok.append(report("down channel name can wrap on a phone, meta beneath",
                     re.search(r'\.down-row \{[^}]*flex-wrap: wrap', HTML) is not None))
    ok.append(report("Settings tabs fade at the edge on phones", 'mask-image' in HTML[HTML.find('.settings-nav { flex-direction: row'):][:600]))
    ok.append(report("empty Now playing says how to connect a player", 'data-guide="connect"' in fn_body('renderStreams')))
    ok.append(report("state chips button has a label naming the Guide",
                     'aria-label="${esc(' in HTML[HTML.find('class="chip-link stream-chips"'):][:400]))
    ok.append(report("a mark's note wraps", re.search(r'\.ts-mark span \{[^}]*white-space: normal', HTML) is not None))
    ok.append(report("removing a mark asks first", 'confirmDialog' in fn_body('removeMark')))

    print("\nTest 8: Round 18 leftovers")
    ok.append(report("details card height uses dvh on phones", '100dvh' in HTML[HTML.find('.acct-card {'):][:500]))
    ok.append(report("Last 24 hours refits when the tiles change size", 'ResizeObserver' in HTML and 'fitRecent' in
                     HTML[HTML.find('new ResizeObserver(', HTML.find('function fitRecent')):][:300]))
    ok.append(report("Black theme line says OLED once", 'Black (OLED) for OLED screens' not in HTML))
    ok.append(report("Not available shows only when the app knows", 'account_info_reported === false' in fn_body('endsInfo')))

    print("\nTest 9: Round 19 leftovers")
    row = fn_body('viewerRow')
    ok.append(report("the Ended note keeps focus after the button goes",
                     'tabindex="-1"' in row and 'data-focus-key="endv:' in row[row.find('Ended.') - 300:]))
    ok.append(report("End errors for things no longer shown are dropped", 'endErrors.delete' in fn_body('renderStreams')))
    ok.append(report("focus lands on Now playing after End channel", 'focus' in fn_body('endStream')))


async def server_checks(ok):
    print("\nTest 10: account details: unknown until the lists are loaded")
    p = make_proxy()
    src = p.sources[0]
    if not m.account_info_url(src.url):
        p.channel_cache.pop(src.priority, None)
        ok.append(report("not loaded yet: reported is None, not False",
                         p._account_info_reported(src) is None))
        p.channel_cache[src.priority] = {'X': 'http://example.invalid/play/abc'}
        ok.append(report("loaded with no account in its links: False", p._account_info_reported(src) is False))
    else:
        ok.append(report("source has a details address: True", p._account_info_reported(src) is True))

    print("\nTest 11: End channel still ends the encoding when the server gives no play session id")
    from test_round19 import FakeEmby, sess, tuned, poll
    p = await tuned(); emby = FakeEmby()
    s = sess('B', 'DEV-B', True, 'nan', 'Roku Express'); s['PlaySessionId'] = ''
    emby.sessions = [s]
    await poll(p, emby)
    emby.calls.clear()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_channel(CH, "'admin'")
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("stop sent", ('POST', '/Sessions/B/Playing/Stop') in emby.calls))
    ok.append(report("encoding ended on that device (Round 22: real servers give no play session id)", any(c[0] == 'DELETE' and 'DeviceId=DEV-B' in str(c[1]) for c in emby.calls)))


async def review_checks(ok):
    print("\nTest 12: the failover transcode kill reaches a session with or without a play session id")
    from test_round19 import FakeEmby, sess, tuned
    p = await tuned(); emby = FakeEmby()
    a = sess('A', 'DEV-A', False, 'nan', 'Roku'); a['PlaySessionId'] = ''
    b = sess('B', 'DEV-B', False, 'sam', 'TV'); b['PlaySessionId'] = ''
    b['PlayState'] = dict(b.get('PlayState') or {}, PlaySessionId='PS-B')
    emby.sessions = [a, b]
    with patch.object(m.aiohttp, 'ClientSession', lambda *a_, **k: FakeEmbySession(emby)):
        await p._kill_emby_transcode(CH, 'test')
    dels = [c for c in emby.calls if c[0] == 'DELETE']
    ok.append(report("the session with no play id is stopped by device (Round 22)", any('DEV-A' in str(c) for c in dels)))
    ok.append(report("the play id in PlayState is used", any('PS-B' in str(c) for c in dels)))

    print("\nTest 13: a dashboard saved with Windows line ends still matches its hashes")
    import tempfile
    d = tempfile.mkdtemp()
    page = os.path.join(d, 'dashboard.html')
    with open(page, 'wb') as f:
        f.write(b'<html><script>\r\nlet a = 1;\r\n</script></html>')
    p2 = make_proxy()
    _, csp = p2._dashboard_with_csp(m.Path(page))
    want = "'sha256-" + base64.b64encode(hashlib.sha256(b'\nlet a = 1;\n').digest()).decode() + "'"
    ok.append(report("CRLF is hashed as the browser does (as LF)", want in csp))
    old = os.getcwd(); os.chdir(d)
    try:
        os.remove(page)
        with patch.object(m.Path, 'exists', lambda self: True):
            r = await p2.handle_dashboard(Req())
        ok.append(report("a page swapped out mid-request is a 404, not a crash", r.status == 404))
    finally:
        os.chdir(old)

    print("\nTest 14: review fixes on the page")
    wc = fn_body('watchCounts')
    ok.append(report("Watching now skips ended players", 'ended' in wc))
    ok.append(report("a channel with no listed players counts as one", 'unlisted.length' in wc))
    sl = fn_body('renderStatusLine')
    ok.append(report("sub-line dot is green only for a channel playing", "=== 'playing'" in sl and 'is_ghost' in sl))
    rm = fn_body('removeMark')
    ok.append(report("a confirmed removal is not dropped when the list redraws", '!btn.isConnected' not in rm))
    ok.append(report("chip label built from plain words, not escaped HTML", 'chipWords' in HTML and "c.replace(/<[^>]*>/g" not in HTML))


async def main():
    ok = []
    release_checks(ok)
    await csp_checks(ok)
    dashboard_checks(ok)
    await server_checks(ok)
    await review_checks(ok)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
