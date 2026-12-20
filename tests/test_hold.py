"""
Replays 2026-12-02 21:41: Discovery had played for two hours when source 1
answered HTTP 407, and the two accounts tried next (7 and 8, idle all evening)
refused too. The proxy ended the stream, and the Roku sat at 33% for good: it
never asked Emby again. On 12-01 the same channel recovered on its own a minute
after a burst of 407s, so the burst was brief.

A playing stream now rides out refusals for refusal_hold_seconds (45s) on its
last good playlist before it is ended.

Covers:
  1. every account refusing: the stream is held, not ended
  2. held reloads do not mark the channel down (that would end it anyway)
  3. the provider answering again: playback continues, the hold clears
  4. still refused when the hold runs out: the stream is ended as before
  5. a hang past its own limit is ended straight away, with no extra hold
  6. refusal_hold_seconds = 0 restores the old immediate end

Run from this folder:  python test_hold.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession

CH = 'BIG TEN NETWORK HD'
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'
ACCTS = ['ACCT0001', 'ACCT0002', 'ACCT0003', 'ACCT0004', 'ACCT0005', 'ACCT0006',
         'ACCT0007', 'ACCT0008', 'ACCT0009', 'ACCT0010', 'ACCT0011', 'ACCT0012']


class T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class R:
    def __init__(self):
        self.match_info = {'channel': ENC}
        self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'
        self.transport = T()


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


class Prov(FakeProvider):
    def __init__(self):
        super().__init__()
        self.hanging = set()


class Sess(FakeSession):
    def get(self, url, **kw):
        acct = self.p.account_of(url)
        if acct in self.p.hanging:
            class Ctx:
                async def __aenter__(s):
                    await asyncio.sleep(m.FailoverTuning.playlist_timeout)
                    raise asyncio.TimeoutError()
                async def __aexit__(s, *a): return False
            return Ctx()
        return super().get(url, **kw)


def patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: Sess(prov))


async def request(p, prov):
    try:
        with patched(prov):
            r = await p.handle_hls_playlist(R())
            return r, is_outage_video(r)
    except m.web.HTTPFound as e:
        return e, True


def is_outage_video(r):
    """The outage video: a live playlist of /placeholder/ segments (it used to
    be a redirect to a fixed clip)."""
    return '/placeholder/' in (getattr(r, 'text', None) or '')


def segment_account(text):
    for acct in ACCTS:
        if f'/{acct}/' in text:
            return acct
    return None


async def just_rotated(prov):
    """A playing stream that switched accounts 13 seconds ago."""
    p = make_proxy()
    await request(p, prov)
    serve = p.channel_serves[CH]
    p.active_streams[serve.stream_key].confirm_from_emby(is_paused=False)
    serve.last_rotation = m.utcnow() - timedelta(seconds=13)
    return p, serve


async def main():
    ok = []
    real = (m.FailoverTuning.playlist_timeout, m.FailoverTuning.endlist_grace_rounds,
            m.FailoverTuning.refusal_hold_seconds)
    m.FailoverTuning.playlist_timeout = 1
    m.FailoverTuning.endlist_grace_rounds = 0      # production config
    m.FailoverTuning.refusal_hold_seconds = 45

    print("\nTest 1: every account refusing - the stream is held, not ended")
    prov = Prov()
    p, serve = await just_rotated(prov)
    serve.last_rotation = None
    for a in ACCTS:
        prov.dead.add(a)
    r, placeholder = await request(p, prov)
    ok.append(report("no ENDLIST, no placeholder",
                     not placeholder and '#EXT-X-ENDLIST' not in r.text))
    ok.append(report("served the last good playlist", r.text.startswith('#EXTM3U')))
    ok.append(report("hold started", serve.refusal_hold_since is not None))

    print("\nTest 2: held reloads do not mark the channel down")
    for _ in range(m.FailoverTuning.serve_down_after + 3):
        serve.last_rotation = None
        r, placeholder = await request(p, prov)
    ok.append(report(f"{m.FailoverTuning.serve_down_after + 3} more refused reloads, "
                     f"still not down", not p.is_channel_down(CH)))
    ok.append(report("and still playing", not placeholder and '#EXT-X-ENDLIST' not in r.text))

    print("\nTest 3: the provider answers again - playback continues")
    prov.dead.clear()
    p.portal_backoff_until = None
    serve.last_rotation = None
    serve.next_switch_attempt = None
    r, placeholder = await request(p, prov)
    if p.channel_serves.get(CH) is serve and serve.refusal_hold_since is not None:
        r, placeholder = await request(p, prov)     # one more reload if mid-backoff
    ok.append(report("fresh playlist served", not placeholder and r.text.startswith('#EXTM3U')
                     and '#EXT-X-ENDLIST' not in r.text))
    ok.append(report("hold cleared", serve.refusal_hold_since is None))

    print("\nTest 4: still refused when the hold runs out - ended as before")
    prov4 = Prov()
    p4, serve4 = await just_rotated(prov4)
    serve4.last_rotation = None
    for a in ACCTS:
        prov4.dead.add(a)
    await request(p4, prov4)
    serve4.refusal_hold_since = m.utcnow() - timedelta(
        seconds=m.FailoverTuning.refusal_hold_seconds + 1)
    serve4.last_rotation = None
    r4, placeholder4 = await request(p4, prov4)
    ok.append(report("ENDLIST after the hold", not placeholder4 and '#EXT-X-ENDLIST' in r4.text))
    held = [src.priority for src in p4.sources if serve4.stream_key in src.active_streams]
    ok.append(report(f"and the account it was on is released ({held or 'none held'})", not held))
    refuser = p4.active_streams[serve4.stream_key].source
    ok.append(report("and the account that refused is not picked first for the restart",
                     refuser is not None and refuser.priority in p4.failed_sources.get(CH, set())))
    # The media server starts the channel again once the provider is back: the
    # account that now plays it must hold it again, so it is billed and not
    # handed to a second viewer.
    prov4.dead.clear()
    # Back means the provider-wide pause the refusals started is over too.
    # During it a restart gets the outage video and holds no account, since
    # nothing is playing (test_outage_video covers that).
    p4._clear_portal_backoff()
    p4.loop_viewers.clear()
    gone = p4.active_streams[serve4.stream_key].source
    if gone is not None:
        # With one or two accounts the released one is the next pick.
        p4._get_next_available_source = lambda *a, **k: gone
    for _ in range(3):
        sv = p4.channel_serves.get(CH)
        if sv is not None:
            sv.last_rotation = None
        r4b, ph4b = await request(p4, prov4)
    sv = p4.channel_serves.get(CH)
    st = p4.active_streams.get(sv.stream_key) if sv else None
    ok.append(report("a restart after that holds the account it plays on again",
                     sv is not None and sv.source is not None and st is not None
                     and sv.stream_key in sv.source.active_streams and st.source is sv.source))

    print("\nTest 5: a hang past its own limit gets no extra hold")
    prov5 = Prov()
    p5, serve5 = await just_rotated(prov5)
    serve5.last_rotation = None
    for a in ACCTS:
        prov5.hanging.add(a)
    serve5.edge_url = None
    serve5.last_good_time = m.utcnow() - timedelta(
        seconds=m.FailoverTuning.playlist_stale_seconds_hang + 30)
    r5, placeholder5 = await request(p5, prov5)
    ok.append(report("ended at once", not placeholder5 and '#EXT-X-ENDLIST' in r5.text))
    ok.append(report("no hold started", serve5.refusal_hold_since is None))

    print("\nTest 6: refusal_hold_seconds = 0 restores the immediate end")
    m.FailoverTuning.refusal_hold_seconds = 0
    prov6 = Prov()
    p6, serve6 = await just_rotated(prov6)
    serve6.last_rotation = None
    for a in ACCTS:
        prov6.dead.add(a)
    r6, placeholder6 = await request(p6, prov6)
    ok.append(report("ENDLIST straight away", not placeholder6 and '#EXT-X-ENDLIST' in r6.text))

    (m.FailoverTuning.playlist_timeout, m.FailoverTuning.endlist_grace_rounds,
     m.FailoverTuning.refusal_hold_seconds) = real
    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
