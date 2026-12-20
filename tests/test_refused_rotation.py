"""
Replays 2026-12-01 20:16: Discovery rotated from source 9 to source 1, source 1
refused 13 seconds later, and rotation_min_interval (25s) blocked any further
attempt. With nothing left to serve, the proxy ended Jim's stream with 7 of 9
accounts never tried, and his Roku sat at 33% while Emby restarted.

The interval exists to stop sweeps and to stop rotating away from accounts that
are merely slow. A refusal is different: that account is dead, so the interval
no longer applies to it.

Covers:
  1. an account that refuses right after a rotation is rotated away from, and
     the stream keeps playing on a working account
  2. a HANG right after a rotation still respects the interval (no rotation,
     the stale playlist is served instead)
  3. a full refusal still stops quickly: bounded portal requests, then the
     ingest is ended

Run from this folder:  python test_refused_rotation.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
m.FailoverTuning.smooth_timestamps = 0   # checks direct segment links; test_smooth.py covers /seg/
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
            return await p.handle_hls_playlist(R()), False
    except m.web.HTTPFound as e:
        return e, True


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
    real_timeout = m.FailoverTuning.playlist_timeout
    m.FailoverTuning.playlist_timeout = 1
    # These tests predate the refusal hold (v26), which keeps a playing stream
    # alive through refusals for 45 s; test_hold.py covers the hold. Here it is
    # off, as if the hold had already run out.
    real_hold = m.FailoverTuning.refusal_hold_seconds
    m.FailoverTuning.refusal_hold_seconds = 0
    # Production config sets endlist_grace_rounds = 0 (2026-10-10); the code
    # default is 1. Test what actually runs.
    real_grace = m.FailoverTuning.endlist_grace_rounds
    m.FailoverTuning.endlist_grace_rounds = 0

    print("\nTest 1: the account just rotated onto refuses - rotate again, keep playing")
    prov = Prov()
    p, serve = await just_rotated(prov)
    first = serve.source.priority
    first_acct = ACCTS[first - 1]
    prov.dead.add(first_acct)
    r, placeholder = await request(p, prov)
    s1 = p.channel_serves.get(CH)
    ok.append(report("stream not ended (no ENDLIST, no placeholder)",
                     not placeholder and '#EXT-X-ENDLIST' not in r.text))
    ok.append(report("moved to a working account",
                     s1 is not None and s1.source is not None and s1.source.priority != first))
    ok.append(report("and the playlist served comes from it",
                     segment_account(r.text) not in (None, first_acct)))

    print("\nTest 2: a hang right after a rotation still respects the interval")
    prov2 = Prov()
    p2, serve2 = await just_rotated(prov2)
    first2 = serve2.source.priority
    prov2.hanging.add(ACCTS[first2 - 1])
    serve2.edge_url = None
    r2, placeholder2 = await request(p2, prov2)
    ok.append(report("did not rotate", serve2.source.priority == first2))
    ok.append(report("served the last good playlist instead",
                     not placeholder2 and '#EXT-X-ENDLIST' not in r2.text
                     and r2.text.startswith('#EXTM3U')))

    print("\nTest 3: everything refusing still ends quickly, with bounded requests")
    prov3 = Prov()
    p3, serve3 = await just_rotated(prov3)
    for a in ACCTS:
        prov3.dead.add(a)
    before = prov3.resolve_calls
    r3, placeholder3 = await request(p3, prov3)
    made = prov3.resolve_calls - before
    limit = m.FailoverTuning.failure_probe_accounts + 1
    ok.append(report(f"at most {limit} portal requests (made {made})", made <= limit))
    ok.append(report("running ingest ended cleanly",
                     not placeholder3 and '#EXT-X-ENDLIST' in r3.text))

    m.FailoverTuning.playlist_timeout = real_timeout
    m.FailoverTuning.refusal_hold_seconds = real_hold
    m.FailoverTuning.endlist_grace_rounds = real_grace
    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
