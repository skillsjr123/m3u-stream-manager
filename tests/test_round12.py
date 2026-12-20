"""
Round 12: from the Dec 15 and Dec 16 support exports.

1. A tune-in that Emby has not confirmed yet is not cleaned up while the proxy
   is still fighting to keep it alive (a refusal hold, or a reload walking the
   accounts). On Dec 15 17:56 LIFETIME HD was cleaned up mid-failover, and the
   next reload was then ended as a leftover stream: the viewer lost a minute.
2. After an account refuses, the next accounts are asked with a short timeout,
   so a chain of hangs does not add 4s each before the hold (Dec 16 07:45, ABC 13).

Run from this folder:  python test_round12.py
"""
import asyncio, base64, sys, os
from datetime import timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession

CH = 'BIG TEN NETWORK HD'   # the channel the fake provider carries
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'


class T:
    def get_extra_info(self, k): return ('127.0.0.1', 45000)


class R:
    def __init__(self, e):
        self.match_info = {'channel': e}; self.headers = {'Host': 'h'}
        self.host = '127.0.0.1:8080'; self.transport = T()


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


async def tune_unconfirmed():
    """A tune-in that started long enough ago to look like a ghost."""
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
    serve = p.channel_serves[CH]
    st = p.active_streams[serve.stream_key]
    st.start_time = m.utcnow() - timedelta(seconds=m.FailoverTuning.ghost_unconfirmed_timeout + 9)
    return p, serve, st


async def ghost_checks(ok):
    print("\nTest 1: a never-confirmed tune-in in a refusal hold is not cleaned up")
    p, serve, st = await tune_unconfirmed()
    key = serve.stream_key
    serve.refusal_hold_since = m.utcnow()
    await p.cleanup_stale_streams()
    ok.append(report("still tracked during the hold", key in p.active_streams))
    ok.append(report("its serve state is kept", p.channel_serves.get(CH) is serve))
    ok.append(report("no cleanup noted, so no leftover-stream count",
                     CH not in p.recent_cleanups))

    print("\nTest 1b: a hold nobody came back to does not keep it forever")
    p, serve, st = await tune_unconfirmed()
    key = serve.stream_key
    serve.refusal_hold_since = m.utcnow() - timedelta(seconds=m.FailoverTuning.refusal_hold_seconds + 60)
    await p.cleanup_stale_streams()
    ok.append(report("cleaned up after the hold's time is long past", key not in p.active_streams))

    print("\nTest 2: nor while a reload is walking the accounts")
    p, serve, st = await tune_unconfirmed()
    key = serve.stream_key
    await serve.lock.acquire()
    try:
        await p.cleanup_stale_streams()
    finally:
        serve.lock.release()
    ok.append(report("still tracked mid-reload", key in p.active_streams))

    print("\nTest 3: once nothing is being fought for, it is cleaned up as before")
    p, serve, st = await tune_unconfirmed()
    key = serve.stream_key
    await p.cleanup_stale_streams()
    ok.append(report("cleaned up", key not in p.active_streams))
    ok.append(report("cleanup noted", CH in p.recent_cleanups))


class Hanging:
    """Every portal request hangs until the client's timeout ends it."""
    def __init__(self, timeouts, timeout):
        self.timeouts = timeouts; self.timeout = timeout

    def get(self, url, **kw):
        self.timeouts.append(self.timeout.total if self.timeout else None)
        return HangingReq()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class HangingReq:
    async def __aenter__(self):
        raise asyncio.TimeoutError()

    async def __aexit__(self, *a):
        return False


async def hold_checks(ok):
    print("\nTest 4: during a hold the held channel asks its own account, backoff or not")
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
        serve = p.channel_serves[CH]
        serve.refusal_hold_since = m.utcnow() - timedelta(seconds=10)
        serve.last_failure_refused = True
        serve.edge_url = None
        p.portal_backoff_until = m.utcnow() + timedelta(seconds=25)
        before = prov.resolve_calls
        r = await p.handle_hls_playlist(R(ENC))
        body = r.text
    ok.append(report("one request went to the provider", prov.resolve_calls == before + 1))
    ok.append(report("a fresh playlist came back", r.status == 200 and '#EXTINF' in body))
    ok.append(report("the hold is over", serve.refusal_hold_since is None))
    ok.append(report("the backoff is cleared, since the provider answered",
                     p.portal_backoff_until is None))

    print("\nTest 5: still refused, it asks again only after a few seconds")
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
        serve = p.channel_serves[CH]
        prov.dead.add(prov.account_of(serve.edge_url))
        serve.refusal_hold_since = m.utcnow() - timedelta(seconds=10)
        serve.last_failure_refused = True
        serve.edge_url = None
        p.portal_backoff_until = m.utcnow() + timedelta(seconds=25)
        before = prov.resolve_calls
        await p.handle_hls_playlist(R(ENC))
        first = prov.resolve_calls - before
        await p.handle_hls_playlist(R(ENC))
        second = prov.resolve_calls - before - first
        serve.hold_probe_at -= timedelta(seconds=m.FailoverTuning.hold_probe_seconds + 1)
        await p.handle_hls_playlist(R(ENC))
        third = prov.resolve_calls - before - first - second
    ok.append(report("asked once", first == 1))
    ok.append(report("not again on the very next reload", second == 0))
    ok.append(report("again once the interval passed", third == 1))
    ok.append(report("still on hold, not ended", serve.refusal_hold_since is not None
                     and not serve.ended))

    print("\nTest 5b: the portal answering is not enough; the playlist must load")
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
        serve = p.channel_serves[CH]
        serve.refusal_hold_since = m.utcnow() - timedelta(seconds=10)
        serve.last_failure_refused = True
        serve.edge_url = None
        p.portal_backoff_until = m.utcnow() + timedelta(seconds=25)
        prov.transient_403 = 5
        await p.handle_hls_playlist(R(ENC))
    ok.append(report("the pause stays on while the edge refuses", p.portal_backoff_until is not None))
    ok.append(report("and the hold goes on", serve.refusal_hold_since is not None))

    print("\nTest 6: a rate limit is still respected during a hold")
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
        serve = p.channel_serves[CH]
        serve.refusal_hold_since = m.utcnow() - timedelta(seconds=10)
        serve.edge_url = None
        p.portal_backoff_until = m.utcnow() + timedelta(seconds=25)
        p.portal_rate_limited = True
        p.rate_limited_since = m.utcnow()
        before = prov.resolve_calls
        await p.handle_hls_playlist(R(ENC))
    ok.append(report("no request while rate limited", prov.resolve_calls == before))

    print("\nTest 7: after one account hangs, the next ones get a short timeout")
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
    serve = p.channel_serves[CH]
    serve.edge_url = None
    timeouts = []
    with patch.object(m.aiohttp, 'ClientSession',
                      lambda *a, **k: Hanging(timeouts, k.get('timeout'))):
        await p._get_playlist_body(serve)
    full, short = m.FailoverTuning.playlist_timeout, m.FailoverTuning.resolve_timeout_after_hang
    ok.append(report(f"several accounts tried ({len(timeouts)})", len(timeouts) >= 2))
    ok.append(report("the first gets the full timeout", timeouts[:1] == [full]))
    ok.append(report("the rest get the short one", timeouts[1:] and all(t == short for t in timeouts[1:])))
    ok.append(report("short is shorter", short < full))


async def main():
    ok = []
    await ghost_checks(ok)
    await hold_checks(ok)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
