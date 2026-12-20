"""
Round 9, part 3: findings from the failover and redaction sweep.
- A rate limit on the serving account backs off: no retries, no fresh token,
  no portal request, and it is not treated as a refusal.
- A candidate's rate limit in the failover probe is recorded and stops the probe.
- Refusals at the edge (portal fine, playlist refused) on several accounts
  start the IP-level backoff, which a portal success does not wipe out.
Run from this folder:  python test_round9c.py
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession, FakeResp

CH = 'BIG TEN NETWORK HD'
ENC = base64.urlsafe_b64encode(CH.encode()).decode() + '.m3u8'
results = []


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
    results.append(bool(ok))


class Prov(FakeProvider):
    """edge_status[acct] = status the EDGE playlist fetch returns (portal resolve still works)."""
    def __init__(self):
        super().__init__()
        self.edge_status = {}


class Sess(FakeSession):
    def get(self, url, **kw):
        acct = self.p.account_of(url)
        is_edge = 'token=' in url and not url.split('?')[0].endswith('.ts')
        if is_edge and acct in self.p.edge_status:
            self.p.fetch_calls += 1
            self.p.fetch_by_account[acct] = self.p.fetch_by_account.get(acct, 0) + 1
            return FakeResp(self.p.edge_status[acct], '', url)
        return super().get(url, **kw)


def patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: Sess(prov))


async def request(p, prov):
    try:
        with patched(prov):
            return await p.handle_hls_playlist(R()), False
    except m.web.HTTPFound as e:
        return e, True


async def playing(prov):
    p = make_proxy()
    await request(p, prov)
    serve = p.channel_serves[CH]
    p.active_streams[serve.stream_key].confirm_from_emby(is_paused=False)
    serve.last_rotation = None
    return p, serve


async def main():
    real = (m.FailoverTuning.playlist_timeout, m.FailoverTuning.refusal_hold_seconds)
    m.FailoverTuning.playlist_timeout = 1
    m.FailoverTuning.refusal_hold_seconds = 45

    print("\nA rate limit on the serving account")
    prov = Prov()
    p, serve = await playing(prov)
    acct = prov.account_of(serve.edge_url)
    resolves, fetches = prov.resolve_calls, prov.fetch_by_account.get(acct, 0)
    prov.edge_status[acct] = 888
    r, placeholder = await request(p, prov)
    report(f"one request to the rate-limited account, no retries ({prov.fetch_by_account.get(acct, 0) - fetches})",
           prov.fetch_by_account.get(acct, 0) - fetches == 1)
    report(f"no portal request during the rate limit ({prov.resolve_calls - resolves})", prov.resolve_calls == resolves)
    report("the rate limit is recorded", p.portal_rate_limited)
    report("it is not treated as a refusal", not serve.saw_refusal and serve.refusal_hold_since is None)
    report("the viewer keeps the last good playlist", not placeholder and '#EXT-X-ENDLIST' not in r.text)

    print("\nA candidate rate-limited during the failover probe")
    prov = Prov()
    p, serve = await playing(prov)
    first = prov.account_of(serve.edge_url)
    prov.edge_status[first] = 403
    others = [a for a in ['ACCT%04d' % i for i in range(1, 13)] if a != first]
    for a in others:
        prov.edge_status[a] = 888
    before = {a: prov.fetch_by_account.get(a, 0) for a in others}
    await request(p, prov)
    asked = [a for a in others if prov.fetch_by_account.get(a, 0) > before[a]]
    report(f"the probe stops at the first candidate that says rate limited ({len(asked)} asked)", len(asked) == 1)
    report("and the rate limit is recorded", p.portal_rate_limited)

    print("\nRefusals at the edge on several accounts")
    prov = Prov()
    p, serve = await playing(prov)
    for a in ['ACCT%04d' % i for i in range(1, 13)]:
        prov.edge_status[a] = 407
    await request(p, prov)
    report("one channel refused on every account does not pause the provider for everyone",
           not p._in_portal_backoff())

    def edge(prio, ch, status=403):
        try:
            p._record_edge_refusal(prio, ch, status)
        except TypeError:
            p._record_edge_refusal(prio, ch)
    p.edge_refusals.clear()
    p.portal_backoff_until = None
    edge(1, 'PPV 1', 404); edge(2, 'PPV 1', 404); edge(3, 'PPV 1', 404); edge(4, 'PPV 2', 404)
    report("channels that are offline (404) do not pause the provider", not p._in_portal_backoff())
    p.edge_refusals.clear()
    p.portal_backoff_until = None
    edge(1, 'CH A'); edge(2, 'CH A'); edge(3, 'CH A')
    report("three accounts refusing the same channel is the channel, not the IP", not p._in_portal_backoff())
    edge(4, 'CH B')
    report("accounts refusing different channels start the backoff", p._in_portal_backoff())
    fetches = prov.fetch_calls + prov.resolve_calls
    serve.last_rotation = None
    await request(p, prov)
    report(f"the next reload during the backoff asks the provider at most once ({prov.fetch_calls + prov.resolve_calls - fetches})",
           prov.fetch_calls + prov.resolve_calls - fetches <= 1)

    print("\nA serve that was ended while a reload was still running")
    prov = Prov()
    p, serve = await playing(prov)
    p._end_serve(CH)
    with patched(prov):
        body = await p._get_playlist_body(serve)
    held = [s.priority for s in p.sources if serve.stream_key in s.active_streams]
    report(f"it does not take an account again ({held or 'none'})", serve.source is None and not held)
    serve.edge_url = None
    with patched(prov):
        await p._failover_probe(serve)
        p._rotate_serve_source(serve)
    held = [s.priority for s in p.sources if serve.stream_key in s.active_streams]
    report(f"nor through the failover probe or a direct switch ({held or 'none'})",
           serve.source is None and not held)

    print("\nA serve dropped by stale-stream cleanup")
    prov = Prov()
    p, serve = await playing(prov)
    st = p.active_streams[serve.stream_key]
    from datetime import datetime as _dt
    for k, v in list(vars(st).items()):
        if isinstance(v, _dt):
            setattr(st, k, v - timedelta(hours=2))
    st.emby_confirmed = False
    await p.cleanup_stale_streams()
    gone = CH not in p.channel_serves
    p.recent_cleanups.clear()
    await request(p, prov)                      # the channel is tuned again at once
    fresh = p.channel_serves.get(CH)
    mine = fresh.source if fresh else None
    with patched(prov):
        p._rotate_serve_source(serve)           # the old serve's reload finishes late
    st2 = p.active_streams.get(serve.stream_key)
    report(f"is ended too, so a late reload on it cannot move the new viewer's stream (dropped={gone})",
           gone and fresh is not serve and mine is not None and st2 is not None
           and st2.source is mine and serve.stream_key in mine.active_streams
           and p.stream_source_map.get(serve.stream_key) == mine.priority)

    m.FailoverTuning.playlist_timeout, m.FailoverTuning.refusal_hold_seconds = real
    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
