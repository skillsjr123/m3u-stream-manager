"""
Replays the 2026-09-23 22:06-22:08 rate limiting. Every tune-in got HTTP 888
("too many requests") on every account while an established stream kept playing
untouched - 888 is about our IP's portal request rate, not about an account.

Worse, we were feeding it: one failed tune-in made FOUR portal requests in under
a second, and the first two were the SAME account, because the loop re-resolved
the current source before probing others. Each backoff then expired straight
into another burst.

Covers:
  1. a single 888 engages backoff on its own (no confirming on other accounts)
  2. the pause is short, because viewers retry rather than wait
  3. one account is never resolved twice in a single request
  4. a failed tune-in makes far fewer portal requests than before
  5. ordinary 403s still use the 3-accounts-in-10s rule
  6. an established stream is unaffected while new tune-ins are limited
  7. the backoff is half-open: one trial request per interval, no more
  8. a viewer retrying gets straight in once the provider lets up
  9. a proactive REFRESH does not spend the trial request
 10. background checks do not consume the trial (the 3h40m bug)
 11. a real tune-in clears the backoff once the provider answers
 12. a health check clears it too, and there is an absolute ceiling

Run from this folder:  python test_888.py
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


class LimitedProvider(FakeProvider):
    """Portal answers 888 to everything; segments keep flowing as normal."""
    def __init__(self):
        super().__init__()
        self.rate_limited = False
        self.portal_hits = []          # (account) per portal request


class LimitedSession(FakeSession):
    def get(self, url, **kw):
        acct = self.p.account_of(url)
        # A portal request is the un-tokenised URL; once resolved, the edge URL
        # carries a token and never touches the portal again.
        portal = '/live/' in url and 'token=' not in url
        if portal:
            self.p.portal_hits.append(acct)
            if self.p.rate_limited:
                class Resp:
                    status = 888
                    url = 'http://portal/denied'
                    async def text(s): return 'too many requests'

                class Ctx:
                    async def __aenter__(s): return Resp()
                    async def __aexit__(s, *a): return False
                return Ctx()
        return super().get(url, **kw)


def patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: LimitedSession(prov))


async def tuned(prov):
    p = make_proxy()
    with patched(prov):
        await p.handle_hls_playlist(R())
    serve = p.channel_serves[CH]
    st = p.active_streams[serve.stream_key]
    st.confirm_from_emby(is_paused=False)
    serve.last_rotation = None
    return p, serve, st


async def main():
    ok = []

    print("\nTest 1: a single 888 engages backoff by itself")
    prov = LimitedProvider()
    p, serve, st = await tuned(prov)
    prov.rate_limited = True
    serve.edge_url = None                      # force a resolve
    prov.portal_hits.clear()
    with patched(prov):
        await p.handle_hls_playlist(R())
    ok.append(report("backoff engaged", p._in_portal_backoff()))
    ok.append(report(f"only one portal request made (got {len(prov.portal_hits)})",
                     len(prov.portal_hits) == 1))

    print("\nTest 2: the pause is short, because viewers retry")
    left = (p.portal_backoff_until - m.utcnow()).total_seconds()
    ok.append(report(f"~{m.FailoverTuning.rate_limit_probe_interval}s pause (got {left:.0f}s)",
                     left <= m.FailoverTuning.rate_limit_probe_interval + 1))
    ok.append(report("probe interval default is 10s",
                     m.FailoverTuning.rate_limit_probe_interval == 10))

    print("\nTest 3: no account is resolved twice in one request")
    prov = LimitedProvider()
    p, serve, st = await tuned(prov)
    for a in ACCTS:
        prov.dead.add(a)                       # ordinary 403s, not 888
    serve.edge_url = None
    prov.portal_hits.clear()
    with patched(prov):
        await p.handle_hls_playlist(R())
    dupes = len(prov.portal_hits) - len(set(prov.portal_hits))
    ok.append(report(f"no duplicate accounts (hits: {prov.portal_hits}, dupes: {dupes})",
                     dupes == 0))

    print("\nTest 4: a failed tune-in is cheap at the portal")
    ok.append(report(f"{len(prov.portal_hits)} portal requests (was 4+ per tune-in)",
                     len(prov.portal_hits) <= 3))

    print("\nTest 5: ordinary 403s still need three accounts")
    prov2 = LimitedProvider()
    p2, serve2, st2 = await tuned(prov2)
    prov2.dead.add(ACCTS[serve2.source.priority - 1])
    with patched(prov2):
        r = await p2.handle_hls_playlist(R())
    ok.append(report("one 403 did not engage backoff", not p2._in_portal_backoff()))
    ok.append(report("it rotated and kept serving",
                     r.status == 200 and r.text.startswith('#EXTM3U')))

    print("\nTest 6: an established stream keeps playing while new tunes are limited")
    prov3 = LimitedProvider()
    p3, serve3, st3 = await tuned(prov3)        # resolved before the limit starts
    prov3.rate_limited = True
    prov3.portal_hits.clear()
    with patched(prov3):
        r = await p3.handle_hls_playlist(R())
    ok.append(report("still serving from the cached edge URL",
                     r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report(f"and touched the portal zero times (hits: {prov3.portal_hits})",
                     len(prov3.portal_hits) == 0))

    print("\nTest 7: half-open - retries during the window cost nothing")
    prov = LimitedProvider()
    p, serve, st = await tuned(prov)
    prov.rate_limited = True
    serve.edge_url = None
    with patched(prov):
        await p.handle_hls_playlist(R())        # engages backoff
    prov.portal_hits.clear()
    with patched(prov):                          # an impatient viewer, 5 retries
        for _ in range(5):
            serve.edge_url = None
            await p.handle_hls_playlist(R())
    ok.append(report(f"retries inside the window made no portal requests "
                     f"(got {len(prov.portal_hits)})", len(prov.portal_hits) == 0))

    p.portal_backoff_until = m.utcnow() - timedelta(seconds=1)   # window elapsed
    prov.portal_hits.clear()
    with patched(prov):                          # three viewers try at once
        for _ in range(3):
            serve.edge_url = None
            await p.handle_hls_playlist(R())
    ok.append(report(f"exactly ONE trial request got through (got {len(prov.portal_hits)})",
                     len(prov.portal_hits) == 1))
    ok.append(report("still rate limited after a failed trial", p.portal_rate_limited))

    print("\nTest 8: the viewer's retry gets in as soon as the limit lifts")
    prov.rate_limited = False                    # provider has let up
    p.portal_backoff_until = m.utcnow() - timedelta(seconds=1)
    serve.edge_url = None
    with patched(prov):
        r = await p.handle_hls_playlist(R())
    ok.append(report("that retry played", r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report("backoff cleared immediately, no waiting out a timer",
                     not p.portal_rate_limited and p.portal_backoff_until is None))

    print("\nTest 9: a proactive REFRESH does not spend the trial")
    prov = LimitedProvider()
    p, serve, st = await tuned(prov)
    p.portal_rate_limited = True                 # provider is limiting us
    p.portal_backoff_until = m.utcnow() - timedelta(seconds=1)   # window elapsed
    # Leave the cached edge URL in place: the ONLY reason to touch the portal
    # in this request would be the proactive switch.
    serve.source_since = m.utcnow() - timedelta(
        minutes=m.FailoverTuning.proactive_rotate_minutes + 1)
    serve.last_rotation = None
    prov.portal_hits.clear()
    with patched(prov):
        await p.handle_hls_playlist(R())
    refresh_hits = len(prov.portal_hits)
    ok.append(report(f"REFRESH made no portal request while rate limited "
                     f"(got {refresh_hits})", refresh_hits == 0))
    ok.append(report("and the channel kept serving", serve.rotations == 0))

    print("\nTest 10: a background check does not eat the trial request")
    # _in_portal_backoff() used to close the probe window as a side effect, so
    # the 10s down-channel retest - which asks and then usually sends nothing -
    # consumed every opening and no viewer tune-in ever got one. The backoff
    # then lasted 3h40m on 2026-10-01 while the provider was answering fine.
    prov10 = LimitedProvider()
    p10, serve10, st10 = await tuned(prov10)
    prov10.rate_limited = True
    serve10.edge_url = None
    with patched(prov10):
        await p10.handle_hls_playlist(R())            # engages the rate limit
    p10.portal_backoff_until = m.utcnow() - timedelta(seconds=1)
    for _ in range(5):                                 # background pollers ask
        p10._in_portal_backoff()
    prov10.rate_limited = False                        # provider has let up
    prov10.portal_hits.clear()
    serve10.edge_url = None
    with patched(prov10):
        r = await p10.handle_hls_playlist(R())
    ok.append(report(f"the viewer's request still got through "
                     f"(portal hits: {len(prov10.portal_hits)})",
                     len(prov10.portal_hits) >= 1))
    ok.append(report("and it played", r.status == 200 and r.text.startswith('#EXTM3U')))

    print("\nTest 11: a real tune-in clears the rate limit")
    ok.append(report("backoff cleared by the successful request",
                     not p10.portal_rate_limited and p10.portal_backoff_until is None))

    print("\nTest 12: a health check clears it, and there is a ceiling")
    prov12 = LimitedProvider()
    p12, serve12, st12 = await tuned(prov12)
    p12.portal_rate_limited = True
    p12.rate_limited_since = m.utcnow()
    p12.portal_backoff_until = m.utcnow() + timedelta(seconds=10)
    prov12.rate_limited = False
    with patched(prov12):
        healthy = await p12.test_channel_health(CH)
    ok.append(report("health check succeeded", healthy))
    ok.append(report("and cleared the rate limit on its own",
                     not p12.portal_rate_limited))

    p12.portal_rate_limited = True
    p12.rate_limited_since = m.utcnow() - timedelta(
        seconds=m.FailoverTuning.rate_limit_max_seconds + 5)
    p12.portal_backoff_until = m.utcnow() + timedelta(seconds=10)
    ok.append(report(f"a backoff older than {m.FailoverTuning.rate_limit_max_seconds}s "
                     f"gives up", not p12._in_portal_backoff()))
    ok.append(report("and the flag is gone", not p12.portal_rate_limited))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
