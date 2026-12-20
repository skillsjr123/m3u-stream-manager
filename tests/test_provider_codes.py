"""
Provider status codes are configurable ([provider] in config.ini).

The provider used until late Nov 2026 refused with 403 and rate limited with
888; the one since Dec 2026 refuses with 407, and has sent 5xx and 200 bodies
reading "FAILED TO CONNECT". These cases check that each meaning drives the
right behaviour, and that the defaults behave as before.

Run from this folder:  python test_provider_codes.py
"""
import asyncio, sys, os
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession, FakeResp, playlist_body

CH = 'BIG TEN NETWORK HD'
P = m.ProviderResponses
DEFAULTS = dict(refused_codes=P.refused_codes, rate_limit_codes=P.rate_limit_codes,
                provider_error_codes=P.provider_error_codes, other_codes=P.other_codes,
                provider_error_text=P.provider_error_text)


def reset_codes(**over):
    for k, v in DEFAULTS.items():
        setattr(P, k, v)
    for k, v in over.items():
        m.M3UHLSRedirectProxy._apply_provider_setting(k, v)


class CodeProvider(FakeProvider):
    def __init__(self, portal=None, edge=None, segment=None):
        super().__init__()
        self.portal = portal      # (status, body) answered by the portal, or None
        self.edge = edge          # (status, body) for edge playlist fetches
        self.segment = segment    # status for segment probes


class CodeSession(FakeSession):
    def get(self, url, **kw):
        if url.split('?')[0].endswith('.ts') and self.p.segment:
            return FakeResp(self.p.segment, '', url)
        portal = '/live/' in url and 'token=' not in url
        if portal and self.p.portal:
            status, body = self.p.portal
            return FakeResp(status, body, url)
        if not portal and not url.split('?')[0].endswith('.ts') and self.p.edge:
            status, body = self.p.edge
            return FakeResp(status, body, url)
        return super().get(url, **kw)


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


async def resolve(p, prov, serve):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: CodeSession(prov)):
        return await p._resolve_edge_url(CH, p.sources[0], serve)


async def body(p, prov, serve):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: CodeSession(prov)):
        return await p._get_playlist_body(serve)


async def main():
    r = []

    print("\nTest 1: defaults - 403 and 407 are account refusals, 888 and 429 rate limits")
    for code in (403, 407):
        reset_codes(); p = make_proxy(); s = m.ChannelServe(CH)
        await resolve(p, CodeProvider(portal=(code, '')), s)
        r.append(report(f"{code}: counted as a refusal, not a hang",
                        s.saw_refusal and not s.saw_hang and len(p.portal_failures) == 1
                        and not p.transport_failures and not p.portal_rate_limited))
    for code in (888, 429):
        reset_codes(); p = make_proxy(); s = m.ChannelServe(CH)
        await resolve(p, CodeProvider(portal=(code, '')), s)
        r.append(report(f"{code}: rate limit backoff engaged at once", p.portal_rate_limited))

    print("\nTest 2: defaults - an unlisted code (509, 502) is still a refusal, as before")
    for code in (509, 502):
        reset_codes(); p = make_proxy(); s = m.ChannelServe(CH)
        await resolve(p, CodeProvider(portal=(code, '')), s)
        r.append(report(f"{code}: refusal", s.saw_refusal and len(p.portal_failures) == 1))

    print("\nTest 3: remapped - a provider whose rate limit is 509 and refusal is 401")
    reset_codes(rate_limit_codes='509', refused_codes='401')
    p = make_proxy(); s = m.ChannelServe(CH)
    await resolve(p, CodeProvider(portal=(509, '')), s)
    r.append(report("509 now engages the rate limit backoff", p.portal_rate_limited))
    p = make_proxy(); s = m.ChannelServe(CH)
    await resolve(p, CodeProvider(portal=(888, '')), s)
    r.append(report("888 is no longer special: falls to 'any other code' (refused)",
                    not p.portal_rate_limited and s.saw_refusal))

    print("\nTest 4: provider-side error codes do not blame the account")
    reset_codes(provider_error_codes='502, 504')
    p = make_proxy(); s = m.ChannelServe(CH)
    for i in range(3):
        await resolve(p, CodeProvider(portal=(504, '')), s)
    r.append(report("504 on the portal is a hang: no refusal recorded",
                    s.saw_hang and not s.saw_refusal and not p.portal_failures
                    and len(p.transport_failures) == 3))
    r.append(report("three of them do not trip the refusal (IP refused) backoff",
                    not p.portal_rate_limited))

    print("\nTest 5: provider-side error on the edge playlist keeps the last good playlist")
    for codes, expect_refused in (('', True), ('502', False)):
        reset_codes(provider_error_codes=codes)
        p = make_proxy(); s = m.ChannelServe(CH)
        good = await body(p, CodeProvider(), s)
        await body(p, CodeProvider(edge=(502, '')), s)
        label = 'listed' if codes else 'not listed'
        r.append(report(f"502 {label}: last failure counted as {'refusal' if expect_refused else 'hang'}",
                        bool(good) and s.last_failure_refused == expect_refused))

    print("\nTest 6: a 200 body reading FAILED TO CONNECT")
    reset_codes()
    p = make_proxy(); s = m.ChannelServe(CH)
    await resolve(p, CodeProvider(portal=(200, 'FAILED TO CONNECT')), s)
    r.append(report("default: refusal, as before", len(p.portal_failures) == 1 and not p.transport_failures))
    reset_codes(provider_error_text='failed to connect | offline')
    p = make_proxy(); s = m.ChannelServe(CH)
    await resolve(p, CodeProvider(portal=(200, '<b>FAILED TO CONNECT</b>')), s)
    r.append(report("with the phrase listed (any case): provider-side error",
                    not p.portal_failures and len(p.transport_failures) == 1 and s.saw_hang))

    print("\nTest 7: 'any other code' set to provider-side error")
    reset_codes(other_codes='provider_error')
    p = make_proxy(); s = m.ChannelServe(CH)
    await resolve(p, CodeProvider(portal=(555, '')), s)
    r.append(report("unlisted 555 is a provider-side error", s.saw_hang and not s.saw_refusal))
    p = make_proxy(); s = m.ChannelServe(CH)
    await resolve(p, CodeProvider(portal=(407, '')), s)
    r.append(report("listed 407 is still a refusal", s.saw_refusal))

    print("\nTest 8: segment probe")
    for codes, expect_served in (('', False), ('503', True)):
        reset_codes(provider_error_codes=codes)
        p = make_proxy(); s = m.ChannelServe(CH)
        out = await body(p, CodeProvider(segment=503), s)
        served = bool(out) and '#EXTINF' in out
        label = 'listed' if codes else 'not listed'
        r.append(report(f"segment 503 {label}: playlist {'served' if expect_served else 'withheld'}",
                        served == expect_served))

    print("\nTest 9: config.ini [provider] is read at startup; bad values keep the default")
    reset_codes()
    with open('test_config_codes.ini', 'w') as f:
        f.write(open('test_config_serve.ini').read()
                + "\n[provider]\nrefused_codes = 407, 401\nrate_limit_codes = 9999\n"
                  "provider_error_text = FAILED TO CONNECT\n")
    p = m.M3UHLSRedirectProxy('test_config_codes.ini')
    r.append(report("refused codes and phrase loaded",
                    P.refused_codes == {401, 407} and P.provider_error_text == ('FAILED TO CONNECT',)))
    r.append(report("invalid rate_limit_codes ignored, default kept", P.rate_limit_codes == {429, 888}))
    reset_codes()

    print(f"\n{sum(r)}/{len(r)} passed")
    return all(r)


if __name__ == '__main__':
    ok = asyncio.run(main())
    sys.exit(0 if ok else 1)
