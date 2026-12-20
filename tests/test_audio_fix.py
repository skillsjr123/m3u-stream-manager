"""
Mislabeled AAC Main audio: detected once per channel, fixed in passing.

Uses aac/main.ts (AAC tagged Main, no Main-only feature used) and aac/lc.ts
(the same segment relabeled, which ffmpeg decodes cleanly). When the folder is
missing, make_aac_fixtures.py makes a synthetic pair.

Run from this folder:  python test_audio_fix.py
"""
import asyncio, os, sys
sys.argv = ['t']
import importlib
from unittest.mock import patch
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
m.FailoverTuning.smooth_timestamps = 0   # checks direct segment links; test_smooth.py covers /seg/
from test_serve import make_proxy, FakeProvider, FakeSession, FakeResp

CH = 'BIG TEN NETWORK HD'
MAIN = open('aac/main.ts', 'rb').read()
LC = open('aac/lc.ts', 'rb').read()


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


class _Content:
    def __init__(self, data):
        self.data = data

    async def iter_chunked(self, n):
        for i in range(0, len(self.data), n):
            yield self.data[i:i + n]


class BytesResp(FakeResp):
    def __init__(self, status, data, url):
        super().__init__(status, '', url)
        self.data = data
        self.content = _Content(data)

    async def read(self):
        return self.data


class AudioSession(FakeSession):
    """FakeSession whose segments carry real audio, and counts segment GETs."""
    segment_bytes = MAIN
    fail_segments = False

    def get(self, url, **kw):
        if url.split('?')[0].endswith('.ts'):
            self.p.segment_calls += 1
            if self.fail_segments:
                raise asyncio.TimeoutError()
            if self.p.account_of(url) in self.p.seg_dead:
                return BytesResp(404, b'', url)
            return BytesResp(200, self.segment_bytes, url)
        return super().get(url, **kw)


class Req:
    def __init__(self, token):
        self.match_info = {'token': token}
        self.headers = {}


async def body_for(p, prov, serve, session_cls=AudioSession):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: session_cls(prov)):
        return await p._get_playlist_body(serve)


async def fetch_segment(p, prov, token, session_cls=AudioSession):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: session_cls(prov)):
        return await p.handle_aac_segment(Req(token))


def new_serve(p, prio=1):
    serve = m.ChannelServe(CH)
    serve.stream_key = '127.0.0.1:' + CH
    serve.source = p.get_source_by_priority(prio)
    p.channel_serves[CH] = serve
    return serve


def segment_lines(body):
    return [l for l in body.splitlines() if l and not l.startswith('#')]


async def main():
    results = []

    print("\nTest 1: the relabeler on the real segment")
    rep, out = m.AdtsRelabel.scan(MAIN, relabel=True)
    results.append(report("detects AAC Main with no prediction", rep['main'] == 96 and rep['predicts'] == 0))
    results.append(report("safe to relabel", m.AdtsRelabel.safe(rep)))
    results.append(report("identical to the copy ffmpeg decoded cleanly", out == LC))
    results.append(report("only the 96 profile bytes changed",
                          sum(a != b for a, b in zip(MAIN, out)) == 96 and len(out) == len(MAIN)))
    rep2, out2 = m.AdtsRelabel.scan(LC, relabel=True)
    results.append(report("AAC-LC audio is left alone", rep2['lc'] == 96 and out2 is LC))
    rep3, out3 = m.AdtsRelabel.scan(b'not a transport stream' * 100, relabel=True)
    results.append(report("garbage is left alone", rep3['frames'] == 0 and not m.AdtsRelabel.safe(rep3)))

    print("\nTest 2: a channel with mislabeled audio is served through /aac/")
    p = make_proxy()
    prov = FakeProvider()
    serve = new_serve(p)
    body = await body_for(p, prov, serve)
    lines = segment_lines(body)
    results.append(report("every segment points at /aac/", lines and all(l.startswith('/aac/') for l in lines)))
    results.append(report("the decision is remembered", p._audio_fix.get(CH, (None,))[0] is True))
    calls = prov.segment_calls
    await body_for(p, prov, serve)
    results.append(report("the next reload does not check again",
                          prov.segment_calls - calls <= 1))     # at most the existing segment probe

    results.append(report("dashboard status says 'fixed'", p._audio_status(CH) == 'fixed'))
    old_fix = m.FailoverTuning.audio_fix
    m.FailoverTuning.audio_fix = 0
    results.append(report("...and 'main_off' when the setting is off", p._audio_status(CH) == 'main_off'))
    m.FailoverTuning.audio_fix = old_fix

    print("\nTest 3: /aac/ serves the segment relabeled")
    token = lines[-1][len('/aac/'):-len('.ts')]
    resp = await fetch_segment(p, prov, token)
    results.append(report("200 with MPEG-TS", resp.status == 200 and resp.content_type == 'video/mp2t'))
    results.append(report("body is the relabeled segment", resp.body == LC))

    print("\nTest 4: /aac/ only fetches URLs the proxy issued")
    raw, _, sig = token.rpartition('.')
    bad = (await fetch_segment(p, prov, raw + '.' + ('0' * len(sig)))).status
    results.append(report("a bad signature is refused", bad == 404))
    forged = m.base64.urlsafe_b64encode(b'http://169.254.169.254/latest').decode().rstrip('=')
    results.append(report("an unsigned URL is refused",
                          (await fetch_segment(p, prov, forged + '.' + sig)).status == 404))
    results.append(report("an empty token is refused", (await fetch_segment(p, prov, '')).status == 404))

    print("\nTest 5: refusals and failures pass through")
    prov.seg_dead.add('ACCT0001')
    results.append(report("an edge refusal comes back as the same status",
                          (await fetch_segment(p, prov, token)).status == 404))
    prov.seg_dead.clear()

    class Hang(AudioSession):
        fail_segments = True
    results.append(report("an edge that hangs gives 502", (await fetch_segment(p, prov, token, Hang)).status == 502))

    print("\nTest 6: a segment that does use a Main-only feature is sent unchanged")
    real_scan = m.AdtsRelabel.scan
    with patch.object(m.AdtsRelabel, 'scan',
                      staticmethod(lambda buf, relabel=False: ({**real_scan(buf)[0], 'predicts': 3}, buf))):
        resp = await fetch_segment(p, prov, token)
    results.append(report("original bytes, still playable", resp.status == 200 and resp.body == MAIN))

    print("\nTest 7: normal channels are not touched")
    p2 = make_proxy()
    prov2 = FakeProvider()

    class LcSession(AudioSession):
        segment_bytes = LC
    body = await body_for(p2, prov2, new_serve(p2), LcSession)
    lines = segment_lines(body)
    results.append(report("AAC-LC channel keeps its edge URLs", lines and all(l.startswith('http') for l in lines)))
    results.append(report("dashboard status says 'lc'", p2._audio_status(CH) == 'lc'))

    class EmptySession(AudioSession):
        segment_bytes = b''
    p3 = make_proxy()
    body = await body_for(p3, FakeProvider(), new_serve(p3), EmptySession)
    results.append(report("unreadable audio keeps its edge URLs",
                          all(l.startswith('http') for l in segment_lines(body))))
    results.append(report("dashboard status is empty (not checked)", p3._audio_status(CH) is None))

    print("\nTest 8: a failed check leaves the channel alone and retries soon")
    p4 = make_proxy()
    prov4 = FakeProvider()
    s4 = new_serve(p4)
    body = await body_for(p4, prov4, s4, Hang)
    fix, when = p4._audio_fix.get(CH, (None, None))
    results.append(report("served direct", all(l.startswith('http') for l in segment_lines(body))))
    results.append(report("rechecked within minutes, not hours",
                          fix is False and (m.utcnow() - when) > p4.AUDIO_FIX_TTL - m.timedelta(minutes=3)))

    print("\nTest 9: the setting turns it off")
    old = m.FailoverTuning.audio_fix
    m.FailoverTuning.audio_fix = 0
    p5 = make_proxy()
    prov5 = FakeProvider()
    body = await body_for(p5, prov5, new_serve(p5))
    results.append(report("off: edge URLs, no check", all(l.startswith('http') for l in segment_lines(body))
                          and CH not in p5._audio_fix))
    m.FailoverTuning.audio_fix = old
    results.append(report("listed in Settings", any(s.option == 'audio_fix' for s in m.SETTINGS)))

    print(f"\n{sum(results)}/{len(results)} passed")
    return all(results)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
