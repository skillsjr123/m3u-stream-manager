"""
Round 19: end one paused viewer on a shared channel, and a paused viewer keeps
its last known way of playing.

Run from this folder:  python test_round19.py
"""
import asyncio, json, os, re, sys
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession
from test_round13 import R, ENC, CH, JResp, FakeEmbySession, held, status_json

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8') as f:
    HTML = f.read()


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


class FakeEmby:
    def __init__(self):
        self.sessions = []
        self.calls = []
        self.fail = False


def sess(sid, dev, paused, name, device, live='LS1', ti=None, method='Transcode', ip='24.204.190.10'):
    s = {'Id': sid, 'DeviceId': dev, 'DeviceName': device, 'UserName': name,
         'Client': 'Roku SG', 'RemoteEndPoint': ip,
         'NowPlayingItem': {'Type': 'TvChannel', 'Name': CH, 'ChannelName': CH},
         'PlayState': {'IsPaused': paused, 'PlayMethod': method, 'LiveStreamId': live},
         'PlaySessionId': 'PS-' + sid}
    if ti is not None:
        s['TranscodingInfo'] = ti
    return s


async def tuned():
    p = make_proxy(); prov = FakeProvider()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(prov)):
        await p.handle_hls_playlist(R(ENC))
    return p


async def poll(p, emby):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.poll_emby_sessions()


def viewers(p):
    st = next(s for s in p.active_streams.values() if s.channel_name == CH)
    return p._viewers_for(st)


def by_device(vs, device):
    return next(v for v in vs if v.get('device_name') == device)


async def end_viewer_checks(ok):
    print("\nTest 1: each viewer carries an end id, and no raw media server ids")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('A', 'DEV-A', False, 'nan', 'Bedroom'),
                     sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2')]
    await poll(p, emby)
    vs = viewers(p)
    ok.append(report("two viewers", len(vs) == 2))
    ok.append(report("each has an end id", all(isinstance(v.get('end_id'), str) and len(v['end_id']) >= 12 for v in vs)))
    ok.append(report("end ids differ", len({v.get('end_id') for v in vs}) == 2))
    text = json.dumps(vs)
    ok.append(report("no device id, session id or play session id in the viewer data",
                     'DEV-A' not in text and 'DEV-B' not in text and 'PS-A' not in text and '"A"' not in text))

    print("\nTest 2: a viewer who is watching is not ended")
    a = by_device(vs, 'Bedroom')
    emby.calls.clear()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_viewer(CH, a['end_id'], "'admin'")
    ok.append(report("refused", r.get('ok') is False and 'paused' in (r.get('error') or '')))
    ok.append(report("nothing sent to the media server", not emby.calls))

    print("\nTest 3: the paused viewer is ended; the channel keeps playing")
    b = by_device(vs, 'Roku Express')
    emby.calls.clear()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("that session told to stop", ('POST', '/Sessions/B/Playing/Stop') in emby.calls))
    ok.append(report("its encoding ended", any(c[0] == 'DELETE' and c[1].startswith('/Videos/ActiveEncodings')
                                              and 'DEV-B' in c[1] and 'PS-B' in c[1] for c in emby.calls)))
    ok.append(report("the other session left alone", not any('/Sessions/A/' in c[1] or 'DEV-A' in c[1]
                                                            for c in emby.calls)))
    ok.append(report("its own live stream closed", any(c[1].startswith('/LiveStreams/Close') and 'LS2' in c[1]
                                                      for c in emby.calls)))
    ok.append(report("the proxy stream still runs", any(s.channel_name == CH for s in p.active_streams.values())))
    ok.append(report("the account still held", held(p) == 1 and CH in p.channel_serves))
    ok.append(report("channel not marked ended", CH not in p.ended_channels))

    print("\nTest 4: while Emby still lists it paused, the viewer shows as ended")
    await poll(p, emby)
    vs = viewers(p)
    ok.append(report("marked ended", by_device(vs, 'Roku Express').get('ended') is True))
    ok.append(report("the other is not", not by_device(vs, 'Bedroom').get('ended')))

    print("\nTest 5: a resume clears the mark")
    emby.sessions[1] = sess('B', 'DEV-B', False, 'nan', 'Roku Express', live='LS2')
    await poll(p, emby)
    ok.append(report("not ended once playing", not by_device(viewers(p), 'Roku Express').get('ended')))
    ok.append(report("forgotten", not p.ended_viewers))

    print("\nTest 6: a gone session clears the mark")
    emby.sessions[1] = sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2')
    await poll(p, emby)
    b = by_device(viewers(p), 'Roku Express')
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    emby.sessions = emby.sessions[:1]
    await poll(p, emby)
    ok.append(report("forgotten when the session goes", not p.ended_viewers))

    print("\nTest 7: a shared media server live stream is not closed")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('A', 'DEV-A', False, 'nan', 'Bedroom', live='LS1'),
                     sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS1')]
    await poll(p, emby)
    b = by_device(viewers(p), 'Roku Express')
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("live stream left open (Bedroom uses it)", not any(c[1].startswith('/LiveStreams/Close')
                                                                         for c in emby.calls)))

    print("\nTest 8: unknown viewer, wrong channel, media server failing")
    r = await p.end_paused_viewer(CH, 'nope', "'admin'")
    ok.append(report("unknown viewer refused", r.get('ok') is False and r.get('error')))
    r = await p.end_paused_viewer('OTHER', b['end_id'], "'admin'")
    ok.append(report("wrong channel refused", r.get('ok') is False))
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('A', 'DEV-A', False, 'nan', 'Bedroom'), sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2')]
    await poll(p, emby)
    b = by_device(viewers(p), 'Roku Express')
    emby.fail = True
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    ok.append(report("media server failing: refused with a reason, not marked ended",
                     r.get('ok') is False and 'media server' in (r.get('error') or '') and not p.ended_viewers))

    print("\nTest 9: the route is admin only, and viewers never see end ids")
    ok.append(report("route registered", "'/api/streams/end-viewer'" in open(m.__file__, encoding='utf-8').read()))
    ok.append(report("viewers may not POST it",
                     ('POST', '/api/streams/end-viewer') not in m.M3UHLSRedirectProxy.VIEWER_ALLOWED))
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('B', 'DEV-B', True, 'nan', 'Roku Express')]
    await poll(p, emby)
    vj = await status_json(p, admin=False)
    aj = await status_json(p, admin=True)
    ok.append(report("viewer status has no end id", 'end_id' not in json.dumps(vj)))
    ok.append(report("admin status has the end id", 'end_id' in json.dumps(aj)))


class StopRefused(FakeEmbySession):
    """Lists sessions, refuses every stop."""
    def _call(self, method, url):
        path = url.split('/emby', 1)[1] if '/emby' in url else url
        self.e.calls.append((method, path))
        if method == 'GET':
            return JResp(200, self.e.sessions)
        return JResp(401, None)


async def review_fix_checks(ok):
    print("\nTest 15: a viewer who pressed play since the last poll is not stopped")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('A', 'DEV-A', False, 'nan', 'Bedroom'), sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2')]
    await poll(p, emby)
    b = by_device(viewers(p), 'Roku Express')
    emby.sessions[1] = sess('B', 'DEV-B', False, 'nan', 'Roku Express', live='LS2')   # resumed, no poll yet
    emby.calls.clear()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    ok.append(report("refused", r.get('ok') is False and 'watching' in (r.get('error') or '')))
    ok.append(report("only the session list was read", emby.calls and all(c[0] == 'GET' for c in emby.calls)))
    ok.append(report("not marked ended", not p.ended_viewers))

    print("\nTest 16: the media server refusing the stop is not shown as ended")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('A', 'DEV-A', False, 'nan', 'Bedroom'), sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2')]
    await poll(p, emby)
    b = by_device(viewers(p), 'Roku Express')
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: StopRefused(emby)):
        r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    ok.append(report("refused with a reason", r.get('ok') is False and r.get('error')))
    ok.append(report("not marked ended", not p.ended_viewers))
    key = p.emby_api_key; p.emby_api_key = ''
    r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    p.emby_api_key = key
    ok.append(report("no media server key: refused, not ended", r.get('ok') is False and not p.ended_viewers))

    print("\nTest 17: no play session id: the stop goes to that one device")
    p = await tuned(); emby = FakeEmby()
    nop = sess('B', 'DEV-B', True, 'nan', 'Roku Express', live='LS2'); nop['PlaySessionId'] = ''
    emby.sessions = [sess('A', 'DEV-A', False, 'nan', 'Bedroom'), nop]
    await poll(p, emby)
    b = by_device(viewers(p), 'Roku Express')
    emby.calls.clear()
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby)):
        r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("stop sent", ('POST', '/Sessions/B/Playing/Stop') in emby.calls))
    ok.append(report("encoding ended on the paused device only (Round 22)", any(c[0] == 'DELETE' and 'DeviceId=DEV-B' in str(c[1]) for c in emby.calls) and not any('DEV-A' in str(c) for c in emby.calls)))

    print("\nTest 18: the end id is keyed, not a plain hash of the device or address")
    key = 'emby:10.0.0.7:' + CH
    eid = p._viewer_end_id(key)
    ok.append(report("not the plain hash", eid != m.hashlib.sha256(('viewer:' + key).encode()).hexdigest()[:16]
                     and eid != m.hashlib.sha256(key.encode()).hexdigest()[:16]))
    ok.append(report("stable within a run", eid == p._viewer_end_id(key)))
    q = await tuned()
    ok.append(report("differs between installs or restarts", q._viewer_end_id(key) != eid))


async def paused_method_checks(ok):
    print("\nTest 10: a paused viewer keeps its last known way of playing")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('B', 'DEV-B', False, 'nan', 'Roku Express',
                          ti={'IsVideoDirect': True, 'IsAudioDirect': True, 'Bitrate': 4000000})]
    await poll(p, emby)
    v = viewers(p)[0]
    ok.append(report("while playing: both passed through", v['video_direct'] and v['audio_direct']))
    emby.sessions = [sess('B', 'DEV-B', True, 'nan', 'Roku Express')]     # paused, no TranscodingInfo
    await poll(p, emby)
    v = viewers(p)[0]
    ok.append(report("paused: still both passed through", v['video_direct'] is True and v['audio_direct'] is True))
    ok.append(report("paused: bitrate kept", v.get('bitrate') == 4000000))

    print("\nTest 11: paused with nothing known: the way of playing is unknown, not 'converts'")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('B', 'DEV-B', True, 'nan', 'Roku Express')]
    await poll(p, emby)
    v = viewers(p)[0]
    ok.append(report("marked unknown", v.get('play_unknown') is True))

    print("\nTest 12: playing with no conversion details keeps today's reading")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('B', 'DEV-B', False, 'nan', 'Roku Express')]
    await poll(p, emby)
    v = viewers(p)[0]
    ok.append(report("not unknown", not v.get('play_unknown')))
    ok.append(report("reads as converting", v['video_direct'] is False))

    print("\nTest 13: a remembered reading is dropped when the session goes")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [sess('B', 'DEV-B', False, 'nan', 'Roku Express', ti={'IsVideoDirect': True, 'IsAudioDirect': True})]
    await poll(p, emby)
    emby.sessions = []
    await poll(p, emby)
    ok.append(report("forgotten", not p._play_info))


def fn_body(name):
    i = HTML.find(f'function {name}(')
    j = HTML.find('\n        }\n', i)
    return HTML[i:j] if i >= 0 else ''


def dashboard_checks(ok):
    print("\nTest 14: dashboard")
    row = fn_body('viewerRow')
    ok.append(report("viewer row offers End on a paused viewer", 'data-end-viewer' in row and 'v.is_paused' in row))
    ok.append(report("only for admins", 'isAdmin()' in row))
    ok.append(report("ended viewer says so", 'ended' in row and 'connection times out' in row))
    ok.append(report("unknown way of playing shows no method chip",
                     'play_unknown' in row and 'play_unknown' in fn_body('viewerNote')))
    ok.append(report("click handler posts to the route", "'/api/streams/end-viewer'" in HTML
                     and 'data-end-viewer' in HTML and 'endViewer(' in HTML))
    ok.append(report("confirm says the channel keeps playing", 'keeps playing' in fn_body('endViewer')))
    ok.append(report("Guide explains it", re.search(r'<strong>End<\/strong>[^<]*paused', HTML) is not None
                     or 'End on a paused viewer' in HTML or 'paused viewer' in HTML[HTML.find('<strong>End now.</strong>'):][:900]))


def small_button_checks(ok):
    print("\nTest 19: actions in a line of text use the small button that matches it")
    rule = re.search(r'\.btn\.xs \{([^}]*)\}', HTML)
    body = rule.group(1) if rule else ''
    ok.append(report("a .btn.xs size exists", bool(rule)))
    ok.append(report("24px tall, 12px type, weight like the chips beside it",
                     'height: 24px' in body and 'font-size: 12px' in body and 'font-weight: 600' in body))
    for label, pat in (('End on a viewer', 'data-end-viewer'), ('End now', 'data-end="'),
                       ('What this means', 'data-guide="problems"'), ('Check now', 'data-act="acct-check"')):
        m = re.search(r'<button class="([^"]*)"[^>]*' + re.escape(pat), HTML)
        ok.append(report(f"{label} uses btn xs", bool(m) and 'xs' in m.group(1).split()))
    phone = HTML[HTML.find('Thumb-sized targets'):][:2500]
    ok.append(report("on a phone it keeps a 44px touch area around a smaller button",
                     '.btn.xs::after' in phone and 'inset: -8px' in phone))


async def main():
    ok = []
    await end_viewer_checks(ok)
    await review_fix_checks(ok)
    await paused_method_checks(ok)
    dashboard_checks(ok)
    small_button_checks(ok)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
