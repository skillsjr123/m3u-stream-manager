"""
Problem marks and the troubleshooting export.

Builds an export against a fake media server whose logs are full of planted
private values (marked and unmarked), then checks that none reach the zip
while the facts needed for troubleshooting survive.

Run from this folder:  python test_support.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, io, json, os, sys, zipfile
from datetime import datetime, timedelta
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from aiohttp import web
from test_serve import make_proxy

ZW2 = '‌‍‍'
ZW4 = '‌‍‍‍‍'
END = '‌'
API_KEY = 'SECRETKEY-7f3a9c1e5b'
SECRETS = ['BenJamin', 'YL00AE676522', 'my.secret-domain.example', '1.2.3.4', '103.176.90.18',
           'SkMKUEVQFgMVWVJQ', '83b6950219d64e16b987301f61e98b54', 'e7451744-d4c4-5cd0-abb0-958e7a937ba9',
           'Home Server', 'Grandma', 'Chrome Laptop', API_KEY, 'ACCT0002', 'ACCT0001', 'provider.example',
           '8.8.4.4', 'fake_src']


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


class Req:
    def __init__(self, body=None, headers=None, match_info=None):
        self._b = body
        self.headers = {'X-Requested-With': 'm3u-dashboard'} if headers is None else headers
        self.host = '127.0.0.1:8080'
        self.match_info = match_info or {}

    async def json(self):
        if isinstance(self._b, Exception):
            raise self._b
        return self._b


def ts(dt):
    return dt.strftime('%Y-%m-%d %H:%M:%S.') + f'{dt.microsecond // 1000:03d}'


def fake_emby_logs(now):
    w = now - timedelta(minutes=10)
    old = '\n'.join(f'{ts(now - timedelta(hours=5, minutes=-i))} Info SessionManager: OLDFILE line {i}'
                    for i in range(5))
    cur = [
        f'{ts(now - timedelta(hours=2))} Info SessionManager: Playback start reported by app X on OUTSIDE playing FOX 2 METRO. Position: 0 ms. PlaySessionId: 111111111111-0. IsPaused: False',
        f'{ts(w)} Info MediaInfoService-0HNQ:00000012: GetPostedPlaybackInfo request. IsPlayback: true, isInLocalNetwork: False',
        f'{ts(w)} Info MediaInfoService-0HNQ:00000012: User policy for BenJamin. EnablePlaybackRemuxing: True EnableVideoPlaybackTranscoding: True',
        f'{ts(w)} Info MediaInfoService-0HNQ:00000012: Bitrate exceeds DirectPlay limit: media bitrate: 3717888, max bitrate: 2949309',
        f'{ts(w)} Debug MediaInfoService-0HNQ:00000012: GetPostedPlaybackInfo request: ' + json.dumps({
            'Id': '26893638', 'UserId': '83b6950219d64e16b987301f61e98b54', 'MaxStreamingBitrate': 2949309,
            'EnableDirectPlay': True, 'AllowAudioStreamCopy': False,
            'DeviceProfile': {'Name': 'Roku SG', 'MaxStreamingBitrate': 110000000,
                              'DirectPlayProfiles': [{'Container': 'mp4', 'VideoCodec': 'h264', 'AudioCodec': 'aac', 'Type': 'Video'}]}}),
        f'{ts(w)} Info DynamicHlsService-0HNQ:0000023A: http/1.1 GET http://{ZW2}my.secret-domain.example{END}:8096/emby/videos/1/live.m3u8?api_key={API_KEY}. Source Ip: {ZW2}1.2.3.4{END}',
        f'{ts(w)} Debug SharedHttpPipelineSource: Opening SharedHttpPipelineSource Live stream from Http-http://{ZW2}103.176.90.18{END}/{ZW4}hls{END}/{ZW4}SkMKUEVQFgMVWVJQ==.m3u8{END}',
        f'{ts(w)} Info SessionManager: Playback start reported by app Roku SG 4.1.80 on Roku Streambar - YL00AE676522 playing FOX 2 METRO. Position: 0 ms. PlaySessionId: 473E826FC9A3-0. IsPaused: False',
        f'{ts(w)} Error HttpClient: Error GET http://{ZW2}103.176.90.18{END}/{ZW4}hls{END}/{ZW4}SkMKUEVQFgMVWVJQ==.m3u8{END}: 509 from {ZW2}8.8.4.4{END}',
        '    at Emby.Server.Implementations.HttpClientManager.SendAsync() for user BenJamin',
        f'{ts(w)} Info SessionManager: Playback stopped reported by app Emby Web 4.8 on Chrome Laptop playing Grandma Movie Night. Position: 9000 ms. PlaySessionId: 222222222222-0. IsPaused: False',
        f'{ts(w)} Info MediaSourceManager: Live stream opened: ' + json.dumps({
            'Path': f'http://{ZW2}my.secret-domain.example{END}/x', 'Container': 'mpegts', 'Name': 'Home Server',
            'MediaStreams': [{'Type': 'Audio', 'Codec': 'aac', 'Profile': 'HE-AAC', 'Channels': 2}]}),
    ]
    ffmpeg = '\n'.join(
        [ts(w), 'Emby Server version: 4.9.0.1', 'App: Roku SG 4.1.80', 'Roku Streambar - YL00AE676522',
         '>>>>>>  User policy for BenJamin',
         f'/bin/ffmpeg -i "http://127.0.0.1:8096/LiveTv/LiveStreamFiles/abcdef0123456789abcdef0123456789/stream.ts" -c:v h264_nvenc'] +
        [f'13:00:{i % 60:02d}.000 frame={i} fps= 30 q=35.0 size=N/A time=00:00:{i % 60:02d}.00 bitrate=N/A speed=1x'
         for i in range(5000)] +
        ['13:59:59.000 [hls @ 0x1] Error writing segment: Connection refused'])
    return {'embyserver-100.txt': old, 'embyserver.txt': '\n'.join(cur),
            'ffmpeg-transcode-473E826FC9A3-0__J1_1.txt': ffmpeg,
            'ffmpeg-transcode-AAAAAAAAAAAA-0__J1_1.txt': 'UNRELATED ffmpeg log'}


async def start_fake_emby(now, seen):
    logs = fake_emby_logs(now)

    def auth(request):
        seen.append(request.headers.get('X-Emby-Token'))
        if 'api_key' in request.query:
            seen.append('QUERYKEY')

    async def j(request):
        auth(request)
        path = request.path
        data = {
            '/System/Info': {'Version': '4.9.0.1', 'ServerName': 'Home Server',
                             'WanAddress': 'http://my.secret-domain.example:8096',
                             'Id': 'abcdef0123456789abcdef0123456789', 'OperatingSystemDisplayName': 'Linux'},
            '/Users': [{'Name': 'BenJamin', 'Id': '83b6950219d64e16b987301f61e98b54'}],
            '/Devices': {'Items': [{'Name': 'Roku Streambar - YL00AE676522', 'Id': '19',
                                    'ReportedDeviceId': 'e7451744-d4c4-5cd0-abb0-958e7a937ba9'},
                                   {'Name': 'Chrome Laptop', 'Id': '20'}]},
            '/Sessions': [{'Client': 'Roku SG', 'ApplicationVersion': '4.1.80',
                           'DeviceName': 'Roku Streambar - YL00AE676522', 'UserName': 'BenJamin',
                           'DeviceId': 'e7451744-d4c4-5cd0-abb0-958e7a937ba9',
                           'RemoteEndPoint': '1.2.3.4',
                           'NowPlayingItem': {'Name': 'FOX 2 METRO', 'Type': 'TvChannel'},
                           'PlayState': {'PlayMethod': 'Transcode', 'IsPaused': False},
                           'TranscodingInfo': {'VideoCodec': 'h264', 'IsAudioDirect': True,
                                               'TranscodeReasons': ['ContainerBitrateExceedsLimit']}}],
            '/System/Logs': [{'Name': n, 'DateModified': '2026-01-01T00:00:00Z', 'Size': len(t)}
                             for n, t in logs.items()],
        }[path]
        return web.json_response(data)

    async def logfile(request):
        auth(request)
        name = request.match_info['name']
        return web.Response(text=logs[name])

    app = web.Application()
    for path in ('/System/Info', '/Users', '/Devices', '/Sessions', '/System/Logs'):
        app.router.add_get(path, j)
    app.router.add_get('/System/Logs/{name}', logfile)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    return runner, port


async def main():
    ok = []
    m.FailoverTuning.cache_refresh_stagger = 0
    for f in ('problem_reports.json',):
        if os.path.exists(f):
            os.remove(f)
    p = make_proxy()
    await p.refresh_channel_cache()
    p.channel_list['FOX 2 METRO'] = {}       # Emby lines name this channel
    p.emby_api_key = API_KEY
    now = datetime.now()

    # Proxy log: a window with private values, and an old line outside it.
    m.LOG_FILE = 'support_test.log'
    with open(m.LOG_FILE, 'w', encoding='utf-8') as f:
        f.write(f"{(now - timedelta(hours=3)):%Y-%m-%d %H:%M:%S},000 - INFO - OUTSIDE-WINDOW line\n")
        f.write(f"{(now - timedelta(minutes=11)):%Y-%m-%d %H:%M:%S},000 - INFO - [START] 'FOX 2 METRO' -> source 2 for 172.17.0.1\n")
        f.write(f"{(now - timedelta(minutes=10)):%Y-%m-%d %H:%M:%S},000 - WARNING - [SERVE] 'FOX 2 METRO' "
                f"source 2 returned HTTP 407 (account refused) from http://ACCT0001.provider.example/live/ACCT0002/1234/96182.m3u8\n")
        f.write(f"{(now - timedelta(minutes=9)):%Y-%m-%d %H:%M:%S},000 - INFO - Emby call failed for {API_KEY} at 8.8.4.4\n")
        f.write("Traceback continuation line inside the window\n")
        f.write(f"{(now - timedelta(minutes=8)):%Y-%m-%d %H:%M:%S},000 - INFO - [AUDIO] 'MS NOW HD' labels its audio AAC Main but uses no Main-only feature\n")

    print("\nR1: problem marks")
    r = await p.handle_report_post(Req({'note': 'x'}, headers={}))
    ok.append(report("a mark from outside the dashboard is refused", r.status == 403))
    r = await p.handle_report_post(Req({'minutes_ago': 'soon'}))
    ok.append(report("a bad minutes_ago is refused", r.status == 400))
    r = await p.handle_report_post(Req({'minutes_ago': 10, 'note': 'FOX 2\nfroze   on the\tbedroom TV ' + 'x' * 400}))
    body = json.loads(r.text)
    note = body['report']['note']
    ok.append(report(f"note cleaned and capped ({len(note)} chars)", r.status == 200 and '\n' not in note
                     and note.startswith('FOX 2 froze on the bedroom TV') and len(note) == 200))
    mark_time = body['report']['time']
    ok.append(report("mark is 10 minutes back", abs((datetime.fromisoformat(mark_time).replace(tzinfo=None) - (now - timedelta(minutes=10)))
                                                     .total_seconds()) < 5))
    ok.append(report("mark saved to problem_reports.json",
                     json.load(open('problem_reports.json'))[-1]['time'][:19] == mark_time[:19]))   # saved with its UTC offset since the DST fix
    listed = json.loads((await p.handle_reports_get(Req())).text)
    ok.append(report("mark listed, newest first", listed['reports'][0]['time'] == mark_time and listed['emby']))

    print("\nE1: export with media server logs")
    seen = []
    runner, port = await start_fake_emby(now, seen)
    p.emby_url = f'http://127.0.0.1:{port}'
    try:
        r = await p.handle_support_build(Req({'center': mark_time, 'minutes': 30, 'emby': True}, headers={}))
        ok.append(report("building from outside the dashboard is refused", r.status == 403))
        r = await p.handle_support_build(Req({'center': mark_time, 'minutes': 30, 'emby': True}))
        res = json.loads(r.text)
        ok.append(report(f"export built (status {r.status}) {res.get('error', '')}", r.status == 200))
        names = [f['name'] for f in res.get('files', [])]
        print('     files:', names)
        ok.append(report("summary, proxy log, settings, status and media server files present",
                         {'SUMMARY.txt', 'proxy_log.txt', 'settings.txt', 'status.json', 'emby/server_log.txt',
                          'emby/sessions.json', 'emby/server.json'} <= set(names)))
        ok.append(report("ffmpeg log of the session in the window included, unrelated one not",
                         'emby/ffmpeg_transcode_473E826FC9A3.txt' in names
                         and not any('AAAAAAAAAAAA' in n for n in names)))
        ok.append(report("api key sent as a header, never in a URL",
                         seen and all(s == API_KEY for s in seen) and 'QUERYKEY' not in seen))

        d = await p.handle_support_download(Req(match_info={'id': res['id']}))
        zf = zipfile.ZipFile(io.BytesIO(d.body))
        everything = {n: zf.read(n).decode('utf-8') for n in zf.namelist()}
        blob = '\n'.join(everything.values())
        ok.append(report(f"zip downloads with {len(everything)} files under one folder",
                         d.status == 200 and len({n.split('/')[0] for n in everything}) == 1))
        leaked = [s for s in SECRETS if s in blob]
        ok.append(report(f"no planted private value in the zip {leaked}", not leaked))
        ok.append(report("no invisible markers left", not any(c in blob for c in '‌‍')))
        ok.append(report("short numeric password removed as a word, timestamps intact",
                         '/1234/' not in blob and '<account-' in blob and f"{now:%Y-%m-%d}" in blob))
        get = lambda suffix: next(v for k, v in everything.items() if k.endswith(suffix))
        el, summary, sessions = get('emby/server_log.txt'), get('SUMMARY.txt'), get('emby/sessions.json')
        for fact in ('Bitrate exceeds DirectPlay limit', 'isInLocalNetwork: False', 'FOX 2 METRO',
                     'AllowAudioStreamCopy":false', 'HE-AAC', '509'):
            ok.append(report(f"media server log keeps: {fact}", fact in el))
        ok.append(report("library title replaced, channel names kept",
                         '<library item>' in el and 'Grandma' not in el))
        ok.append(report("users and devices pseudonymised consistently",
                         'User policy for user-1' in el and 'on device-1 playing FOX 2 METRO' in el
                         and '"device": "device-1"' in sessions and '"user": "user-1"' in sessions))
        ok.append(report("HTTP request lines and segment fetches left out",
                         'live.m3u8' not in el and 'Opening SharedHttpPipelineSource' not in el))
        ok.append(report("lines outside the window and the old log file left out",
                         'OUTSIDE' not in blob and 'OLDFILE' not in blob and 'OUTSIDE-WINDOW' not in blob))
        ok.append(report("stack trace of a kept error kept", 'HttpClientManager.SendAsync' in el))
        ok.append(report("session shows remote viewer and transcode reason",
                         '"network": "remote"' in sessions and 'ContainerBitrateExceedsLimit' in sessions))
        ff = get('ffmpeg_transcode_473E826FC9A3.txt')
        ok.append(report(f"ffmpeg progress thinned ({len(ff.splitlines())} lines), error and version kept",
                         len(ff.splitlines()) < 40 and 'Error writing segment' in ff
                         and 'Emby Server version: 4.9.0.1' in ff and 'progress lines omitted' in ff))
        pl = get('proxy_log.txt')
        ok.append(report("proxy log window kept with continuation line",
                         "[START] 'FOX 2 METRO'" in pl and 'Traceback continuation' in pl))
        for fact in ('Problems marked in the window', 'FOX 2 froze on the bedroom TV', 'Emby 4.9.0.1',
                     'start   FOX 2 METRO on device-1 (Roku SG 4.1.80)', '407 account refused x1',
                     'Audio label fixed on: MS NOW HD', 'bitrate over the direct-play limit',
                     'Around      the problem marked'):
            ok.append(report(f"summary says: {fact}", fact in summary))
        st = get('settings.txt')
        ok.append(report("settings list secrets as set, never their value",
                         'emby.api_key = set' in st and API_KEY not in st))

        print("\nE2: a private value surviving redaction stops the export")
        real = m.Redactor.text
        real_known, m.Redactor.known = m.Redactor.known, lambda self, s: s
        m.Redactor.text = lambda self, s: s
        try:
            before = len(p._exports)
            r = await p.handle_support_build(Req({'center': mark_time, 'minutes': 30, 'emby': True}))
            msg = json.loads(r.text).get('error', '')
            ok.append(report(f"export refused: {msg[:90]}", r.status == 422 and 'Nothing was exported' in msg))
            ok.append(report("message names the kind, not the value", API_KEY not in msg and 'BenJamin' not in msg))
            ok.append(report("nothing stored for download", len(p._exports) == before))
        finally:
            m.Redactor.text, m.Redactor.known = real, real_known
    finally:
        await runner.cleanup()

    print("\nE3: media server unreachable")
    p.emby_url = 'http://127.0.0.1:9'
    r = await p.handle_support_build(Req({'minutes': 30, 'emby': True}))
    res = json.loads(r.text)
    ok.append(report("export still built from the proxy side", r.status == 200
                     and not any(f['name'].startswith('emby/') for f in res['files'])))
    ok.append(report("note says the media server logs could not be read",
                     any('could not be read' in n for n in res['notes'])))

    print("\nE4: one export at a time, expired ids")
    p._export_busy = True
    r = await p.handle_support_build(Req({'minutes': 30}))
    ok.append(report("second build while one runs is refused", r.status == 409))
    p._export_busy = False
    r = await p.handle_support_download(Req(match_info={'id': 'nope'}))
    ok.append(report("unknown export id is a 404", r.status == 404))

    print("\nW1: the redactor on its own")
    red = m.Redactor()
    red.add_secret('1234', '<pass>')
    red.add_word('user', 'Dad')
    out = red.text('2026-12-13 12:34:56 pass /live/u/1234/9.m3u8 at 1234 and 51234; Dad on Dadeland')
    ok.append(report("short secret only as a whole word", '51234' in out and '12:34:56' in out
                     and '<pass>' in out and ' 1234 ' not in out))
    ok.append(report("short name replaced as a word, not inside other words",
                     'user-1 on Dadeland' in out))
    p.sources[0].name = 'Main'
    p.sources[1].name = 'Grandmas account'
    red2 = m.Redactor()
    p._register_secrets(red2)
    out = red2.text("[AUDIO] 'X' labels its audio AAC Main; Grandmas account refused")
    ok.append(report("short account display name not registered, long one replaced",
                     'AAC Main' in out and 'Grandmas account' not in out))
    out = red.text('Emby Server version: 4.11.0.24 and by app Roku SG 4.1.80.2 from 8.8.8.8')
    ok.append(report("version numbers kept, public IP replaced",
                     '4.11.0.24' in out and '4.1.80.2' in out and '8.8.8.8' not in out))

    os.remove(m.LOG_FILE)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
