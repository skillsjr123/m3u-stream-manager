"""
Who is watching what: media server sessions on the Now playing cards.
A fake media server reports sessions; /status must list them under each
stream, keyed by device so two TVs behind one router stay apart, and the
troubleshooting export must never carry their names.
Run from this folder:  python test_viewers.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, io, json, os, sys, zipfile
from datetime import datetime, timedelta
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from aiohttp import web
from test_serve import make_proxy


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
        return self._b

NAMES = ['BenJamin', 'Grandma', 'JimRRIS', 'Roku Streambar - YL00AE676522', 'Living Room TV', 'Bedroom Fire Stick',
         'Kitchen Tablet']


def sessions():
    def live(name):
        return {'Type': 'TvChannel', 'Name': name}
    return [
        {'UserName': 'BenJamin', 'DeviceName': 'Roku Streambar - YL00AE676522', 'DeviceId': 'dev-a',
         'Client': 'Roku SG', 'ApplicationVersion': '4.1.80', 'RemoteEndPoint': '1.2.3.4',
         'NowPlayingItem': live('FOX 2 METRO'), 'PlayState': {'IsPaused': False, 'PlayMethod': 'Transcode'},
         'TranscodingInfo': {'IsVideoDirect': False, 'IsAudioDirect': False, 'Bitrate': 2949309,
                             'TranscodeReasons': ['ContainerBitrateExceedsLimit']}},
        {'UserName': 'Grandma', 'DeviceName': 'Living Room TV', 'DeviceId': 'dev-b', 'Client': 'Roku SG',
         'RemoteEndPoint': '192.168.1.50', 'NowPlayingItem': live('FOX 2 METRO'),
         'PlayState': {'IsPaused': True, 'PlayMethod': 'DirectStream'}},
        {'UserName': 'JimRRIS', 'DeviceName': 'Bedroom Fire Stick', 'DeviceId': 'dev-c', 'Client': 'AndroidTv',
         'RemoteEndPoint': '192.168.1.50:51234', 'NowPlayingItem': live('FOX 2 METRO'),
         'PlayState': {'IsPaused': False, 'PlayMethod': 'Transcode'},
         'TranscodingInfo': {'IsVideoDirect': True, 'IsAudioDirect': False,
                             'TranscodeReasons': ['AudioCodecNotSupported']}},
        {'UserName': 'Someone', 'DeviceName': 'Den', 'DeviceId': 'dev-d', 'RemoteEndPoint': '192.168.1.60',
         'NowPlayingItem': {'Type': 'Movie', 'Name': 'A Library Movie'}, 'PlayState': {'PlayMethod': 'DirectPlay'}},
        {'UserName': 'Grandma', 'DeviceName': 'Kitchen Tablet', 'DeviceId': 'dev-e', 'Client': 'Emby for Android',
         'RemoteEndPoint': '[2606:4700::1111]:5555', 'NowPlayingItem': live('FOX 17 GRAND RAPIDS'),
         'PlayState': {'IsPaused': False, 'PlayMethod': 'DirectPlay'}},
        {'UserName': 'Idle', 'DeviceName': 'Nothing playing', 'DeviceId': 'dev-f', 'RemoteEndPoint': '10.0.0.9'},
    ]


async def start_fake_emby():
    app = web.Application()

    async def sess(request):
        return web.json_response(sessions())
    app.router.add_get('/emby/Sessions', sess)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    return runner, site._server.sockets[0].getsockname()[1]


async def main():
    ok = []
    m.FailoverTuning.cache_refresh_stagger = 0
    p = make_proxy()
    await p.refresh_channel_cache()
    runner, port = await start_fake_emby()
    p.emby_url = f'http://127.0.0.1:{port}'
    p.emby_api_key = 'testkey-viewers-123'
    try:
        stream = m.ActiveStream(channel_name='FOX 2 METRO', source=p.sources[1], client_ip='172.17.0.1')
        p.active_streams['172.17.0.1:FOX 2 METRO'] = stream
        await p.poll_emby_sessions()

        print("\nV1: sessions per channel")
        ok.append(report("every live TV session counted, library and idle ones not (4)",
                         len(p.emby_sessions) == 4))
        status = json.loads((await p.handle_status(None)).text)
        by = {s['channel']: s for s in status['streams']}
        fox2 = by['FOX 2 METRO']['viewers']
        ok.append(report("FOX 2 lists its 3 viewers, sorted by name",
                         [v['user_name'] for v in fox2] == ['BenJamin', 'Grandma', 'JimRRIS']))
        ok.append(report("two devices behind one address stay separate",
                         {v['device_name'] for v in fox2} >= {'Living Room TV', 'Bedroom Fire Stick'}))
        ben, gma, jim = fox2
        ok.append(report("away viewer: remote, transcoding, reason and bitrate",
                         ben['remote'] is True and ben['play_method'] == 'Transcode' and not ben['video_direct']
                         and ben['transcode_reasons'] == ['ContainerBitrateExceedsLimit']
                         and ben['bitrate'] == 2949309 and ben['client'] == 'Roku SG 4.1.80'))
        ok.append(report("home viewer: local, paused, direct stream",
                         gma['remote'] is False and gma['is_paused'] and gma['play_method'] == 'DirectStream'
                         and gma['video_direct'] and gma['audio_direct']))
        ok.append(report("address with a port still read as home; audio-only conversion",
                         jim['remote'] is False and jim['video_direct'] and not jim['audio_direct']))
        fox17 = by.get('FOX 17 GRAND RAPIDS')
        ok.append(report("channel not served here shows up as discovered, with its one viewer (IPv6, away)",
                         fox17 is not None and fox17['discovered'] and len(fox17['viewers']) == 1
                         and fox17['viewers'][0]['remote'] is True
                         and fox17['viewers'][0]['device_name'] == 'Kitchen Tablet'))
        ok.append(report("every viewer says which media server reported it",
                         all(v.get('server') == 'emby' for st in status['streams'] for v in st['viewers'])))
        ok.append(report("status lists each connected media server with its session count",
                         status.get('media_servers') == [{'kind': 'emby', 'label': 'Emby', 'sessions': 4}]))
        text = json.dumps(status['streams'][0]['viewers']) + json.dumps(by['FOX 2 METRO'])
        ok.append(report("viewer entries carry no addresses or device ids",
                         '1.2.3.4' not in text and '192.168.1.50' not in text and 'dev-a' not in text))

        print("\nV2: the troubleshooting export hides viewers")
        now = datetime.now()
        m.LOG_FILE = 'viewers_test.log'
        with open(m.LOG_FILE, 'w', encoding='utf-8') as f:
            f.write(f"{(now - timedelta(minutes=5)):%Y-%m-%d %H:%M:%S},000 - INFO - [DISCOVERED] 'FOX 17 GRAND RAPIDS' "
                    f"playing on Unknown Box 77 (Mystery Person) from 10.1.2.3\n")
            f.write(f"{(now - timedelta(minutes=4)):%Y-%m-%d %H:%M:%S},000 - INFO - [START] 'FOX 2 METRO' -> source 2 for 172.17.0.1\n")
        r = await p.handle_support_build(Req({'minutes': 30, 'emby': False}))
        res = json.loads(r.text)
        ok.append(report("export built without the media server logs", r.status == 200))
        d = await p.handle_support_download(Req(match_info={'id': res.get('id', '')}))
        zf = zipfile.ZipFile(io.BytesIO(d.body))
        blob = '\n'.join(zf.read(n).decode('utf-8') for n in zf.namelist())
        leaked = [n for n in NAMES + ['Unknown Box 77', 'Mystery Person', '1.2.3.4'] if n in blob]
        ok.append(report(f"no viewer names in the zip (found: {leaked})", not leaked))
        st = json.loads(next(zf.read(n) for n in zf.namelist() if n.endswith('status.json')))
        v0 = st['streams'][0]['viewers'] if st['streams'] else []
        ok.append(report("status.json keeps how each viewer plays, with labels for who",
                         any(v.get('play_method') == 'Transcode' for v in v0)
                         and all(str(v['user_name']).startswith('user-') for v in v0)))
        ok.append(report("discovered line keeps its shape with labels",
                         "playing on device-" in blob and "(user-" in blob))
    finally:
        await runner.cleanup()
        if os.path.exists('viewers_test.log'):
            os.remove('viewers_test.log')

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
