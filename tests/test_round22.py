"""
Round 22: the media server stop calls, against the session shape a real Emby sends.

A real Emby session list carries no PlaySessionId (top level or in PlayState) and no
LiveStreamId; the field names below were read from a running server on 2026-12-18.
Without a play session id the stop has to go to the device, or nothing is stopped.

Run from this folder:  python test_round22.py
"""
import asyncio, os, sys
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_round13 import CH, FakeEmbySession
from test_round19 import FakeEmby, tuned, poll, viewers, by_device, report


def real(sid, dev, paused, name, device):
    """One session as Emby 4 really lists it."""
    return {'Id': sid, 'DeviceId': dev, 'DeviceName': device, 'UserName': name, 'UserId': 'U' + sid,
            'Client': 'Roku SG', 'RemoteEndPoint': '203.0.113.10', 'Protocol': 'HTTP/1.1',
            'ServerId': 'S', 'InternalDeviceId': 7, 'ApplicationVersion': '4', 'AppIconUrl': '',
            'AdditionalUsers': [], 'PlayableMediaTypes': ['Video'], 'PlaylistIndex': 0, 'PlaylistLength': 1,
            'SupportedCommands': [], 'SupportsRemoteControl': False, 'LastActivityDate': '2026-12-18T00:00:00Z',
            'NowPlayingItem': {'Type': 'TvChannel', 'Name': CH, 'ChannelName': CH},
            'PlayState': {'IsPaused': paused, 'PlayMethod': 'Transcode', 'MediaSourceId': 'ms', 'CanSeek': False,
                          'IsMuted': False, 'PositionTicks': 0, 'RepeatMode': 'RepeatNone', 'PlaybackRate': 1}}


def deletes(emby):
    return [str(c[1]) for c in emby.calls if c[0] == 'DELETE' and str(c[1]).startswith('/Videos/ActiveEncodings')]


async def main():
    ok = []
    fake = lambda emby: patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeEmbySession(emby))

    print("\nTest 1: failover stop reaches a real session (no play session id)")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [real('A', 'DEV-A', False, 'nan', 'Roku')]
    with fake(emby):
        await p._kill_emby_transcode(CH, 'test')
    d = deletes(emby)
    ok.append(report("one stop sent", len(d) == 1))
    ok.append(report("it names the device", bool(d) and 'DeviceId=DEV-A' in d[0]))

    print("\nTest 2: failover stop leaves devices on other channels alone")
    p = await tuned(); emby = FakeEmby()
    other = real('B', 'DEV-B', False, 'sam', 'TV'); other['NowPlayingItem'] = {'Type': 'TvChannel', 'Name': 'OTHER', 'ChannelName': 'OTHER'}
    idle = real('C', 'DEV-C', False, 'pat', 'Phone'); del idle['NowPlayingItem']
    emby.sessions = [real('A', 'DEV-A', False, 'nan', 'Roku'), other, idle]
    with fake(emby):
        await p._kill_emby_transcode(CH, 'test')
    d = deletes(emby)
    ok.append(report("only the device on this channel", len(d) == 1 and 'DEV-A' in d[0]))

    print("\nTest 3: a play session id, when the server gives one, is passed on")
    p = await tuned(); emby = FakeEmby()
    s = real('A', 'DEV-A', False, 'nan', 'Roku'); s['PlaySessionId'] = 'PS-A'
    emby.sessions = [s]
    with fake(emby):
        await p._kill_emby_transcode(CH, 'test')
    d = deletes(emby)
    ok.append(report("id passed", len(d) == 1 and 'PlaySessionId=PS-A' in d[0]))

    print("\nTest 4: End channel ends the encoding on a real paused session")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [real('B', 'DEV-B', True, 'nan', 'Roku Express')]
    await poll(p, emby); emby.calls.clear()
    with fake(emby):
        r = await p.end_paused_channel(CH, "'admin'")
    d = deletes(emby)
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("stop sent", ('POST', '/Sessions/B/Playing/Stop') in emby.calls))
    ok.append(report("encoding ended on that device", len(d) == 1 and 'DeviceId=DEV-B' in d[0]))

    print("\nTest 5: End on one paused viewer ends that device's encoding and no other")
    p = await tuned(); emby = FakeEmby()
    emby.sessions = [real('A', 'DEV-A', False, 'nan', 'Bedroom'), real('B', 'DEV-B', True, 'nan', 'Roku Express')]
    await poll(p, emby)
    b = by_device(viewers(p), 'Roku Express'); emby.calls.clear()
    with fake(emby):
        r = await p.end_paused_viewer(CH, b['end_id'], "'admin'")
    d = deletes(emby)
    ok.append(report("ended", r.get('ok') is True))
    ok.append(report("encoding ended on the paused device", len(d) == 1 and 'DeviceId=DEV-B' in d[0]))
    ok.append(report("the watching device is untouched", not any('DEV-A' in str(c) for c in emby.calls)))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    sys.exit(0 if asyncio.run(main()) else 1)
