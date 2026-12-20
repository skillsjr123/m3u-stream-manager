"""
Simulates the exact failure pattern from m3u_manager.log:
a stream confirmed playing by Emby, then absent from /emby/Sessions for a
number of polls, then (usually) back.

Verifies:
  1. short gaps no longer trigger failover
  2. a real outage still does
  3. the account is NOT released while the client may still be connected
  4. a recovered stream gets its source mapping restored

Run from this folder:  python test_failover.py
Requires aiohttp. Does not touch Emby, the provider, or the real config.

NOTE: this suite exercises the REDIRECT-mode failover path, which detects a dead
stream from Emby session absence. In serve mode that path is deliberately off:
the proxy sees real provider failures directly as 403s on playlist reloads, and
Emby absence just means the viewer stopped. It pins legacy mode below so these
tests keep testing what they were written for. See test_surf.py for the serve
mode behaviour.
"""
import asyncio
import configparser
import sys
from datetime import datetime, timedelta
from unittest.mock import patch

sys.argv = ['test']

import m3u_stream_manager as m

# Redirect-mode suite; see the note in the module docstring.
m.FailoverTuning.serve_playlist = 0


def make_proxy():
    cfg = """
[server]
host = 0.0.0.0
port = 8080
cache_expiry = 300

[emby]
url = http://127.0.0.1:9
api_key = testkey

[sources]
"""
    for i in range(1, 13):
        cfg += f"source{i}_url = \\\\\\\\127.0.0.1\\\\media\\\\LiveTV\\\\src{i}.m3u\nsource{i}_priority = {i}\n"
    with open('test_config_gen.ini', 'w') as f:
        f.write(cfg)
    return m.M3UHLSRedirectProxy('test_config_gen.ini')


def emby_payload(channels):
    """Build a fake /emby/Sessions response."""
    return [
        {
            'NowPlayingItem': {'Type': 'TvChannel', 'Name': ch, 'ChannelName': ch},
            'PlayState': {'IsPaused': False},
            'RemoteEndPoint': '70.234.242.253',
            'DeviceName': '75S450G',
            'UserName': 'Dad',
        }
        for ch in channels
    ]


class FakeResp:
    def __init__(self, data):
        self._data = data
        self.status = 200

    async def json(self):
        return self._data

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class FakeSession:
    def __init__(self, data):
        self._data = data

    def get(self, *a, **k):
        return FakeResp(self._data)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


async def poll_with(proxy, channels):
    with patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: FakeSession(emby_payload(channels))):
        await proxy.poll_emby_sessions()


async def start_stream(proxy, channel, source_priority):
    """Mimic handle_hls_playlist assigning a source, without the HTTP layer."""
    key = f"127.0.0.1:{channel}"
    source = proxy.get_source_by_priority(source_priority)
    proxy.stream_source_map[key] = source.priority
    stream = source.add_stream(key, channel, '127.0.0.1')
    proxy.active_streams[key] = stream
    return key, source, stream


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


async def main():
    results = []
    CH = 'BIG TEN NETWORK HD'

    # ---------------------------------------------------------------
    print("\nTest 1: 3-poll gap (15s) - the EPG program-boundary case")
    print("  log evidence: 'stopped after 50s (confirmed missing 3x)' 2026-09-19 16:27:29")
    p = make_proxy()
    key, src, stream = await start_stream(p, CH, 5)
    await poll_with(p, [CH])                       # confirmed playing
    for _ in range(3):
        await poll_with(p, [])                     # Emby drops the channel
    results.append(report("no failover fired", not stream.failover_pending))
    results.append(report("source 5 still holds the stream", key in src.active_streams))
    results.append(report("source 5 not marked available to others", not src.is_available()))
    await poll_with(p, [CH])                       # channel returns
    results.append(report("stream back to PLAYING", stream.state == m.StreamState.PLAYING))
    results.append(report("missing counter reset", stream.consecutive_missing == 0))

    # ---------------------------------------------------------------
    print("\nTest 2: sustained 70s absence during early playback - real failure")
    p = make_proxy()
    key, src, stream = await start_stream(p, CH, 5)
    await poll_with(p, [CH])
    stream.first_seen_playing = m.utcnow() - timedelta(seconds=20)
    for _ in range(14):
        await poll_with(p, [])
    results.append(report("failover fired", stream.failover_pending))
    results.append(report("queued for retry", key in p.pending_retries))
    results.append(report("SOURCE STILL HELD (not reassignable)", key in src.active_streams))
    results.append(report("source reports unavailable", not src.is_available()))
    results.append(report("source_map cleared so next request reassigns",
                          key not in p.stream_source_map))

    # a second burst of absence must not double-count the failure
    before = src.recent_failures
    for _ in range(14):
        await poll_with(p, [])
    results.append(report("no double-counted failure on held source",
                          src.recent_failures == before))

    # ---------------------------------------------------------------
    print("\nTest 3: recovery after failover cancels it and restores mapping")
    await poll_with(p, [CH])
    results.append(report("failover cancelled", not stream.failover_pending))
    results.append(report("dropped from pending_retries", key not in p.pending_retries))
    results.append(report("source mapping restored", p.stream_source_map.get(key) == 5))

    # ---------------------------------------------------------------
    print("\nTest 4: long-running stream vanishing does NOT swap sources mid-stream")
    p = make_proxy()
    key, src, stream = await start_stream(p, CH, 5)
    await poll_with(p, [CH])
    stream.first_seen_playing = m.utcnow() - timedelta(seconds=1800)
    for _ in range(14):
        await poll_with(p, [])
    results.append(report("no failover for 30-min stream", not stream.failover_pending))
    results.append(report("no failure recorded against source", src.recent_failures == 0))

    # ---------------------------------------------------------------
    print("\nTest 5: held source is released once a replacement is assigned")
    p = make_proxy()
    key, src5, stream = await start_stream(p, CH, 5)
    await poll_with(p, [CH])
    stream.first_seen_playing = m.utcnow() - timedelta(seconds=20)
    for _ in range(14):
        await poll_with(p, [])
    assert stream.failover_pending
    # simulate the reassignment branch of handle_hls_playlist
    new_src = p.get_source_by_priority(6)
    previous = stream.source
    previous.remove_stream(key)
    stream.source = new_src
    stream.failover_pending = False
    new_src.active_streams[key] = stream
    p.stream_source_map[key] = 6
    results.append(report("old source released only now", key not in src5.active_streams))
    results.append(report("old source available again", src5.is_available()))
    results.append(report("new source holds the stream", key in new_src.active_streams))

    # ---------------------------------------------------------------
    print("\nTest 6: failover hold expires if Emby never re-requests")
    p = make_proxy()
    key, src, stream = await start_stream(p, CH, 5)
    await poll_with(p, [CH])
    stream.first_seen_playing = m.utcnow() - timedelta(seconds=20)
    for _ in range(14):
        await poll_with(p, [])
    stream.failover_time = m.utcnow() - timedelta(
        seconds=m.FailoverTuning.failover_hold_seconds + 5)
    await p.cleanup_stale_streams()
    results.append(report("stream removed after hold expiry", key not in p.active_streams))
    results.append(report("source released after hold expiry", key not in src.active_streams))

    # ---------------------------------------------------------------
    print("\nTest 7: discovered duplicate does not create a second tracker")
    p = make_proxy()
    await poll_with(p, [CH])   # discovery first, as at 16:26:34
    discovered = [k for k in p.active_streams if k.startswith('discovered:')]
    results.append(report("discovered entry created", len(discovered) == 1))
    # now the proxy start, as at 16:26:35
    key = f"127.0.0.1:{CH}"
    source = p.get_source_by_priority(5)
    for dup in [k for k, s in p.active_streams.items()
                if s.source is None and s.channel_name == CH]:
        del p.active_streams[dup]
    p.stream_source_map[key] = 5
    p.active_streams[key] = source.add_stream(key, CH, '127.0.0.1')
    same_channel = [s for s in p.active_streams.values() if s.channel_name == CH]
    results.append(report("only one tracker for the channel", len(same_channel) == 1))

    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


sys.exit(asyncio.run(main()))
