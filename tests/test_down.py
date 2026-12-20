"""
Replays the 2026-09-23 22:30 Comedy Central freeze, where a viewer sat at 33%
for 80 seconds. The serving account was REFUSED, but the proxy kept handing
ffmpeg the last good playlist. Its segment URLs belonged to that same refused
account, so ffmpeg reloaded happily, got no data, and the picture froze until
the buffer drained.

A refused account means dead segments, so the last good playlist is poison.
What replaces it depends on who is asking: an ingest already running is ended
with #EXT-X-ENDLIST so ffmpeg finishes in seconds (a placeholder redirect is
useless to it - STARZ ENCORE SUSPENSE stalled 213s on one), and a fresh tune-in
is redirected to the "CHANNEL CURRENTLY UNAVAILABLE" clip. Enough failures in a
row mark the channel down, and the retest loop restores it on its own.

Covers:
  1. a refusal ENDS a running ingest instead of freezing it
  1b. a fresh tune-in gets the placeholder message
  2. a HANG still serves the stale playlist (those segments may be fine)
  3. repeated failures mark the channel down
  4. a down channel answers instantly, with no provider traffic
  4b. a fresh tune-in on a down channel gets the message
  5. it self-heals: the retest restores it, even with a viewer on it
  6. retests are batched, rotate through the list, and stop during a backoff
  7. the health check rotates accounts instead of always using source 1
  8. ending an ingest does not leave a gap that looks like starvation
  9. ending an ingest also kills Emby's transcode for that viewer
 10. the zombie killer leaves channels alone when Emby shows a viewer

Run from this folder:  python test_down.py
Requires aiohttp. Does not touch Emby or the provider.
"""
import asyncio, base64, sys, os
from datetime import datetime, timedelta
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy, FakeProvider, FakeSession
import test_serve


def make_proxy():
    # Every account refusing at once is Round 18's burst (Reconnecting card on a first
    # tune-in, test_round18.py). These tests are about a channel that is dead everywhere.
    p = test_serve.make_proxy()
    p.loop_videos.pop(m.CARD_VIDEO, None)
    return p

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


class Prov(FakeProvider):
    """dead = refuses (403). hanging = accepts and never answers."""
    def __init__(self):
        super().__init__()
        self.hanging = set()
        self.health_accounts = []      # accounts used by health checks


class Sess(FakeSession):
    def get(self, url, **kw):
        acct = self.p.account_of(url)
        if acct in self.p.hanging:
            class Ctx:
                async def __aenter__(s):
                    await asyncio.sleep(m.FailoverTuning.playlist_timeout)
                    raise asyncio.TimeoutError()
                async def __aexit__(s, *a): return False
            return Ctx()
        return super().get(url, **kw)


def patched(prov):
    return patch.object(m.aiohttp, 'ClientSession', lambda *a, **k: Sess(prov))


async def request(p, prov):
    try:
        with patched(prov):
            r = await p.handle_hls_playlist(R())
            return r, is_outage_video(r)
    except m.web.HTTPFound as e:
        return e, True                 # redirected to the placeholder (older builds)


def is_outage_video(r):
    """The outage video: a live playlist of /placeholder/ segments (it used to
    be a redirect to a fixed clip)."""
    return '/placeholder/' in (getattr(r, 'text', None) or '')


async def tuned(prov):
    p = make_proxy()
    await request(p, prov)
    serve = p.channel_serves[CH]
    st = p.active_streams[serve.stream_key]
    st.confirm_from_emby(is_paused=False)
    serve.last_rotation = None
    return p, serve, st


def fresh_state():
    """down_channels.json persists by design; start each run from nothing."""
    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')


async def main():
    ok = []
    fresh_state()
    real_timeout = m.FailoverTuning.playlist_timeout
    m.FailoverTuning.playlist_timeout = 1
    # These tests predate the refusal hold (v26), which keeps a playing stream
    # alive through refusals for 45 s; test_hold.py covers the hold. Here it is
    # off, as if the hold had already run out.
    real_hold = m.FailoverTuning.refusal_hold_seconds
    m.FailoverTuning.refusal_hold_seconds = 0

    print("\nTest 1: refused mid-stream -> ENDLIST, so ffmpeg exits instead of freezing")
    prov = Prov()
    p, serve, st = await tuned(prov)
    for a in ACCTS:
        prov.dead.add(a)                       # every account refuses
    r, placeholder = await request(p, prov)
    ok.append(report("first failing reload gets one more playlist, not an ENDLIST",
                     not placeholder and '#EXT-X-ENDLIST' not in r.text))
    serve.last_rotation = None
    r, placeholder = await request(p, prov)
    ok.append(report("not a placeholder redirect (useless to a live ingest)",
                     not placeholder))
    ok.append(report("the next one ends it so ffmpeg finishes",
                     r.status == 200 and '#EXT-X-ENDLIST' in r.text))
    ok.append(report("the failure was recorded as a refusal", serve.last_failure_refused))

    print("\nTest 1b: a FRESH tune-in gets the placeholder message")
    prov1 = Prov()
    for a in ACCTS:
        prov1.dead.add(a)
    p1 = make_proxy()
    r, placeholder = await request(p1, prov1)   # nothing ever served for this channel
    ok.append(report("placeholder redirect for a brand new ingest", placeholder))
    ok.append(report("and it is the channel_down video",
                     placeholder and ('/placeholder/channel_down/' in getattr(r, 'text', '')
                                      or 'channel_down.m3u8' in getattr(r, 'location', ''))))

    print("\nTest 2: a hang still serves the stale playlist")
    prov = Prov()
    p, serve, st = await tuned(prov)
    for a in ACCTS:
        prov.hanging.add(a)                    # nothing answers at all
    serve.edge_url = None
    r, placeholder = await request(p, prov)
    ok.append(report("stale playlist served, ffmpeg stays alive",
                     not placeholder and r.status == 200 and r.text.startswith('#EXTM3U')))

    print("\nTest 3: repeated placeholders mark the channel down")
    prov = Prov()
    p, serve, st = await tuned(prov)
    for a in ACCTS:
        prov.dead.add(a)
    for _ in range(m.FailoverTuning.serve_down_after):
        serve.last_rotation = None
        # Each attempt is a separate tune-in. (One that stays on the outage
        # video is retested in the background instead: test_outage_video.)
        p.loop_viewers.clear()
        await request(p, prov)
    ok.append(report(f"marked down after {m.FailoverTuning.serve_down_after} placeholders",
                     p.is_channel_down(CH)))

    print("\nTest 4: a down channel answers immediately, with no provider traffic")
    prov.resolve_calls = 0
    r, placeholder = await request(p, prov)
    ended = (not placeholder) and '#EXT-X-ENDLIST' in getattr(r, 'text', '')
    ok.append(report("answered at once, either the message or an ENDLIST",
                     placeholder or ended))
    ok.append(report(f"no portal requests made (got {prov.resolve_calls})",
                     prov.resolve_calls == 0))

    print("\nTest 4b: down channel, fresh viewer -> the message")
    p4 = make_proxy()
    p4.mark_channel_down(CH)
    prov4 = Prov()
    r, placeholder = await request(p4, prov4)
    ok.append(report("fresh tune-in on a down channel gets the placeholder", placeholder))

    print("\nTest 5: it self-heals once the provider recovers")
    prov.dead.clear()                          # provider is back
    p.portal_backoff_until = None              # ...and the backoff has expired
    with patched(prov):
        await p.retest_down_channels()
    ok.append(report("retest restored the channel", not p.is_channel_down(CH)))
    r, placeholder = await request(p, prov)
    ok.append(report("and it plays again without anyone touching it",
                     not placeholder and r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report(f"retest cadence is {m.FailoverTuning.down_retest_seconds}s",
                     m.FailoverTuning.down_retest_seconds == 10))

    print("\nTest 6: retests are batched and stand down during a backoff")
    fresh_state()
    p2 = make_proxy()
    for ch in ['A HD', 'B HD', 'C HD', 'D HD', 'E HD']:
        p2.mark_channel_down(ch)
    prov2 = Prov()
    # Count actual health checks, not portal requests: these invented channel
    # names are not in the cache, so a check returns before it reaches the wire.
    checked = []
    real_check = p2.test_channel_health
    async def counting(ch):
        checked.append(ch)
        return await real_check(ch)
    p2.test_channel_health = counting
    with patched(prov2):
        await p2.retest_down_channels()
    ok.append(report(f"exactly {m.FailoverTuning.down_retest_batch} tested per pass "
                     f"(got {len(checked)})",
                     len(checked) == m.FailoverTuning.down_retest_batch))
    first_pass = list(checked)
    checked.clear()
    with patched(prov2):
        await p2.retest_down_channels()
    ok.append(report(f"next pass moves on to different channels "
                     f"({first_pass} then {checked})",
                     not set(first_pass) & set(checked)))
    checked.clear()
    p2.portal_backoff_until = m.utcnow() + timedelta(seconds=30)
    with patched(prov2):
        await p2.retest_down_channels()
    ok.append(report("no retests at all during a backoff", len(checked) == 0))

    print("\nTest 7: the health check rotates accounts")
    p3 = make_proxy()
    prov3 = Prov()
    used = set()
    with patched(prov3):
        for _ in range(4):
            await p3.test_channel_health(CH)
            used.add(p3.health_check_index)
    ok.append(report(f"used {len(used)} different accounts, not just source 1",
                     len(used) > 1))

    print("\nTest 8: the restart gap after an ENDLIST is not mistaken for starvation")
    prov8 = Prov()
    p8, serve8, st8 = await tuned(prov8)
    for a in ACCTS:
        prov8.dead.add(a)                      # everything refuses, as on 2026-09-24
    await request(p8, prov8)                   # grace reload
    serve8.last_rotation = None
    r, placeholder = await request(p8, prov8)  # -> ENDLIST, ingest ends
    ok.append(report("ingest ended", not placeholder and '#EXT-X-ENDLIST' in r.text))
    ok.append(report("serve state cleared so the dead time is not a 'gap'",
                     CH not in p8.channel_serves))
    prov8.dead.clear()                         # provider fine again
    p8.portal_backoff_until = None             # minutes have passed; backoff long gone
    # Emby restarts the ingest minutes later, with the viewer still sitting there.
    r, placeholder = await request(p8, prov8)
    serve8 = p8.channel_serves[CH]
    ok.append(report("restart plays",
                     not placeholder and r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report("and no bogus STARVE rotation on its first request",
                     serve8.rotations == 0))

    print("\nTest 9: ending an ingest also kills Emby's transcode")
    prov9 = Prov()
    p9, serve9, st9 = await tuned(prov9)
    # Stand in for Emby: one client watching this channel, one on another.
    killed = []
    sessions = [{'Id': 'sess-1', 'DeviceId': 'roku-device', 'PlaySessionId': 'ps-1',
                 'DeviceName': "Avery's Roku",
                 'NowPlayingItem': {'Name': CH, 'Type': 'TvChannel'}},
                {'Id': 'sess-2', 'DeviceId': 'grandma-device', 'PlaySessionId': 'ps-2',
                 'DeviceName': "Grandma's Bedroom",
                 'NowPlayingItem': {'Name': 'MSNBC HD', 'Type': 'TvChannel'}}]

    class EmbyResp:
        status = 204
        def __init__(self, payload=None): self._p = payload
        async def json(self): return self._p

    class EmbySession:
        def __init__(self, *a, **k): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        def get(self, url, **kw):
            class C:
                async def __aenter__(s):
                    r = EmbyResp(sessions); r.status = 200; return r
                async def __aexit__(s, *a): return False
            return C()
        def delete(self, url, **kw):
            killed.append(url)
            class C:
                async def __aenter__(s): return EmbyResp()
                async def __aexit__(s, *a): return False
            return C()

    with patch.object(m.aiohttp, 'ClientSession', EmbySession):
        await p9._kill_emby_transcode(CH, 'test')
    ok.append(report(f"one kill, for the device on this channel (got {len(killed)})",
                     len(killed) == 1 and 'roku-device' in killed[0]))
    ok.append(report("used the ActiveEncodings endpoint that actually works",
                     killed and '/Videos/ActiveEncodings' in killed[0]))
    ok.append(report("carried the PlaySessionId too",
                     killed and 'PlaySessionId=ps-1' in killed[0]))
    ok.append(report("left the other channel's client alone",
                     not any('grandma-device' in u for u in killed)))

    killed.clear()
    m.FailoverTuning.kill_emby_transcode = 0
    with patch.object(m.aiohttp, 'ClientSession', EmbySession):
        await p9._kill_emby_transcode(CH, 'test')
    ok.append(report("does nothing when switched off in config", killed == []))
    m.FailoverTuning.kill_emby_transcode = 1

    print("\nTest 10: a watched channel is never treated as an orphan")
    # Grandma sits on MSNBC while other people tune in and out of the same
    # channel. They share one stream key, so their short tune-ins produce
    # cleanups on her long one; the proxy used to read the resurrection as an
    # orphan and ENDLIST her stream, which restarted it, which looped every
    # 3-4 minutes (2026-09-28).
    prov10 = Prov()
    p10, serve10, st10 = await tuned(prov10)
    p10.emby_channels_seen[CH] = m.utcnow()        # Emby: someone IS watching
    p10.recent_cleanups[CH] = (m.utcnow(), m.FailoverTuning.zombie_endlist_after)
    p10.active_streams.clear()                         # her stream was just cleaned up
    r, placeholder = await request(p10, prov10)
    ok.append(report("no ENDLIST for a channel with a viewer",
                     not placeholder and '#EXT-X-ENDLIST' not in r.text))
    ok.append(report("served a real playlist instead",
                     r.status == 200 and r.text.startswith('#EXTM3U')))
    ok.append(report("and it got a source assigned",
                     p10.channel_serves[CH].source is not None))

    print("\nTest 10b: a genuine orphan is still ended")
    prov10b = Prov()
    p10b, serve10b, st10b = await tuned(prov10b)
    p10b.emby_channels_seen.clear()                    # Emby: nobody watching
    p10b.recent_cleanups[CH] = (m.utcnow(), m.FailoverTuning.zombie_endlist_after)
    p10b.active_streams.clear()
    r, placeholder = await request(p10b, prov10b)
    ok.append(report("ENDLIST for a true orphan",
                     not placeholder and '#EXT-X-ENDLIST' in r.text))

    print("\nTest 10c: a stale viewer sighting does not protect an orphan")
    prov10c = Prov()
    p10c, serve10c, st10c = await tuned(prov10c)
    p10c.emby_channels_seen[CH] = m.utcnow() - timedelta(minutes=5)
    p10c.recent_cleanups[CH] = (m.utcnow(), m.FailoverTuning.zombie_endlist_after)
    p10c.active_streams.clear()
    r, placeholder = await request(p10c, prov10c)
    ok.append(report("ENDLIST when the last sighting is long past",
                     not placeholder and '#EXT-X-ENDLIST' in r.text))

    m.FailoverTuning.playlist_timeout = real_timeout
    m.FailoverTuning.refusal_hold_seconds = real_hold
    fresh_state()
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1

sys.exit(asyncio.run(main()))
