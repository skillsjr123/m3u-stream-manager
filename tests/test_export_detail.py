"""
The troubleshooting export after its first real use (2026-12-13 23:34, NBC 4
on a Roku). The pull was private but could not show a freeze: the Emby part
kept only errors and start/stop, the ffmpeg log lost every progress line near
the mark, "System.Net" was treated as a host name and Emby's version as an IP.

Covers:
  1. playback_timeline: request gaps, position jumps, idle, minute rows, and
     nothing private from the raw request lines
  2. ffmpeg: progress kept around the mark, frozen frames reported, midnight
  3. redaction: versions in JSON, .NET namespaces, real host names still hidden
  4. emby_extract: "has gone idle" kept, repeated error reports collapsed
  5. playback_timeline: players on direct play, whose requests carry no session id
"""
import os, sys
from datetime import datetime
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))

ZW, ZJ = '‌', '‍'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


def mark(v):
    return f'{ZW}{ZJ * 2}{v}{ZW}'


SID = 'BC80F21BF1E9'
DEV = "55' Living Room Roku"
PUBIP = '203.0.113.77'.replace('203.0.113', '98.51.7')   # a public address
HOST = 'tv.example-family.xyz'


def emby_lines():
    out = []
    t0 = datetime(2026, 12, 13, 23, 30, 0)

    def ts(sec):
        return (t0.replace(second=0) + __import__('datetime').timedelta(seconds=sec)).strftime('%Y-%m-%d %H:%M:%S.000')
    pos = 11_000_000
    for sec in range(0, 300, 10):
        p = pos + sec * 1000 if sec < 150 else 10_000 + (sec - 150) * 1000
        out.append(f"{ts(sec)} Debug SessionManager: Playback progress (TimeUpdate) reported by app Roku SG 4.1.80 "
                   f"on {DEV} playing NBC 4 METRO. Position: {p} ms. PlaySessionId: {SID}-0. IsPaused: False")
    seg = 100
    for sec in range(0, 300, 3):
        if 60 <= sec < 90:                         # a 30s freeze
            continue
        out.append(f"{ts(sec)} Info DynamicHlsService-0HN:0001: http/1.1 GET http://{mark(HOST)}:8096/emby/videos/"
                   f"{mark('26893629')}/hls/BC80F-0/BC80F-0_{seg}.ts Source Ip: {mark(PUBIP)}, Host={mark(HOST)}")
        out.append(f"{ts(sec)} Info DynamicHlsService-0HN:0001: http/1.1 Response 200 to {mark(PUBIP)}. Time: 3ms.")
        seg += 1
    for sec in range(0, 300, 2):
        out.append(f"{ts(sec)} Info DynamicHlsService-0HN:0002: http/1.1 GET http://{mark(HOST)}:8096/emby/videos/"
                   f"{mark('26893629')}/live.m3u8?DeviceId={mark('abc123def456')}&PlaySessionId={SID}-0"
                   f"&api_key={mark('0123456789abcdef0123456789abcdef')} Source Ip: {mark(PUBIP)}")
    out.append(f"{ts(299)} Info SessionManager: PlaySession {SID}-0 has gone idle while playing")
    out.sort(key=lambda l: l[:23])
    return out


def main():
    ok = []
    center = datetime(2026, 12, 13, 23, 31, 0)

    print("\nTest 1: playback timeline")
    red = m.Redactor()
    red.add_word('device', DEV)
    lines = emby_lines()
    tl, summary = m.emby_timeline(lines, center, {'NBC 4 METRO'}, red)
    text = '\n'.join(tl + summary)
    ok.append(report("session named by channel and pseudonymous device",
                     f'Play session {SID}: NBC 4 METRO on device-1 (Roku SG 4.1.80)' in text))
    ok.append(report("the 30s gap in video requests is found",
                     'no video requested for 33s' in text or 'no video requested for 30s' in text))
    ok.append(report("and reaches the summary", any('no video requested' in s for s in summary)))
    ok.append(report("position jump reported", 'position jumped from' in text))
    ok.append(report("idle reported", 'marked the session idle' in text))
    ok.append(report("minute rows present", '    23:31  video' in text))
    # Roku bursts: 17s pauses are normal and must not be reported.
    t17 = []
    seg = 500
    base = datetime(2026, 12, 13, 22, 0, 0)
    from datetime import timedelta as _td
    for k in range(40):
        t17.append(f"{(base + _td(seconds=17 * k)):%Y-%m-%d %H:%M:%S}.000 Info DynamicHlsService-0HN:1: http/1.1 GET "
                   f"http://10.0.0.5:8096/emby/videos/1/hls/BC80F-0/BC80F-0_{seg + k}.ts")
    tl17, s17 = m.emby_timeline(t17, base, set(), m.Redactor())
    ok.append(report("17s gaps between bursts are not reported", 'no video requested' not in '\n'.join(tl17) and not s17))
    leaked = [v for v in (DEV, PUBIP, HOST, '26893629', 'abc123def456', '0123456789abcdef', ZW, ZJ) if v in text]
    ok.append(report(f"nothing private from the request lines ({leaked or 'none'})", not leaked))
    ok.append(report("verify() is clean on every line",
                     all(not any(red.verify(l)) for l in tl + summary)))

    print("\nTest 2: ffmpeg progress around the mark")
    ff = ['2026-12-13 23:20:00.000', 'Input #0, hls, from ...']
    t = datetime(2026, 12, 13, 23, 20, 0)
    frame = 0
    from datetime import timedelta
    for k in range(0, 40 * 60 * 2):                # every 0.5s for 40 minutes
        now = t + timedelta(seconds=k / 2)
        if not (now.minute == 31 and now.second < 40):
            frame += 15
        ff.append(f"{now:%H:%M:%S}.{(k % 2) * 500:03d} frame={frame} fps= 30 time=00:00:00.00 speed=1x")
    ff.append('[q] command received. Exiting.')
    out = m.ffmpeg_extract('\n'.join(ff), m.Redactor(), center=center)
    body = '\n'.join(out)
    zone = [l for l in out if l[:2] == '23' and 'frame=' in l]
    ok.append(report(f"one line per 10s near the mark (kept {len(zone)}, about 120 expected)", 110 <= len(zone) <= 130))
    ok.append(report("a single header for that stretch", body.count('one progress line every 10s') == 1))
    ok.append(report("the frozen frame is reported",
                     'did not move from 23:30:59 to 23:31:39 (40s)' in body))
    ok.append(report("first and last lines kept, the rest counted",
                     'progress lines omitted' in body and out[-1].startswith('[q]')))
    mid = ['2026-12-13 23:59:50.000'] + [f"{h}.000 frame={i} fps=30" for i, h in enumerate(
        ['23:59:55', '00:00:05', '00:00:15', '00:00:25'])]
    out2 = m.ffmpeg_extract('\n'.join(mid), m.Redactor(), center=datetime(2026, 12, 14, 0, 0, 10))
    ok.append(report("progress after midnight is placed on the next day",
                     any(l.startswith('00:00:15') for l in out2)))

    print("\nTest 3: redaction")
    r = m.Redactor()
    j = r.text('{\n "Version": "4.11.0.24",\n "Other": "8.8.4.4"\n}')
    ok.append(report("a version in JSON is kept", '"4.11.0.24"' in j))
    ok.append(report("a public IP in JSON is still replaced", '8.8.4.4' not in j))
    st = r.text('at System.Net.Http.HttpConnectionPool.ConnectAsync and Microsoft.Extensions.Hosting.Host')
    ok.append(report(".NET namespaces kept", 'System.Net.Http.HttpConnectionPool' in st
                     and 'Microsoft.Extensions' in st))
    ok.append(report("and not withheld", not any(r.verify(st))))
    h = r.text('connected to media.someone.net and systemd.example.com')
    ok.append(report("real host names still replaced", 'someone.net' not in h and 'example.com' not in h))

    print("\nTest 4: Emby lines kept")
    err = ['2026-12-13 23:59:42.939 Error HttpClient: Error getting response from http://10.0.0.5:8082/a',
           '    *** Error Report ***', '    System.Net.Http.HttpRequestException: Connection refused',
           '2026-12-13 23:59:43.943 Error HttpClient: Error getting response from http://10.0.0.5:8082/a',
           '    *** Error Report ***', '    System.Net.Http.HttpRequestException: Connection refused',
           f'2026-12-13 23:59:44.000 Info SessionManager: PlaySession {SID}-0 has gone idle while playing']
    kept, _ = m.emby_extract(err, '2026-12-13 23:00:00', '2026-12-14 00:00:00', set(), m.Redactor())
    joined = '\n'.join(kept)
    ok.append(report("first error report kept in full", joined.count('Connection refused') == 1))
    ok.append(report("the repeat points back to it", '(same error report as at 23:59:42)' in joined))
    ok.append(report("'has gone idle' kept", 'has gone idle' in joined))

    print("\nTest 5: a player on direct play, whose requests carry no session id")
    from datetime import timedelta as td
    A, B, C = 'AAAA00000001', 'BBBB00000002', 'CCCC00000003'
    H1, H2 = '977172ebc8d845cda2448820e42ad532', '2bfb54e38c27469ebd64e0e9210a03e4'
    IP2 = PUBIP.replace('.77', '.78')
    b0 = datetime(2026, 12, 29, 22, 0, 0)

    def at(sec):
        return (b0 + td(seconds=sec)).strftime('%Y-%m-%d %H:%M:%S.000')

    def said(sec, sid, dev, title, kind='progress (TimeUpdate)', pos=None):
        return (f"{at(sec)} Info SessionManager: Playback {kind} reported by app AndroidTv 2.5.03a on {dev} playing "
                f"{title}. Position: {(sec if pos is None else pos) * 1000} ms. PlaySessionId: {sid}-0. IsPaused: False")

    def asks(sec, h, ip, what, ua='Emby/2.5.03a (Linux;Android 11)'):
        return (f"{at(sec)} Info LiveStreamService-0HN:0001: http/1.1 GET http://{mark(HOST)}:8096/emby/LiveTv/"
                f"LiveStreamFiles/{h}/hls/{what}?api_key={mark('0123456789abcdef0123456789abcdef')} Source Ip: "
                f"{mark(ip)}, Connection=keep-alive, Host={mark(HOST)}, User-Agent={ua}, Accept-Encoding=identity")

    def viewer(sid, dev, title, h, ip, start, end, hole=None, piece=0):
        out = [said(start, sid, dev, title, 'start', 0), asks(start, h, ip, 'master.m3u8')]
        for sec in range(start + 1, end, 3):
            if hole and hole[0] < sec < hole[1]:
                continue
            if hole and hole[1] <= sec < hole[1] + 3:        # ran dry: loads the stream again and repeats a piece
                out.append(asks(sec, h, ip, 'master.m3u8'))
                piece -= 1
            out += [asks(sec, h, ip, 'live.m3u8'), asks(sec, h, ip, f'{piece}.ts')]
            out.append(f"{at(sec)} Info LiveStreamService-0HN:0001: http/1.1 Response 200 to {mark(ip)}. Time: 4ms. "
                       f"GET http://{mark(HOST)}:8096/emby/LiveTv/LiveStreamFiles/{h}/hls/{piece}.ts?x=1 Headers: a")
            piece += 1
        out += [said(sec, sid, dev, title) for sec in range(start + 10, end, 10)]
        return out + [said(end, sid, dev, title, 'stopped')]

    def block(tl, sid):
        text = '\n'.join(tl)
        return text[text.index(f'Play session {sid}'):].split('\n\n')[0] if f'Play session {sid}' in text else ''

    chans = {'FOX 2', 'CBS 5'}
    red5 = m.Redactor()
    red5.add_word('device', DEV)
    lines = sorted(viewer(A, DEV, 'FOX 2', H1, PUBIP, 0, 300, hole=(100, 137))
                   + viewer(B, 'Den TV', 'CBS 5', H2, IP2, 20, 200), key=lambda l: l[:23])
    tl, summary = m.emby_timeline(lines, b0, chans, red5)
    a5, b5 = block(tl, A), block(tl, B)
    ok.append(report("its video requests are counted", '88 video requests' in a5 and ', 0 playlist requests' not in a5))
    ok.append(report("and no longer called impossible to follow", a5 and 'not in a form' not in '\n'.join(tl)))
    ok.append(report("its long wait is found", 'no video requested for 39s' in a5 or 'no video requested for 38s' in a5
                     or 'no video requested for 37s' in a5))
    ok.append(report("with the piece that played twice", 'played twice' in a5))
    ok.append(report("and reaches the summary, once", sum('no video requested' in s for s in summary) == 1))
    ok.append(report("the other viewer keeps its own requests",
                     '60 video requests' in b5 and 'no video requested' not in b5))
    ok.append(report("minute rows carry the pieces", '22:01  video  ' in a5 and '22:01  video   0' not in a5))
    text = '\n'.join(tl + summary)
    leaked = [v for v in (DEV, PUBIP, IP2, HOST, H1, H2, '0123456789abcdef', ZW, ZJ) if v in text]
    ok.append(report(f"nothing private from these request lines ({leaked or 'none'})", not leaked))

    # The same person stops and opens the same channel again while Emby still has it open.
    again = sorted(viewer(A, DEV, 'FOX 2', H1, PUBIP, 0, 60) + viewer(C, DEV, 'FOX 2', H1, PUBIP, 120, 180, piece=40),
                   key=lambda l: l[:23])
    tl, summary = m.emby_timeline(again, b0, chans, red5)
    ok.append(report("a channel opened twice is two sessions, not one with a hole in it",
                     '20 video requests' in block(tl, A) and '20 video requests' in block(tl, C) and not summary))

    # Two televisions in one home on the same channel cannot be told apart by address.
    two = sorted(viewer(A, DEV, 'FOX 2', H1, PUBIP, 0, 180) + viewer(C, 'Den TV', 'FOX 2', H1, PUBIP, 30, 180, piece=10),
                 key=lambda l: l[:23])
    tl, summary = m.emby_timeline(two, b0, chans, red5)
    ok.append(report("two players at one address on one channel: said, not guessed",
                     'counted together' in block(tl, A) and 'counted together' in block(tl, C)))

    # The export's window opened after the player had started: no start line, no master playlist.
    late = [l for l in sorted(viewer(A, DEV, 'FOX 2', H1, PUBIP, 0, 300, hole=(100, 137)), key=lambda l: l[:23])
            if l[:19] >= at(60)[:19]]
    tl, summary = m.emby_timeline(late, b0, chans, red5)
    ok.append(report("a session already running when the window opens is still followed",
                     'not in a form' not in block(tl, A) and 'no video requested' in block(tl, A)))

    print(f"\n{sum(ok)}/{len(ok)} passed")
    return 0 if all(ok) else 1


sys.exit(main())
