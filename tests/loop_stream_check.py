"""Play an outage video's endless stream with real ffmpeg, the way a media
server's ingest does, and report any timestamp or continuity complaint.

    python loop_stream_check.py <video folder> <seconds> [start_offset_seconds]

Prints CHECK lines and exits 0 when ffmpeg read the whole span cleanly.
"""
import asyncio
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import shutil
from aiohttp import web

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import m3u_stream_manager as m  # noqa: E402

# M3U_FFMPEG first (the release workflow sets it), then imageio_ffmpeg, then PATH.
FF = os.environ.get('M3U_FFMPEG')
if not FF:
    try:
        import imageio_ffmpeg
        FF = imageio_ffmpeg.get_ffmpeg_exe()
    except ImportError:
        FF = shutil.which('ffmpeg')


async def main():
    folder, secs = Path(sys.argv[1]), float(sys.argv[2])
    offset = float(sys.argv[3]) if len(sys.argv) > 3 else 0.0
    v = m.load_loop_video('x', folder, 'default', 1)
    v.anchor = time.monotonic() - offset
    if os.environ.get('NOSHIFT'):   # negative control: the clip simply restarting
        v.loop_ticks = 0
    app = web.Application()

    async def pl(_):
        return web.Response(text=v.playlist(lambda n: f'/seg/{n}.ts'),
                            content_type='application/vnd.apple.mpegurl')

    async def seg(r):
        return web.Response(body=v.segment(int(r.match_info['n'])), content_type='video/MP2T')
    app.router.add_get('/live.m3u8', pl)
    app.router.add_get('/seg/{n}.ts', seg)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 18491)
    await site.start()
    out = Path(os.environ.get('TEMP', '.')) / 'loopcheck.ts'
    proc = await asyncio.create_subprocess_exec(
        FF, '-hide_banner', '-nostdin', '-loglevel', 'level+warning', '-y',
        '-i', 'http://127.0.0.1:18491/live.m3u8', '-t', str(secs),
        '-map', '0', '-c', 'copy', '-f', 'mpegts', str(out),
        stderr=asyncio.subprocess.PIPE)
    _, err = await proc.communicate()
    await runner.cleanup()
    err = err.decode('utf-8', 'replace')
    print('CHECK ingest exit', proc.returncode)
    print('CHECK ingest warnings:', err.strip() or 'none')
    # Decode what was recorded: any timestamp problem shows up here too.
    r = subprocess.run([FF, '-hide_banner', '-nostdin', '-loglevel', 'level+warning',
                        '-stats', '-i', str(out), '-f', 'null', '-'], capture_output=True, text=True)
    m2 = re.findall(r'time=(\d+):(\d+):([\d.]+)', r.stderr)
    dur = None
    if m2:
        h, mi, s = m2[-1]
        dur = int(h) * 3600 + int(mi) * 60 + float(s)
    noise = [ln for ln in r.stderr.splitlines() if ln.startswith('[') and 'warning' in ln.lower()
             or 'error' in ln.lower()]
    print('CHECK decode exit', r.returncode, 'duration', dur)
    print('CHECK decode warnings:', '\n'.join(noise) or 'none')
    bad = (proc.returncode != 0 or r.returncode != 0 or noise or err.strip()
           or dur is None or dur < secs - 1)
    print('RESULT', 'FAIL' if bad else 'OK')
    sys.exit(1 if bad else 0)


asyncio.run(main())
