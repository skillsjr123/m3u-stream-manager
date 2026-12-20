"""
Make the aac/ fixtures for test_audio_fix.py and test_smooth.py from nothing.

    python make_aac_fixtures.py [folder]      (default: aac, beside this file)

lc.ts is a short synthetic test pattern with a tone: H.264 video and AAC-LC
audio in 96 ADTS frames, encoded by ffmpeg. main.ts is the same bytes with the
two profile bits of every ADTS header set to Main, the way a mislabelling
provider sends it. The relabeler must turn main.ts back into lc.ts exactly.

ffmpeg comes from M3U_FFMPEG, then imageio_ffmpeg, then PATH. Leaves an
existing folder alone, so a local copy of real segments is kept.
"""
import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.argv = sys.argv[:2]
import m3u_stream_manager as m  # noqa: E402

FRAMES = 96


def ffmpeg():
    ff = os.environ.get('M3U_FFMPEG')
    if ff:
        return ff
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except ImportError:
        return shutil.which('ffmpeg')


def encode(ff, lc: Path, frames: int):
    subprocess.run([ff, '-hide_banner', '-nostdin', '-loglevel', 'error', '-y',
                    '-f', 'lavfi', '-i', 'testsrc2=size=320x180:rate=30',
                    '-f', 'lavfi', '-i', 'sine=frequency=440:sample_rate=48000',
                    '-map', '0:v', '-map', '1:a', '-t', '2.2',
                    '-c:v', 'libx264', '-preset', 'veryfast', '-g', '30', '-pix_fmt', 'yuv420p',
                    '-c:a', 'aac', '-profile:a', 'aac_low', '-b:a', '96k', '-ac', '2',
                    '-frames:a', str(frames), '-f', 'mpegts', str(lc)], check=True)


def make(folder: Path):
    if (folder / 'main.ts').exists() and (folder / 'lc.ts').exists():
        print(f'{folder}: already there, left alone')
        return
    ff = ffmpeg()
    if not ff:
        sys.exit('No ffmpeg: set M3U_FFMPEG or put ffmpeg on PATH')
    folder.mkdir(parents=True, exist_ok=True)
    lc = folder / 'lc.ts'
    # Some ffmpeg builds add a frame when the encoder flushes, so ask for fewer
    # until the file holds exactly FRAMES.
    for ask in range(FRAMES, FRAMES - 4, -1):
        encode(ff, lc, ask)
        if m.AdtsRelabel.scan(lc.read_bytes())[0]['lc'] == FRAMES:
            break
    data = lc.read_bytes()
    # Set every ADTS profile field to Main (00), at the bytes the relabeler reads.
    out = bytearray(data)
    for pid in m.AdtsRelabel._audio_pids(data):
        for pes, where in m.AdtsRelabel._pes(data, pid):
            i = 0
            while i + 7 <= len(pes):
                if pes[i] != 0xFF or (pes[i + 1] & 0xF0) != 0xF0:
                    i += 1
                    continue
                flen = ((pes[i + 3] & 3) << 11) | (pes[i + 4] << 3) | (pes[i + 5] >> 5)
                if flen < 7:
                    i += 1
                    continue
                for es0, o, n in where:
                    if es0 <= i + 2 < es0 + n:
                        pos = o + (i + 2 - es0)
                        out[pos] &= 0x3F
                        break
                i += flen
    (folder / 'main.ts').write_bytes(bytes(out))
    rep, back = m.AdtsRelabel.scan(bytes(out), relabel=True)
    ok = rep['main'] == FRAMES and m.AdtsRelabel.safe(rep) and back == data
    print(f'{folder}: {rep}, relabels back to lc.ts: {ok}')
    if not ok:
        sys.exit('The fixtures do not round-trip; see the report above')


if __name__ == '__main__':
    make(Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / 'aac')
