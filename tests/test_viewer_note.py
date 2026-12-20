"""
The sentence under each viewer says what the media server really converts.

Dec 16, 2026: a Roku was shown "the media server converts the audio" while
Emby itself said video Direct Play, audio Direct Play, only the container
converted (MPEGTS to HLS). Emby reports PlayMethod Transcode for that
repackaging, and the sentence looked only at the video flag.

This pulls viewerNote and the helpers it uses out of dashboard.html and runs
them in Node with each combination Emby can report.

Run from this folder:  python test_viewer_note.py
"""
import json, os, re, shutil, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
PAGE = os.environ.get('DASH_UNDER_TEST', os.path.join(HERE, 'dashboard.html'))


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


def take(src, start_pat):
    """The source of one top-level statement that starts with start_pat and ends at its matching brace."""
    m = re.search(start_pat, src)
    if not m:
        raise SystemExit(f"not found in the page: {start_pat}")
    i = src.index('{', m.end() - 1)
    depth = 0
    for j in range(i, len(src)):
        c = src[j]
        if c == '{':
            depth += 1
        elif c == '}':
            depth -= 1
            if depth == 0:
                end = j + 1
                if src[end:end + 1] == ';':
                    end += 1
                return src[m.start():end]
    raise SystemExit(f"unbalanced: {start_pat}")


def main():
    node = shutil.which('node')
    if not node:
        print("  [SKIP] node is not on PATH")
        sys.exit(0)
    src = open(PAGE, encoding='utf-8').read()
    code = '\n'.join([
        take(src, r'const TRANSCODE_REASONS = \{'),
        take(src, r'function transcodeReason\(r\) \{'),
        take(src, r'function capFirst\(text\) \{'),
        take(src, r'function viewerNote\(v\) \{'),
    ])
    cases = {
        'remux': {'play_method': 'Transcode', 'video_direct': True, 'audio_direct': True,
                  'transcode_reasons': ['ContainerNotSupported'], 'remote': True},
        'audio': {'play_method': 'Transcode', 'video_direct': True, 'audio_direct': False,
                  'transcode_reasons': ['AudioCodecNotSupported']},
        'video': {'play_method': 'Transcode', 'video_direct': False, 'audio_direct': True,
                  'transcode_reasons': ['VideoCodecNotSupported'], 'bitrate': 8000000},
        'both': {'play_method': 'Transcode', 'video_direct': False, 'audio_direct': False,
                 'transcode_reasons': [], 'bitrate': 4000000},
        'direct': {'play_method': 'DirectStream', 'video_direct': True, 'audio_direct': True, 'remote': False},
    }
    js = code + f"\nconst C = {json.dumps(cases)};\nconst out = {{}};\nfor (const k in C) out[k] = viewerNote(C[k]);\nconsole.log(JSON.stringify(out));"
    r = subprocess.run([node, '-e', js], capture_output=True, text=True, timeout=30)
    if r.returncode:
        print(r.stderr)
        sys.exit(1)
    out = json.loads(r.stdout)
    for k, v in out.items():
        print(f"    {k}: {v}")
    ok = []
    print("\nTest 1: what the sentence says is converted")
    ok.append(report("container only: says repackaged, blames neither audio nor video",
                     'repackag' in out['remux'].lower() and 'converts the audio' not in out['remux']
                     and 'converts the video' not in out['remux'] and 'Container not supported' in out['remux']))
    ok.append(report("audio only: says the audio is converted", 'converts the audio' in out['audio']
                     and 'converts the video' not in out['audio']))
    ok.append(report("video only: says the video is converted and the sound is not",
                     'converts the video' in out['video'] and 'converts the audio' not in out['video']
                     and '8.0 Mbps' in out['video']))
    ok.append(report("both: says video and audio are converted",
                     'video and audio' in out['both'] and '4.0 Mbps' in out['both']))
    ok.append(report("direct stream at home: no sentence", out['direct'] == ''))
    print(f"\n{sum(ok)}/{len(ok)} passed")
    sys.exit(0 if all(ok) else 1)


if __name__ == '__main__':
    main()
