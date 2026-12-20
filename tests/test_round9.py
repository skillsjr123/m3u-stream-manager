"""
Round 9: the last deferred minors (server side).
- A log excerpt names the file its lines came from, even when the lines after
  the moment end exactly at the end of a file.
- A traceback too long to show whole before a moment still shows the line
  that owns it, a note of how many lines were left out, and its last lines.
Run from this folder:  python test_round9.py
"""
import os, sys, tempfile, importlib
from tempclean import remove_at_exit
from datetime import datetime

m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='r9test'))
P = m.M3UHLSRedirectProxy
results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


def at(s):
    return datetime(2026, 12, 15, 10, 0, s).timestamp()


def file_end_checks():
    old, new = os.path.join(TMP, 'm3u_manager.log.1'), os.path.join(TMP, 'm3u_manager.log')
    # n=10: 5 lines before, 5 at or after. The old file ends exactly 5 lines after 10:00:10.
    open(old, 'w').write(''.join(f'2026-12-15 10:00:{s:02d},000 - INFO - old {s}\n' for s in range(0, 15)))
    open(new, 'w').write(''.join(f'2026-12-15 10:00:{s:02d},000 - INFO - new {s}\n' for s in range(15, 30)))
    now = datetime(2026, 12, 15, 10, 1).timestamp()
    os.utime(old, (now, now))
    got = P._read_log_around([old, new], at(10), 10)
    report(f"every line came from the old file ({got['lines'][-1][-6:]})",
           all(' old ' in l for l in got['lines']))
    report(f"so the excerpt names the old file, not the next one ({got['file']})",
           got['file'] == 'm3u_manager.log.1' and got['size'] == os.path.getsize(old))


def long_traceback_checks():
    path = os.path.join(TMP, 'long.log')
    owner = '2026-12-15 10:00:05,000 - ERROR - it broke badly'
    tb = ['Traceback (most recent call last):'] + [f'  frame {i}' for i in range(498)] + ['ValueError: the real reason']
    lines = ['2026-12-15 10:00:01,000 - INFO - before'] + [owner] + tb + \
            [f'2026-12-15 10:00:{s:02d},000 - INFO - after {s}' for s in range(20, 40)]
    open(path, 'w').write('\n'.join(lines) + '\n')
    got = P._read_log_around([path], at(20), 20)
    ls, f = got['lines'], got['focus']
    report(f"the excerpt still opens on the line that owns the traceback ({ls[:1]})", ls and ls[0] == owner)
    report(f"a note says how many traceback lines were left out ({ls[1:2]})",
           len(ls) > 1 and 'left out' in ls[1] and not m.LOG_LINE_TS.match(ls[1]))
    report("the traceback's last line is kept", 'ValueError: the real reason' in ls[:f])
    report(f"focus still points at the moment ({ls[f] if 0 <= f < len(ls) else f})",
           0 <= f < len(ls) and ls[f].startswith('2026-12-15 10:00:20'))
    report(f"the lead-in stays about the size asked for ({f} lines)", f <= 12)
    left = int(''.join(ch for ch in ls[1] if ch.isdigit()) or 0)
    report(f"the count left out adds up ({left})", left + (f - 2) == len(tb))


def later_entry_checks():
    # A long traceback far back, then a shorter entry with its own continuation
    # lines inside the window: the excerpt starts on that later entry.
    path = os.path.join(TMP, 'later.log')
    tb = ['Traceback (most recent call last):'] + [f'  frame {i}' for i in range(298)] + ['ValueError: old']
    s_line = '2026-12-15 10:00:10,000 - WARNING - S line'
    lines = ['2026-12-15 10:00:05,000 - ERROR - long ago'] + tb + [s_line, '  a', '  b', '  c'] + \
            [f'2026-12-15 10:00:{s:02d},000 - INFO - after {s}' for s in range(20, 40)]
    open(path, 'w').write('\n'.join(lines) + '\n')
    got = P._read_log_around([path], at(20), 24)
    ls, f = got['lines'], got['focus']
    report(f"a later entry in the window is where the excerpt starts ({ls[:1]})", ls and ls[0] == s_line)
    report("no left-out note when nothing was cut from that entry", not any('left out' in l for l in ls))
    report("that entry appears once", ls.count(s_line) == 1)
    report("focus still points at the moment", 0 <= f < len(ls) and ls[f].startswith('2026-12-15 10:00:20'))


file_end_checks()
long_traceback_checks()
later_entry_checks()
print(f"\n{sum(results)}/{len(results)} checks passed")
sys.exit(0 if all(results) else 1)
