"""Emby error reports: collapsed only when message AND exception match."""
import sys, importlib.util
spec = importlib.util.spec_from_file_location('m', 'm3u_stream_manager.py')
m = importlib.util.module_from_spec(spec); sys.modules['m'] = m; spec.loader.exec_module(m)
ok = bad = 0
def check(name, cond):
    global ok, bad
    print(('PASS ' if cond else 'FAIL ') + name); ok += cond; bad += (not cond)
def rep(ts, comp, exc):
    return [f'2026-12-14 {ts}.100 Error {comp}-0HNQ:00000001: Error processing request',
            '\t*** Error Report ***', '\tVersion: 4.11.0.24',
            f'\tMediaBrowser.Common.Extensions.{exc}: MediaBrowser.Common.Extensions.{exc}: boom',
            '\t   at Emby.X.Y() [d23a534558414ac092b6ac5fa7858251cfef1396:0x06001BD6+0x49]', '\tSource: Emby']
lines = (rep('01:30:49', 'Server', 'ServiceUnavailableException') + rep('01:30:50', 'SystemService', 'ServiceUnavailableException')
         + rep('01:34:21', 'LiveStreamService', 'ResourceNotFoundException') + rep('01:34:26', 'LiveStreamService', 'ResourceNotFoundException')
         + ['2026-12-14 01:35:00.000 Info SessionManager: Playback start reported by app X on Y playing Z. Position: 0 ms.'])
red = m.Redactor()
out, _ = m.emby_extract(lines, '2026-12-14 01:00:00', '2026-12-14 02:00:00', set(), red)
txt = '\n'.join(out)
check('first unavailable kept in full', txt.count('ServiceUnavailableException') >= 1 and 'Version: 4.11.0.24' in txt)
check('second unavailable collapsed to first', '(same error report as at 01:30:49)' in txt)
check('not-found kept in full, not collapsed into loading error', 'ResourceNotFoundException' in txt)
check('second not-found collapsed to 01:34:21', '(same error report as at 01:34:21)' in txt)
check('collapse notes in right place', out.index('    (same error report as at 01:34:21)') > [i for i, l in enumerate(out) if '01:34:26' in l][0])
check('trailing line kept', 'Playback start reported' in out[-1])
check('only two full reports', txt.count('*** Error Report ***') == 2)
# report at end of input is flushed
out2, _ = m.emby_extract(rep('01:40:00', 'X', 'FooException'), '2026-12-14 01:00:00', '2026-12-14 02:00:00', set(), red)
check('report at end flushed', any('FooException' in l for l in out2))
print(f'{ok}/{ok+bad} passed')
g = []
for i, ch in enumerate(['ASPIRE HD', 'AWE HD', 'BET HD']):
    g += [f'2026-12-14 01:30:3{i}.100 Error LiveTvManager: Error getting programs for channel {ch}', '\t*** Error Report ***',
          '\tSystem.ObjectDisposedException: System.ObjectDisposedException: Cannot access a disposed object.', '\t   at X.Y()']
out3, _ = m.emby_extract(g, '2026-12-14 01:00:00', '2026-12-14 02:00:00', set(), red)
t3 = '\n'.join(out3)
check('guide errors for other channels collapse', t3.count('*** Error Report ***') == 1 and t3.count('(same error report as at 01:30:30)') == 2)
check('each guide error line still listed', all(c in t3 for c in ('ASPIRE HD', 'AWE HD', 'BET HD')) or t3.count('Error getting programs') == 3)
print(f'{ok}/{ok+bad} passed (with guide checks)')
