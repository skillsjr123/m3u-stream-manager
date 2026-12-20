"""
The sentence after Test a channel counts only the accounts it really tried.

Dec 17, 2026: a live test of a local channel said "works on 8 of 9 accounts"
while Account 1 was only skipped (carrying a stream), so it read as if one
account had failed. Skipped accounts are now named apart, on the page and in
the Test finished notification.

Run from this folder:  python test_test_summary.py
"""
import json, os, shutil, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_viewer_note import take, report  # noqa: E402

PAGE = os.environ.get('DASH_UNDER_TEST', os.path.join(HERE, 'dashboard.html'))
MOD = os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager')


def rows(works, failed=0, skipped=0):
    return ([{'state': 'works'}] * works + [{'state': 'refused'}] * failed
            + [{'state': 'skipped'}] * skipped)


CASES = [
    ('none skipped', rows(2, failed=4), 'BIG TEN works on 2 of 6 accounts.'),
    ('one skipped', rows(8, skipped=1), 'BIG TEN works on 8 of 8 accounts tested; 1 was skipped.'),
    ('two skipped', rows(3, failed=2, skipped=2), 'BIG TEN works on 3 of 5 accounts tested; 2 were skipped.'),
    ('one tried', rows(1, skipped=1), 'BIG TEN works on 1 of 1 account tested; 1 was skipped.'),
    ('all skipped', rows(0, skipped=3), 'BIG TEN was not tested: all 3 accounts were skipped.'),
    ('only one, skipped', rows(0, skipped=1), 'BIG TEN was not tested: its only account was skipped.'),
]


def main():
    ok = []
    mod = __import__(MOD)
    for label, rs, want in CASES:
        got = mod.channel_test_summary('BIG TEN', rs)
        ok.append(report(f"server, {label}: {got}", got == want))
    node = shutil.which('node')
    if not node:
        print("  [SKIP] node is not on PATH")
    else:
        src = open(PAGE, encoding='utf-8').read()
        code = '\n'.join([
            take(src, r'function plural\(n, one, many\) \{'),
            take(src, r'function testSummary\(t\) \{'),
        ])
        js = code + '\nconst cases = ' + json.dumps([rs for _, rs, _ in CASES]) + ';\n' \
            "console.log(JSON.stringify(cases.map(r => testSummary({channel: 'BIG TEN', results: r}))));"
        out = json.loads(subprocess.run([node, '-e', js], capture_output=True, text=True, check=True).stdout)
        for (label, _, want), got in zip(CASES, out):
            ok.append(report(f"page, {label}: {got}", got == want))
    print(f"{sum(ok)}/{len(ok)} passed")
    sys.exit(0 if all(ok) else 1)


if __name__ == '__main__':
    main()
