"""
1.0.1: the app icon on the dashboard, a link to the issues page from
Troubleshoot, and every workflow action on its newest major version.

Run from this folder:  python test_round23.py
"""
import os, re, sys
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8') as f:
    HTML = f.read()
with open(os.path.join(HERE, 'release.yml'), encoding='utf-8') as f:
    RELEASE = f.read()
with open(os.path.join(HERE, 'CHANGELOG.md'), encoding='utf-8') as f:
    CHANGELOG = f.read()

ISSUES = 'https://github.com/skillsjr123/m3u-stream-manager/issues'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


def icon_checks(ok):
    print("\nTest 1: the tab icon is the app icon")
    fav = re.search(r'<link rel="icon" href="([^"]+)"', HTML)
    href = fav.group(1) if fav else ''
    ok.append(report("one tab icon", len(re.findall(r'<link rel="icon"', HTML)) == 1))
    ok.append(report("navy square, as in the app icon", '%2316244d' in href and '%230b1330' in href))
    ok.append(report("three arrowheads", href.count('L400') == 3 or href.count('l36 28-36 28') == 3))
    ok.append(report("the old violet radio-wave icon is gone", '%237c8cff' not in href and 'a10 10' not in href))

    print("\nTest 2: the brand mark is the three-arrow symbol")
    sym = re.search(r'<symbol id="i-brand" viewBox="0 0 24 24">(.*?)</symbol>', HTML, re.S)
    ok.append(report("an i-brand symbol on the 24 grid", bool(sym)))
    body = sym.group(1) if sym else ''
    ok.append(report("a stem, three branches and three arrowheads", body.count('<path') >= 1 and len(re.findall(r'M\s*1[0-9](\.\d+)?\s+[0-9.]+\s*l\s*[23]', body)) == 3))
    marks = re.findall(r'<div class="brand-mark">(.*?)</div>', HTML, re.S)
    ok.append(report(f"both brand marks use it ({len(marks)} found)", len(marks) == 2 and all('#i-brand' in x for x in marks)))
    ok.append(report("the marks are hidden from screen readers (the name is beside them)", all('aria-hidden="true"' in x for x in marks)))
    ok.append(report("the radio waves still mark the provider in the Guide diagram", 'gnode-icon"><svg class="icon"><use href="#i-broadcast"/>' in HTML))


def issues_checks(ok):
    print("\nTest 3: Troubleshoot says where to send the export")
    links = re.findall(r'<a\b[^>]*href="' + re.escape(ISSUES) + r'[^"]*"[^>]*>', HTML)
    ok.append(report(f"links to the issues page ({len(links)})", len(links) >= 2))
    ok.append(report("each opens in a new tab without handing over the page",
                     links and all('target="_blank"' in a and 'rel="noopener noreferrer"' in a for a in links)))
    i = HTML.find('id="ts-export"')
    j = HTML.find('</details>', i)
    ok.append(report("one is in Build an export", ISSUES in HTML[i:j]))
    g = HTML.find('Read the preview, then attach it.')
    ok.append(report("one is in the Guide's steps", ISSUES in HTML[g:g + 600]))
    ok.append(report("links are styled and show a focus ring", '.ext-link' in HTML and '.ext-link:focus-visible' in HTML))
    ok.append(report("no inline handler on them", not any(re.search(r'\son[a-z]+\s*=', a) for a in links)))


def release_checks(ok):
    print("\nTest 4: workflow actions on their newest majors")
    want = {'actions/checkout': 7, 'actions/setup-python': 7, 'docker/setup-qemu-action': 4,
            'docker/setup-buildx-action': 4, 'docker/build-push-action': 7, 'docker/metadata-action': 6,
            'docker/login-action': 4, 'peter-evans/dockerhub-description': 5}
    for name, major in want.items():
        found = re.findall(re.escape(name) + r'@[0-9a-f]{40}\s*#\s*v(\d+)\.', RELEASE)
        ok.append(report(f"{name} v{major} ({', '.join('v' + x for x in found) or 'missing'})",
                         found and all(int(x) == major for x in found)))
    tags_if = re.search(r'- name: Tags\s+id: meta\s+if: ([^\n]+)', RELEASE)
    ok.append(report("the Tags step runs only on a version tag (no empty-tag warnings on PRs)",
                     tags_if and "startsWith(github.ref, 'refs/tags/v')" in tags_if.group(1)))
    fail_line = re.search(r'echo "FAIL  \$t";([^\n]*)', RELEASE)
    ok.append(report("a failing suite's log shows every failed check, not only its last lines",
                     fail_line and re.search(r"grep [^;]*\[FAIL\][^;]*\$t\.out", fail_line.group(1))))


def version_checks(ok):
    print("\nTest 5: version 1.0.1 or later")
    ok.append(report(f"APP_VERSION is 1.0.1 or later ({m.APP_VERSION})",
                     tuple(int(x) for x in m.APP_VERSION.split('.')) >= (1, 0, 1)))
    ok.append(report("the changelog keeps its 1.0.1 entry", re.search(r'^## \[1\.0\.1\]', CHANGELOG, re.M)))


def main():
    ok = []
    icon_checks(ok)
    issues_checks(ok)
    release_checks(ok)
    version_checks(ok)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    return all(ok)


if __name__ == '__main__':
    sys.exit(0 if main() else 1)
