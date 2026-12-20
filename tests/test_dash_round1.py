"""Round 1 static checks of dashboard.html: phone header, panels, accessibility basics."""
import os, re

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(HERE, 'dashboard.html'), encoding='utf-8') as f:
    HTML = f.read()

results = []


def report(label, ok):
    results.append(bool(ok))
    print(('PASS ' if ok else 'FAIL ') + label)


def tag(id_):
    m = re.search(r'<[a-z]+[^>]*\bid="' + re.escape(id_) + r'"[^>]*>', HTML)
    return m.group(0) if m else ''


# Task 1: header
more = tag('more-btn')
report('More button exists with aria-haspopup=menu', 'aria-haspopup="menu"' in more)
report('More button controls the menu', 'aria-controls="more-menu"' in more and 'aria-expanded="false"' in more)
report('More menu has role=menu', 'role="menu"' in tag('more-menu'))
report('Logs button is not the filled primary', 'primary' not in tag('logs-open-btn'))
report('Troubleshoot carries the emphasis', 'emphasis' in tag('ts-open-btn'))
bar = HTML[HTML.find('<div class="topbar-actions">'):]
bar = bar[:bar.find('</header>')]
report('No key badges on the header buttons', '<kbd>' not in bar)
report('Six header buttons name their shortcut for screen readers', len(re.findall(r'aria-keyshortcuts="[AUTHSL]"', bar)) == 6)
report('Shortcut sheet exists as a dialog', 'role="dialog"' in tag('shortcut-sheet'))

# Task 2: panels
# The account dialog's close is just "Close" since Round 4: it also hosts People and What's new.
closes = re.findall(r'<button[^>]*aria-label="Close(?: (?:logs|troubleshooting|settings|guide))?"[^>]*panel-close[^>]*>|<button[^>]*panel-close[^>]*aria-label="Close(?: (?:logs|troubleshooting|settings|guide))?"[^>]*>', HTML)
report('Five panel close buttons found', len(closes) == 5)
report('Every panel close button is pinned (panel-close)', closes and all('panel-close' in c for c in closes))
report('Settings nav reveals the active group', 'function revealActiveNav' in HTML)

# Task 3: announcements, contrast, wrapping
report('Offline banner is an alert', 'role="alert"' in tag('banner-offline'))
report('Backoff banner is a status', 'role="status"' in tag('banner-backoff'))
report('Provider-codes banner is a status', 'role="status"' in tag('banner-codes'))
report('Log timestamp colour is no longer #5f6a7d', '.log-line .ts { color: #5f6a7d; }' not in HTML)
report('Sign-in lede wraps cleanly', re.search(r'\.auth-lede\s*\{[^}]*text-wrap:\s*pretty', HTML) is not None)

# Final review fixes
report('Closed panels hand focus back through focusBack', HTML.count("focusBack(el('") >= 3)
report('Backoff seconds sit outside the live region', 'aria-hidden="true"' in tag('banner-backoff-left'))
report('Banners write only on a changed message (setLive)', "setLive(el('banner-backoff-text')" in HTML and "setLive(el('banner-codes-text')" in HTML)
report('Nav strip scrolls itself, not the page', 'nav.scrollLeft =' in HTML and "scrollIntoView({ block: 'nearest', inline: 'center' })" not in HTML)

print(f"\n{sum(results)}/{len(results)} passed")
