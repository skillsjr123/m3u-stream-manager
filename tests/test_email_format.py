"""
How the emails are built (Dec 15): what a spam filter and a reader see.

  1. every email is text plus a styled HTML version of the same words
  2. the HTML is email-safe: no scripts, images, remote fonts, styles to load
  3. what a person typed (an account name) cannot inject markup
  4. a code is set apart in both versions
  5. Date, Message-ID on the sender's domain, Auto-Submitted, From = the sender
  6. a From address on another domain than the sign-in is flagged in the log
  7. every template goes through it: test, confirm, reset, account notice

Run from this folder:  python test_email_format.py
"""
import asyncio, os, sys, logging
from email import policy
from email.parser import BytesParser
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy

results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))
    return ok


sent = []


class FakeSMTP:
    def __init__(self, *a, **k): pass
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def ehlo(self): pass
    def starttls(self, **k): pass
    def login(self, u, p): pass
    def send_message(self, msg):
        sent.append(BytesParser(policy=policy.default).parsebytes(msg.as_bytes()))


m.smtplib.SMTP = FakeSMTP
m.smtplib.SMTP_SSL = FakeSMTP


def setup(p, username='alerts@example.org', from_address=''):
    p.mail_enabled = 1
    p.mail_smtp_host = 'smtp.example.org'
    p.mail_smtp_port = 587
    p.mail_security = 'starttls'
    p.mail_username = username
    p.mail_password = 'pw'
    p.mail_from_address = from_address


def parts(msg):
    plain = msg.get_body(preferencelist=('plain',))
    html = msg.get_body(preferencelist=('html',))
    return (plain.get_content() if plain else ''), (html.get_content() if html else '')


async def main():
    p = make_proxy()
    setup(p)

    print("\n1-5. One email, as it leaves")
    body = "Hello <b>Al</b> & co,\n\nType this code:\n\n    ABCD-2345\n\nIt works for 24 hours."
    sent.clear()
    why = await p.send_mail('someone@example.net', 'Your code', body)
    msg = sent[-1] if sent else None
    report("it was sent", why is None and msg is not None)
    if msg is None:
        return
    report(f"it is text plus HTML ({msg.get_content_type()})", msg.get_content_type() == 'multipart/alternative')
    text, html = parts(msg)
    report("the text version is the words as written", 'Type this code:' in text and 'ABCD-2345' in text
           and '<b>Al</b>' in text)
    low = html.lower()
    report("the HTML version says the same", 'type this code:' in low and 'abcd-2345' in low)
    report("a typed name cannot add markup", '<b>al</b>' not in low and '&lt;b&gt;al&lt;/b&gt;' in low)
    report("the code is set apart", 'class="m-code"' in html and '>ABCD-2345<' in html)
    bad = [t for t in ('<script', '<img', '<link', '@import', 'url(', 'src=', '<iframe', '<form', '<object')
           if t in low]
    report(f"nothing to load or run ({bad})", not bad)
    report("light and dark versions", 'prefers-color-scheme: dark' in html and 'color-scheme' in html)
    report("Date and a Message-ID on the sender's domain",
           bool(msg['Date']) and str(msg['Message-ID']).rstrip('>').endswith('@example.org'))
    report("marked as an automatic message (no auto-replies)", msg['Auto-Submitted'] == 'auto-generated')
    report("From is the sign-in address", 'alerts@example.org' in str(msg['From']))
    report("no odd X- headers", not [k for k in msg.keys() if k.lower().startswith('x-')])

    print("\n6. A From address on another domain than the sign-in")
    p2 = make_proxy()
    setup(p2, username='me@gmail.com', from_address='tv@mydomain.example')
    logged = []

    class H(logging.Handler):
        def emit(self, r): logged.append(r.getMessage())
    h = H()
    m.logger.addHandler(h)
    sent.clear()
    await p2.send_mail('someone@example.net', 'Hi', 'Hello')
    m.logger.removeHandler(h)
    report("it is still sent", len(sent) == 1)
    report("the log says why it may land in spam", any('spam' in x and 'mydomain.example' in x for x in logged))

    print("\n7. Every template is styled")
    u = {'name': 'kids', 'email': 'kid@example.net', 'email_verified': True}
    sent.clear()
    p._notify(u, 'Your password was changed', 'The password for kids was changed.')
    await asyncio.sleep(0.2)
    report("an account notice", sent and parts(sent[-1])[1] and 'password for kids' in parts(sent[-1])[1])
    sent.clear()
    await p._start_email_confirm(dict(u, email_verified=False), 'An admin')
    report("a confirm code, set apart", sent and 'class="m-code"' in parts(sent[-1])[1])
    p.sec_public_url = 'https://tv.example.org'
    sent.clear()
    await p.send_mail('someone@example.net', 'Hi', 'Hello')
    text, html = parts(sent[-1])
    report("the dashboard address is in both footers", 'https://tv.example.org' in text
           and 'href="https://tv.example.org"' in html)
    print(f"\n{sum(results)}/{len(results)} passed")
    sys.exit(0 if all(results) else 1)


asyncio.run(main())
