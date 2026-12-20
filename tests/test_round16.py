"""
Round 16: notifications by email, Discord, ntfy and Home Assistant.

Run from this folder:  python test_round16.py
"""
import asyncio, json, os, sys, time
from datetime import datetime
from unittest.mock import patch
sys.argv = ['t']
import importlib
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
from test_serve import make_proxy

DISCORD = 'https://discord.com/api/webhooks/123456789/SECRETTOKENabc'
NTFY = 'https://ntfy.sh/m3u-test-topic-zz9'
HA = 'http://homeassistant.local:8123/api/webhook/SECRETHOOKid'


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return bool(ok)


class Resp:
    def __init__(self, status): self.status = status
    async def text(self): return ''
    async def __aenter__(self): return self
    async def __aexit__(self, *a): return False


class Hooks:
    """Records every webhook post; answers with `status`."""
    def __init__(self):
        self.posts = []
        self.status = 204
    def session(self, *a, **k):
        hooks = self
        class S:
            def post(self, url, **kw):
                hooks.posts.append({'url': url, **kw})
                return Resp(hooks.status)
            async def __aenter__(self): return self
            async def __aexit__(self, *a): return False
        return S()


class Req(dict):
    def __init__(self, body=None, path='/api/notify/test'):
        super().__init__()
        self['user'] = {'name': 'admin1', 'role': 'admin'}
        self.method = 'POST'; self.path = path; self.query = {}; self.host = 'h'
        self.headers = {'X-Requested-With': 'm3u-dashboard'}
        self._body = body or {}
    async def json(self): return self._body


def setup(p, **over):
    vals = {'discord_url': DISCORD, 'ntfy_url': NTFY, 'ha_url': HA, 'email_to': 'alerts@example.com',
            'quiet_start': '', 'quiet_end': ''}
    vals.update(over)
    for k, v in vals.items():
        setattr(p, f'notify_{k}', v)


async def settle():
    for _ in range(5):
        await asyncio.sleep(0)


async def main():
    ok = []
    hooks = Hooks()
    mails = []

    async def fake_mail(to, subject, body):
        mails.append((to, subject, body))
        return None

    with patch.object(m.aiohttp, 'ClientSession', hooks.session):
        print("\nTest 1: settings")
        p = make_proxy()
        fields = {s.key: s for s in p._settings_fields()}
        ok.append(report("a Notifications page", any(g[0] == 'notify' for g in m.SETTINGS_GROUPS)))
        ok.append(report("webhook addresses are secrets",
                         all(fields[f'notify.{d}_url'].kind == 'secret' for d in ('discord', 'ntfy', 'ha'))))
        grid = [k for k in fields if k.startswith('notify.') and fields[k].kind == 'bool']
        ok.append(report("a switch per event per destination", len(grid) == len(m.NOTIFY_EVENTS) * len(m.NOTIFY_DESTS)))
        ok.append(report("test finished starts off, the rest on",
                         all(fields[k].default == (0 if k.startswith('notify.test_finished_') else 1) for k in grid)))
        ok.append(report("each switch is on its event's row", all(fields[k].row for k in grid)))
        helps = {k: h for k, _, h in m.NOTIFY_EVENTS}
        ok.append(report("test finished help reads plainly",
                         helps['test_finished'] == 'A channel test you started in Troubleshoot finishes.'))
        bad = {}
        for key, val in (('notify.discord_url', 'https://evil.example/api/webhooks/1/x'),
                         ('notify.discord_url', 'http://discord.com/api/webhooks/1/x'),
                         ('notify.ntfy_url', 'ftp://ntfy.sh/topic'),
                         ('notify.ntfy_url', 'https://ntfy.sh/'),
                         ('notify.ha_url', 'http://homeassistant.local:8123/api/states')):
            try:
                m.coerce_setting(fields[key], val)
                bad[key + ' ' + val] = 'accepted'
            except ValueError:
                pass
        ok.append(report("wrong-looking addresses are refused", not bad))
        good = all(m.coerce_setting(fields[k], v) == v for k, v in
                   (('notify.discord_url', DISCORD), ('notify.ntfy_url', NTFY), ('notify.ha_url', HA),
                    ('notify.discord_url', 'https://discordapp.com/api/webhooks/1/abc'),
                    ('notify.ntfy_url', 'http://192.168.1.5:8090/alerts')))
        ok.append(report("real addresses are accepted", good))
        setup(p)
        payload = json.dumps(p._settings_payload())
        ok.append(report("saved addresses are never sent back to the page",
                         'SECRETTOKEN' not in payload and 'SECRETHOOK' not in payload and 'm3u-test-topic' not in payload))

        print("\nTest 2: what each destination gets")
        p.send_mail = fake_mail
        hooks.posts.clear(); mails.clear()
        p.notify('provider_down', 'The provider is down', 'Tune-ins failed on every account.', key='outage')
        await settle()
        by = {h['url']: h for h in hooks.posts}
        d = by.get(DISCORD, {})
        body = d.get('json') or {}
        ok.append(report("Discord gets the title and text, no pings",
                         '**The provider is down**' in body.get('content', '') and 'every account' in body['content']
                         and body.get('allowed_mentions') == {'parse': []} and body.get('username') == 'M3U Stream Manager'))
        n = by.get(NTFY, {})
        ok.append(report("ntfy gets the text with a Title header and priority",
                         n.get('data') in ('Tune-ins failed on every account.', b'Tune-ins failed on every account.')
                         and n.get('headers', {}).get('Title') == 'The provider is down'
                         and n.get('headers', {}).get('Priority') in ('high', '4')))
        h = (by.get(HA) or {}).get('json') or {}
        ok.append(report("Home Assistant gets the event as JSON",
                         h.get('event') == 'provider_down' and h.get('title') == 'The provider is down' and 'at' in h))
        ok.append(report("email goes to Send to", mails and mails[0][0] == 'alerts@example.com'
                         and mails[0][1] == 'The provider is down'))
        ok.append(report("no redirects followed", all(x.get('allow_redirects') is False for x in hooks.posts)))
        cap = None
        hooks.posts.clear()
        p.notify('channel_down', 'Long', 'x' * 5000, key='long')
        await settle()
        cap = next((x for x in hooks.posts if x['url'] == DISCORD), {}).get('json', {}).get('content', '')
        ok.append(report("Discord text kept within 2000 characters", 0 < len(cap) <= 2000))

        print("\nTest 3: switches, missing destinations, repeats")
        hooks.posts.clear(); mails.clear()
        p.notify('provider_down', 'Again', 'Same thing', key='outage')
        await settle()
        ok.append(report("the same thing is not repeated within 30 minutes", not hooks.posts and not mails))
        p.notify_provider_down_discord = 0
        p.notify('provider_down', 'Back', 'Provider back', key='outage-back')
        await settle()
        urls = {x['url'] for x in hooks.posts}
        ok.append(report("a switched-off destination gets nothing", DISCORD not in urls and NTFY in urls))
        hooks.posts.clear(); mails.clear()
        p.notify('test_finished', 'Test done', 'ESPN HD works on 3 of 12', key='t1')
        await settle()
        ok.append(report("test finished is off by default", not hooks.posts and not mails))
        setup(p, discord_url='', ntfy_url='', ha_url='', email_to='')
        hooks.posts.clear(); mails.clear()
        p.notify('channel_down', 'Down', 'ESPN HD down', key='c1')
        await settle()
        ok.append(report("nothing goes to a destination that is not set up", not hooks.posts and not mails))
        setup(p)

        print("\nTest 4: quiet hours")
        hooks.posts.clear(); mails.clear()
        setup(p, quiet_start='22:00', quiet_end='07:00')
        night = datetime(2026, 12, 16, 23, 30)
        ok.append(report("quiet across midnight", p._in_quiet_hours(night)
                         and p._in_quiet_hours(datetime(2026, 12, 17, 6, 59))
                         and not p._in_quiet_hours(datetime(2026, 12, 17, 7, 0))
                         and not p._in_quiet_hours(datetime(2026, 12, 16, 21, 59))))
        with patch.object(p, '_local_now', lambda: night):
            p.notify('channel_down', 'ESPN HD is down', 'Down 10 min', key='q1')
            p.notify('account_expiring', 'Account 3 ends in 2 days', 'Renew it', key='q2')
            await settle()
        ok.append(report("nothing is sent during quiet hours", not hooks.posts and not mails))
        with patch.object(p, '_local_now', lambda: datetime(2026, 12, 17, 7, 5)):
            p._flush_held_notifications()
            await settle()
        disc = [x for x in hooks.posts if x['url'] == DISCORD]
        ok.append(report("afterwards, one summary per destination",
                         len(disc) == 1 and 'ESPN HD is down' in disc[0]['json']['content']
                         and 'Account 3 ends' in disc[0]['json']['content'] and len(mails) == 1))
        hooks.posts.clear()
        with patch.object(p, '_local_now', lambda: datetime(2026, 12, 17, 7, 6)):
            p._flush_held_notifications()
            await settle()
        ok.append(report("and only once", not hooks.posts))
        setup(p)

        print("\nTest 5: Send test and Remove")
        hooks.posts.clear()
        r = await p.handle_notify_test(Req({'dest': 'discord'}))
        b = json.loads(r.text)
        ok.append(report("Send test reaches Discord", r.status == 200 and b.get('ok') and hooks.posts))
        r2 = await p.handle_notify_test(Req({'dest': 'discord'}))
        ok.append(report("pressed again at once, it waits (429)", r2.status == 429))
        hooks.status = 404
        p._notify_tested.clear()
        r3 = await p.handle_notify_test(Req({'dest': 'ntfy'}))
        b3 = json.loads(r3.text)
        ok.append(report("a failed send says why, without the address",
                         r3.status == 502 and '404' in b3.get('error', '') and 'ntfy.sh' not in b3['error']))
        hooks.status = 204
        r4 = await p.handle_notify_test(Req({'dest': 'carrier-pigeon'}))
        ok.append(report("an unknown destination is refused (400)", r4.status == 400))
        p._notify_tested.clear()
        setup(p, ha_url='')
        r5 = await p.handle_notify_test(Req({'dest': 'ha'}))
        ok.append(report("testing one that is not set up says so (409)", r5.status == 409))
        setup(p)
        with open('test_config_serve.ini', encoding='utf-8') as f:
            before = f.read()
        with open('test_config_serve.ini', 'a', encoding='utf-8') as f:
            f.write(f"\n[notify]\ndiscord_url = {DISCORD}\n")
        p.config.read('test_config_serve.ini')
        r6 = await p.handle_notify_clear(Req({'dest': 'discord'}, '/api/notify/clear'))
        with open('test_config_serve.ini', encoding='utf-8') as f:
            after = f.read()
        ok.append(report("Remove clears the saved address", r6.status == 200 and p.notify_discord_url == ''
                         and 'SECRETTOKEN' not in after))
        routes = {(r.method, r.resource.canonical) for r in p.build_app().router.routes()
                  if getattr(r, 'resource', None) is not None}
        ok.append(report("routes registered", {('POST', '/api/notify/test'), ('POST', '/api/notify/clear')} <= routes))
        ok.append(report("viewers are not let in", ('POST', '/api/notify/test') not in p.VIEWER_ALLOWED))
        setup(p)

        print("\nTest 6: the events reach it")
        p7 = make_proxy(); setup(p7); p7.send_mail = fake_mail
        got = []
        p7.notify = lambda event, title, message, key=None: got.append((event, title))
        src = p7.sources[0]
        src.early_failures = 2
        p7.provider_down_channels['ESPN HD'] = (m.utcnow() - m.timedelta(minutes=15), m.utcnow())
        p7.provider_down_channels['CNN HD'] = (m.utcnow() - m.timedelta(minutes=3), m.utcnow())
        p7.notify_channel_down_minutes = 10
        p7._check_notify_states()
        p7._check_notify_states()
        ev = [e for e, _ in got]
        ok.append(report("an account turning Flagged is sent once", ev.count('account_refused') == 1))
        ok.append(report("a channel down past the limit is sent once, a newer one not yet",
                         ev.count('channel_down') == 1 and any('ESPN HD' in t for e, t in got if e == 'channel_down')))
        src.early_failures = 0
        p7._check_notify_states()
        src.early_failures = 2
        p7._check_notify_states()
        ok.append(report("flagged again later is sent again", [e for e, _ in got].count('account_refused') == 2))
        got.clear()
        p7.account_info = {src.config_key or 'source1': {'expires_at': time.time() + 2 * 86400, 'checked_at': time.time()}}
        p7._expiry_warned = {}
        p7._warn_expiring({})
        ok.append(report("an account ending soon is sent", any(e == 'account_expiring' for e, _ in got)))
        got.clear()
        job = {'channel': 'ESPN HD', 'by': 'a', 'started': time.time(), 'finished': None, 'running': True,
               'results': [{'priority': 1, 'name': 'Account 1', 'state': 'pending', 'why': None,
                            'first_segment_seconds': None, 'width': None, 'height': None, 'codec': None,
                            'bitrate_kbps': None}]}
        async def none(*a, **k): return None
        p7.fetch_fresh_channel_url = none
        await p7._run_channel_test(job)
        ok.append(report("a finished test is sent", any(e == 'test_finished' for e, _ in got)))

        print("\nTest 7: nothing private in the log or an export")
        p8 = make_proxy(); setup(p8)
        hooks.status = 500
        p8.notify('provider_down', 'Down', 'x', key='z')
        await settle()
        with open('m3u_manager.log', encoding='utf-8', errors='replace') as f:
            text = f.read()
        ok.append(report("a failed send is logged", '[NOTIFY]' in text))
        ok.append(report("webhook addresses never logged", 'SECRETTOKEN' not in text and 'SECRETHOOK' not in text
                         and 'm3u-test-topic' not in text))
        red = m.Redactor() if hasattr(m, 'Redactor') else None
        if red is not None:
            p8._register_secrets(red)
            out = red.text(f"posted to {DISCORD} and {HA} and {NTFY}")
            ok.append(report("an export hides them", 'SECRETTOKEN' not in out and 'SECRETHOOK' not in out
                             and 'm3u-test-topic' not in out))

        print("\nTest 8: review findings")
        p9 = make_proxy(); setup(p9); p9.send_mail = fake_mail
        hooks.status = 204
        req = Req({'dest': 'ha'}, '/api/notify/clear'); req['user'] = None      # sign-in turned off
        try:
            r9 = await p9.handle_notify_clear(req)
            fine = r9.status == 200 and p9.notify_ha_url == ''
        except Exception as e:
            fine = False
        ok.append(report("Remove works with sign-in turned off", fine))
        hooks.posts.clear()
        p9.outage_since = None
        p9._notify_sent.clear()
        p9.outage_since = m.utcnow() - m.timedelta(seconds=p9.OUTAGE_ALERT_SECONDS + 5)
        p9._maybe_alert_outage()          # Round 18: the down alert waits 2 minutes
        p9._clear_outage('a channel played')
        await settle()
        sent = len([x for x in hooks.posts if x['url'] == NTFY])
        p9.outage_suspected = True
        p9._outage_failures.clear()
        # down again within 30 minutes: 'back' cleared the guard on 'down'
        p9.notify('provider_down', 'The provider is down', 'x', key='outage-down')
        await settle()
        titles = [x['headers']['Title'] for x in hooks.posts if x['url'] == NTFY]
        ok.append(report("down, back, then down again is all sent", sent == 2 and titles[-1] == 'The provider is down'))
        hooks.posts.clear()
        p9.notify('channel_down', 'Bad\r\nX-Injected: 1', 'y', key='inj')
        await settle()
        t = next((x for x in hooks.posts if x['url'] == NTFY), {}).get('headers', {}).get('Title', '')
        ok.append(report("line breaks never reach a header", t and '\r' not in t and '\n' not in t))
        hooks.posts.clear(); mails.clear()
        setup(p9, quiet_start='22:00', quiet_end='07:00')
        with patch.object(p9, '_local_now', lambda: datetime(2026, 12, 16, 23, 30)):
            p9.notify('account_refused', 'Account 2 is flagged', 'z', key='q9')
            await settle()
        p9.notify_account_refused_discord = 0
        with patch.object(p9, '_local_now', lambda: datetime(2026, 12, 17, 7, 5)):
            p9._flush_held_notifications()
            await settle()
        urls = {x['url'] for x in hooks.posts}
        ok.append(report("the summary follows the grid as it is when sent", DISCORD not in urls and NTFY in urls))
        hooks.posts.clear()
        p10 = make_proxy(); setup(p10, quiet_start='22:00', quiet_end='07:00'); p10.send_mail = fake_mail
        p10.NOTIFY_HELD_MAX = 1
        with patch.object(p10, '_local_now', lambda: datetime(2026, 12, 16, 23, 30)):
            p10.notify('channel_down', 'ESPN HD is down', 'a', key='d1')
            p10.notify_account_expiring_discord = 0
            p10.notify('account_expiring', 'Account 3 ends', 'b', key='d2')
        with patch.object(p10, '_local_now', lambda: datetime(2026, 12, 17, 7, 5)):
            p10._flush_held_notifications()
            await settle()
        body = {x['url']: (x.get('json') or {}).get('content') or (x.get('data') or b'').decode() for x in hooks.posts}
        ok.append(report("events left out are counted for the destinations they were for",
                         'more' not in body.get(DISCORD, 'more') and 'And 1 more' in body.get(NTFY, '')))

    with open('test_config_serve.ini', 'w', encoding='utf-8') as f:
        f.write(before)
    print(f"\n{sum(ok)}/{len(ok)} passed")
    sys.exit(0 if all(ok) else 1)


if __name__ == '__main__':
    asyncio.run(main())
