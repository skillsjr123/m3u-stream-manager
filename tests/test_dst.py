"""
Daylight saving time (America/New_York), 2027-03-14 02:00 spring forward and
2027-11-07 02:00 fall back.

A container set to US Eastern time (TZ=America/New_York). Spans measured with the local wall
clock gain an hour at spring forward and lose one at fall back. These checks
run the clock through both transitions:
  1. a stream reloading across spring forward is not idle, not cleaned up, and
     its account is billed the real time
  2. across fall back an idle stream / idle serve is cleaned up on schedule,
     with no negative durations
  3. timers end after their real length: portal back-off, down-mark expiry,
     the five-minute retry of a failed daily reset
  4. the daily reset fires once a day, at a time that does not exist (02:30
     spring forward), one that happens twice (01:30 fall back) and a normal 04:00
  5. saved files in the old format (naive local times) load with the right
     instant; new saves are unambiguous and round-trip
  6. what people see (status, marks, log text) is still local wall time

On Windows the TZ variable does not change Python's local zone, so the zone is
injected through the module's _local_tz(), and the clock through m.datetime.
Run from this folder:  python test_dst.py   (MOD_UNDER_TEST=m3u_old for the old copy)
"""
import asyncio, json, logging, os, sys, tempfile
from tempclean import remove_at_exit
import importlib
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

sys.argv = ['t']
m = importlib.import_module(os.environ.get('MOD_UNDER_TEST', 'm3u_stream_manager'))
TMP = remove_at_exit(tempfile.mkdtemp(prefix='dsttest'))
m.AuthMixin.AUTH_FILE = os.path.join(TMP, 'auth.json')
m.AuthMixin.SETUP_FILE = os.path.join(TMP, 'setup_code.txt')
m.AuthMixin.RESET_FILE = os.path.join(TMP, 'password_reset.txt')
from test_serve import make_proxy

DET = ZoneInfo('America/New_York')
UTC = timezone.utc
NOW = [datetime(2027, 1, 1, 12, 0, tzinfo=UTC)]
REAL_DT = m.datetime


class Clock(REAL_DT):
    """The module's clock. Naive now() is what a TZ=America/New_York box reads."""
    @classmethod
    def now(cls, tz=None):
        if tz is None:
            return NOW[0].astimezone(DET).replace(tzinfo=None)
        return NOW[0].astimezone(tz)


m.datetime = Clock
if hasattr(m, '_local_tz'):
    m._local_tz = lambda: DET


def utc(*a):
    return datetime(*a, tzinfo=UTC)


def set_now(t):
    NOW[0] = t


def advance(seconds):
    NOW[0] = NOW[0] + timedelta(seconds=seconds)


def mnow():
    """'Now' as the module stores it."""
    return m.utcnow() if hasattr(m, 'utcnow') else Clock.now()


def instant(x):
    """A module timestamp as an aware UTC instant (naive = local wall time)."""
    if x.tzinfo is None:
        return x.replace(tzinfo=DET).astimezone(UTC)
    return x.astimezone(UTC)


class Grab(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


LOG = Grab()
logging.getLogger().addHandler(LOG)

results = []


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    results.append(bool(ok))


def guard(label):
    """Run a check group; a crash in the old code is a failure, not the end of the run."""
    def wrap(fn):
        async def run():
            try:
                r = fn()
                if asyncio.iscoroutine(r):
                    await r
            except Exception as e:
                import traceback
                traceback.print_exc()
                report(f"{label} raised {type(e).__name__}: {e}", False)
        run.__name__ = fn.__name__
        return run
    return wrap


CH = 'BIG TEN NETWORK HD'


def fresh_proxy():
    p = make_proxy()
    p._reports = []
    return p


def start_stream(p, key='dst:1'):
    src = p.sources[0]
    st = src.add_stream(key, CH, '10.0.0.5')
    st.start_time = st.last_seen = mnow()
    st.confirm_from_emby()
    p.active_streams[key] = st
    sv = m.ChannelServe(CH)
    sv.source = src
    sv.stream_key = key
    sv.last_request = mnow()
    p.channel_serves[CH] = sv
    return src, st, sv


@guard('spring forward, active stream')
async def spring_active():
    print("\n1. A stream reloading across spring forward")
    set_now(utc(2027, 3, 14, 6, 55))              # 01:55 EST, five minutes before the jump
    p = fresh_proxy()
    src, st, sv = start_stream(p)
    gone_at = None
    negative = False
    for i in range(60):                            # ten minutes, a reload every 10 s
        advance(10)
        await p.cleanup_stale_streams()
        if 'dst:1' not in p.active_streams or sv.source is None:
            gone_at = i
            break
        negative |= st.idle_time() < 0
        st.confirm_from_emby()
        st.touch(reset_missing=False)
        sv.last_request = mnow()
    report(f"not cleaned up or released across 02:00 -> 03:00 (stopped at step {gone_at})", gone_at is None)
    status = json.loads((await p.handle_status(None)).text)
    rows = [s for s in status.get('streams', []) if s['channel'] == CH]
    dur = rows[0]['duration_seconds'] if rows else None
    report(f"/status duration is the real 10 minutes ({dur}s)", dur is not None and 595 <= dur <= 605)
    watch = src.get_current_watch_time().total_seconds()
    report(f"account watch time grew by the real 10 minutes, not 1h10m ({watch:.0f}s)", 595 <= watch <= 605)
    billed = src.remove_stream('dst:1').total_seconds() if 'dst:1' in src.active_streams else -1
    report(f"billed 10 minutes when it stops ({billed:.0f}s)", 595 <= billed <= 605)
    report("no negative idle time on the way", not negative)


@guard('fall back, idle stream')
async def fall_idle():
    print("\n2. Across fall back, idle things are cleaned up on time")
    # 2a: the viewer stops at 01:59:30 EDT; the stream must go ghost_confirm_timeout later.
    set_now(utc(2027, 11, 7, 5, 55))               # 01:55 EDT
    p = fresh_proxy()
    src, st, sv = start_stream(p)
    for _ in range(27):                            # confirmed until 05:59:30 UTC
        advance(10)
        st.confirm_from_emby()
        st.touch(reset_missing=False)
        sv.last_request = mnow()
    stop = NOW[0]
    removed = None
    negative = False
    while (NOW[0] - stop).total_seconds() < 2 * 3600:
        advance(5)
        if 'dst:1' in p.active_streams:
            negative |= st.idle_time() < 0 or st.seconds_since_emby_confirm() < 0
            status = json.loads((await p.handle_status(None)).text)
            for s in status.get('streams', []):
                for k in ('duration_seconds', 'last_seen_seconds_ago', 'last_reload_seconds_ago',
                          'last_emby_confirm_seconds_ago'):
                    if s.get(k) is not None and s[k] < 0:
                        negative = True
        await p.cleanup_stale_streams()
        if 'dst:1' not in p.active_streams:
            removed = (NOW[0] - stop).total_seconds()
            break
    limit = m.FailoverTuning.ghost_confirm_timeout
    report(f"ended stream cleaned up {limit}s after the last sighting, not an hour late "
           f"({removed}s)", removed is not None and limit <= removed <= limit + 15)
    report("no negative durations while it waited", not negative)
    watch = src.total_watch_time.total_seconds()
    report(f"billed 4m30s of viewing plus the {limit}s wait ({watch:.0f}s)", 270 + limit <= watch <= 270 + limit + 15)

    # 2b: the TV stays on (Emby sees it) but ffmpeg stops reloading: the account
    # is released idle_release_minutes after the last reload.
    set_now(utc(2027, 11, 7, 5, 55))
    p = fresh_proxy()
    src, st, sv = start_stream(p)
    for _ in range(27):
        advance(10)
        st.confirm_from_emby()
        st.touch(reset_missing=False)
        sv.last_request = mnow()
    stop = NOW[0]
    released = None
    while (NOW[0] - stop).total_seconds() < 2 * 3600:
        advance(5)
        st.confirm_from_emby()
        await p.cleanup_stale_streams()
        if sv.source is None:
            released = (NOW[0] - stop).total_seconds()
            break
    limit = m.FailoverTuning.idle_release_minutes * 60
    report(f"idle account released {limit}s after the last reload, not an hour late ({released}s)",
           released is not None and limit <= released <= limit + 10)
    watch = src.total_watch_time.total_seconds()
    report(f"billed up to the last reload: 4m30s ({watch:.0f}s)", 265 <= watch <= 275)
    # The viewer leaves; the cleanup line names the last reload in local wall time.
    LOG.lines.clear()
    for _ in range(60):
        advance(5)
        await p.cleanup_stale_streams()
    line = next((l for l in LOG.lines if 'already handed back after no playlist requests since' in l), '')
    report(f"log line shows the local wall time of the last reload ({line[-60:]!r})",
           'since 01:59:30' in line)


@guard('timers')
async def timers():
    print("\n3. Timers last their real length")
    # Portal back-off, started 10 s before each transition.
    for label, start in (('spring forward', utc(2027, 3, 14, 6, 59, 50)),
                         ('fall back', utc(2027, 11, 7, 5, 59, 50))):
        set_now(start)
        p = fresh_proxy()
        for prio in (1, 2, 3):
            p._record_portal_failure(prio)
        began = p._in_portal_backoff()
        ended = left = None
        while (NOW[0] - start).total_seconds() < 2 * 3600:
            advance(1)
            if (NOW[0] - start).total_seconds() == 15:
                left = json.loads((await p.handle_status(None)).text)['portal_backoff_seconds_left']
            if not p._in_portal_backoff():
                ended = (NOW[0] - start).total_seconds()
                break
        secs = m.FailoverTuning.portal_backoff_seconds
        report(f"{label}: portal back-off lasts {secs}s ({ended}s)",
               began and ended is not None and secs <= ended <= secs + 1)
        report(f"{label}: 15 s in, /status says {secs - 15}s of back-off left ({left})",
               left == secs - 15)

    # Down marks expire DOWN_MARK_MAX_DAYS after they were made, in real time.
    async def never(*a, **k):
        return False
    days = m.M3UHLSRedirectProxy.DOWN_MARK_MAX_DAYS
    for label, mark in (('spring forward', utc(2027, 3, 8, 8, 30)),       # 03:30 EST
                        ('fall back', utc(2027, 11, 1, 7, 30))):          # 03:30 EDT
        kept_ok = dropped_ok = False
        set_now(mark)
        p = fresh_proxy()
        p.test_channel_health = never
        p.mark_channel_down('DST TEST')
        set_now(mark + timedelta(days=days) - timedelta(minutes=30))
        await p.retest_down_channels()
        kept_ok = 'DST TEST' in p.provider_down_channels
        set_now(mark + timedelta(days=days) + timedelta(minutes=30))
        await p.retest_down_channels()
        dropped_ok = 'DST TEST' not in p.provider_down_channels
        report(f"{label}: a down mark is kept until {days} real days ({kept_ok}) and dropped after ({dropped_ok})",
               kept_ok and dropped_ok)
        if os.path.exists('down_channels.json'):
            os.remove('down_channels.json')

    # A daily reset that fails is retried five real minutes later.
    for label, start in (('spring forward', utc(2027, 3, 14, 6, 58)),
                         ('fall back', utc(2027, 11, 7, 5, 58))):
        set_now(start)
        p = fresh_proxy()
        attempts = []

        def bad_reset(*a, **k):
            attempts.append(NOW[0])
            raise RuntimeError('reset failed')

        async def nothing(*a, **k):
            return None
        p.reset_account_usage = bad_reset
        p.poll_emby_sessions = nothing
        p.retest_down_channels = nothing
        p.next_daily_reset = mnow() - timedelta(seconds=1)
        logging.disable(logging.CRITICAL)
        try:
            while len(attempts) < 2 and (NOW[0] - start).total_seconds() < 2 * 3600:
                await p._periodic_step(1)
                advance(10)
        finally:
            logging.disable(logging.NOTSET)
        gap = (attempts[1] - attempts[0]).total_seconds() if len(attempts) > 1 else None
        report(f"{label}: a failed daily reset is retried 5 real minutes later ({gap}s)",
               gap is not None and 300 <= gap <= 310)


def run_resets(hhmm, first_day, last_day, step=60):
    """Drive the daily-reset rule (as _periodic_step uses it) minute by minute; local dates it fired on."""
    set_now(datetime(first_day.year, first_day.month, first_day.day, 0, 0, tzinfo=DET).astimezone(UTC))
    end = datetime(last_day.year, last_day.month, last_day.day, 23, 59, tzinfo=DET).astimezone(UTC)
    nxt = m.next_daily_time(mnow(), hhmm)
    fired = []
    while NOW[0] <= end:
        if nxt and mnow() >= nxt:
            fired.append(NOW[0])
            nxt = m.next_daily_time(mnow(), hhmm)
        advance(step)
    return fired


@guard('daily reset')
async def daily():
    print("\n4. The daily reset fires once a day")
    from datetime import date
    cases = [('02:30', date(2027, 3, 12), date(2027, 3, 16)),
             ('01:30', date(2027, 11, 5), date(2027, 11, 9)),
             ('04:00', date(2027, 3, 12), date(2027, 3, 16)),
             ('04:00', date(2027, 11, 5), date(2027, 11, 9))]
    for hhmm, d0, d1 in cases:
        fired = run_resets(hhmm, d0, d1)
        days = [f.astimezone(DET).date() for f in fired]
        want = [d0 + timedelta(days=i) for i in range((d1 - d0).days + 1)]
        report(f"{hhmm} from {d0} to {d1}: once per local day ({len(fired)} fires, "
               f"{sorted(set(days)) == want and len(days) == len(want)})",
               sorted(set(days)) == want and len(days) == len(want))
        walls = [f.astimezone(DET).strftime('%H:%M') for f in fired]
        if hhmm == '02:30':
            spring = [f.astimezone(DET) for f in fired if f.astimezone(DET).date() == date(2027, 3, 14)]
            report(f"02:30 on spring-forward day runs at the first valid moment, 03:00 EDT "
                   f"({[s.strftime('%H:%M %Z') for s in spring]})",
                   len(spring) == 1 and spring[0].strftime('%H:%M') == '03:00')
        elif hhmm == '01:30':
            fall = [f for f in fired if f.astimezone(DET).date() == date(2027, 11, 7)]
            report(f"01:30 on fall-back day runs once, at the first 01:30 (EDT) "
                   f"({[f.astimezone(DET).strftime('%H:%M %Z') for f in fall]})",
                   len(fall) == 1 and fall[0] == utc(2027, 11, 7, 5, 30))
        else:
            report(f"04:00 runs at 04:00 local every day ({sorted(set(walls))})", set(walls) == {'04:00'})

    # A restart (or a change of the setting) during the repeated hour, after the
    # 01:30 reset already ran at 01:30 EDT, must not run it a second time that day.
    set_now(utc(2027, 11, 7, 6, 20))                 # 01:20 EST, the second 01:20
    nxt = instant(m.next_daily_time(mnow(), '01:30'))
    report(f"restart at the second 01:20: next 01:30 reset is tomorrow ({nxt.astimezone(DET):%m-%d %H:%M %Z})",
           nxt == utc(2027, 11, 8, 6, 30))
    # Seconds to the next reset, as /status shows it, are real seconds.
    set_now(utc(2027, 3, 14, 4, 0))                  # 23:00 EST on the 13th
    p = fresh_proxy()
    p.daily_reset = '04:00'
    p.next_daily_reset = m.next_daily_time(mnow(), '04:00')
    left = json.loads((await p.handle_status(None)).text)['next_daily_reset_seconds']
    report(f"/status: 23:00 EST to 04:00 EDT is 4 real hours ({left}s)", left == 4 * 3600)
    set_now(utc(2027, 3, 14, 6, 0))                  # 01:00 EST
    p.next_daily_reset = m.next_daily_time(mnow(), '02:30')
    left = json.loads((await p.handle_status(None)).text)['next_daily_reset_seconds']
    report(f"/status: a 02:30 reset on spring-forward day is due at 03:00 EDT, 1 real hour away ({left}s)",
           left == 3600)


class Req:
    def __init__(self, body=None):
        self._b = body
        self.headers = {'X-Requested-With': 'm3u-dashboard'}
        self.host = '127.0.0.1:8080'
        self.match_info = {}

    async def json(self):
        return self._b


@guard('saved files')
async def saved_files():
    print("\n5. Saved files: old format loads, new format round-trips")
    # down_channels.json as the old code wrote it: naive local times.
    set_now(utc(2027, 11, 7, 12, 0))
    p = fresh_proxy()
    with open('down_channels.json', 'w') as f:
        json.dump({'OLD ONE': {'marked_time': '2027-11-07T01:30:00', 'last_test': '2027-03-14T12:00:00.123456'}}, f)
    p._load_down_channels()
    marked, tested = p.provider_down_channels.get('OLD ONE', (None, None))
    report("old down mark at an ambiguous 01:30 reads as the first one (05:30 UTC)",
           marked is not None and instant(marked) == utc(2027, 11, 7, 5, 30))
    report("old down mark's last test reads as 16:00:00.123456 UTC",
           tested is not None and instant(tested) == utc(2027, 3, 14, 16, 0, 0, 123456))
    status = json.loads((await p.handle_status(None)).text)
    row = next((d for d in status['down_channels'] if d['channel'] == 'OLD ONE'), {})
    report(f"/status down_since is still local wall time without a zone ({row.get('down_since')})",
           row.get('down_since') == '2027-11-07T01:30:00')
    report(f"/status down_minutes is real minutes since 05:30 UTC ({row.get('down_minutes')})",
           row.get('down_minutes') == 6 * 60 + 30)
    p.provider_down_channels.clear()
    # A new mark in the SECOND 01:30 (EST) must come back as that instant.
    set_now(utc(2027, 11, 7, 6, 30))
    p.mark_channel_down('NEW ONE')
    entry = json.load(open('down_channels.json'))['NEW ONE']
    raw, exact = entry.get('marked_time'), entry.get('marked_time_utc')
    # The old format stays (naive local), so a rollback to an earlier build
    # still reads the file; the exact instant is saved beside it.
    report(f"new down mark keeps the old format, local wall time ({raw})",
           raw == '2027-11-07T01:30:00')
    report(f"and the exact instant beside it ({exact})", exact == '2027-11-07T06:30:00+00:00'
           and str(entry.get('last_test_utc', '')).endswith('+00:00'))
    p.provider_down_channels.clear()
    p._load_down_channels()
    back = p.provider_down_channels.get('NEW ONE', (None,))[0]
    report(f"and reads back as the same instant, the second 01:30 ({back})",
           back is not None and instant(back) == utc(2027, 11, 7, 6, 30))
    status = json.loads((await p.handle_status(None)).text)
    row = next((d for d in status['down_channels'] if d['channel'] == 'NEW ONE'), {})
    report(f"/status shows it as local wall time ({row.get('down_since')})",
           row.get('down_since') == '2027-11-07T01:30:00')
    os.remove('down_channels.json')

    # problem_reports.json
    m.LOG_FILE = os.path.join(TMP, 'dst_test.log')
    with open(m.LOG_FILE, 'w', encoding='utf-8') as f:
        f.write("2027-11-01 00:00:00,000 - INFO - oldest line\n")
    with open(p.REPORTS_FILE, 'w', encoding='utf-8') as f:
        json.dump([{'time': '2027-11-06T20:00:00', 'marked': '2027-11-06T20:05:00', 'note': 'old mark'}], f)
    set_now(utc(2027, 11, 7, 6, 30))                 # 01:30 EST, the second one
    p = make_proxy()
    payload = p._reports_payload()
    times = [r['time'] for r in payload['reports']]
    report(f"old marks are listed as before ({times})", times == ['2027-11-06T20:00:00-04:00'])
    r = await p.handle_report_post(Req({'minutes_ago': 0, 'note': 'froze in the repeated hour'}))
    data = json.loads(r.text)
    report(f"a new mark is answered in local wall time ({data.get('report', {}).get('time')})",
           data.get('report', {}).get('time') == '2027-11-07T01:30:00-05:00')
    saved = json.load(open(p.REPORTS_FILE, encoding='utf-8'))
    new = next((e for e in saved if e.get('note') == 'froze in the repeated hour'), {})
    report(f"and saved in the old format, local wall time ({new.get('time')})",
           new.get('time') == '2027-11-07T01:30:00')
    report(f"with the exact instant beside it, the second 01:30 ({new.get('time_utc')})",
           new.get('time_utc') == '2027-11-07T06:30:00+00:00'
           and str(new.get('marked_utc', '')).endswith('+00:00'))
    report("the page never shows the extra fields",
           all(not k.endswith('_utc') for r in p._reports_payload()['reports'] for k in r))
    p2 = make_proxy()
    times = [r['time'] for r in p2._reports_payload()['reports']]
    report(f"after a restart both marks list in local wall time, newest first ({times})",
           times == ['2027-11-07T01:30:00-05:00', '2027-11-06T20:00:00-04:00'])
    r = await p2.handle_report_remove(Req({'time': '2027-11-07T01:30:00', 'note': 'froze in the repeated hour'}))
    left = [e.get('note') for e in json.load(open(p2.REPORTS_FILE, encoding='utf-8'))]
    report(f"a mark can be removed by the time the page shows ({r.status}, {left})",
           r.status == 200 and left == ['old mark'])
    os.remove(p2.REPORTS_FILE)


@guard('what people see')
async def shown():
    print("\n6. What people see is local wall time")
    set_now(utc(2027, 3, 14, 7, 5))                  # 03:05 EDT
    p = fresh_proxy()
    m.LOG_FILE = os.path.join(TMP, 'dst_test.log')
    p._reports = []
    r = await p.handle_report_post(Req({'minutes_ago': 10, 'note': 'across the jump'}))
    data = json.loads(r.text)
    # Ten real minutes before 03:05 EDT is 01:55 EST.
    report(f"'10 minutes ago' across spring forward is 01:55 local ({data.get('report', {}).get('time')})",
           data.get('report', {}).get('time') == '2027-03-14T01:55:00-05:00')
    line = next((l for l in reversed(LOG.lines) if '[REPORT] Problem marked' in l), '')
    report(f"the [REPORT] log line names local wall time ({line})", '01:55' in line)
    if os.path.exists(p.REPORTS_FILE):
        os.remove(p.REPORTS_FILE)
    # The support summary heading is local wall time.
    summ = p._support_summary(Clock.now(), '2027-03-14 01:30:00', '2027-03-14 03:05:00', {}, 0, None, 0,
                              m.Redactor(), {}, [])
    head = next((l for l in summ if l.startswith('Created')), '')
    report(f"export says when it was made in local time ({head})",
           '2027-03-14 03:05:00' in head and 'UTC-04:00' in head)


async def main():
    if os.path.exists('down_channels.json'):
        os.remove('down_channels.json')
    for fn in (spring_active, fall_idle, timers, daily, saved_files, shown):
        await fn()
    m.datetime = REAL_DT
    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if results and all(results) else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
