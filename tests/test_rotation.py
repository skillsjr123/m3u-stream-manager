"""
Rotation tests, modelled on the 2026-09-19 17:12-17:33 log window where eight
consecutive ffmpeg ingests all landed on source 1 while eleven accounts idled.

Verifies:
  1. successive requests rotate across accounts instead of pinning one
  2. a source just used is rested before being handed out again
  3. the mapping still holds for rapid repeat requests
  4. nothing deadlocks when every source is in cooldown

Run from this folder:  python test_rotation.py
Requires aiohttp. Does not touch Emby, the provider, or the real config.
"""
import sys
from datetime import datetime, timedelta

sys.argv = ['test']
import m3u_stream_manager as m


def make_proxy():
    cfg = """
[server]
host = 0.0.0.0
port = 8080
cache_expiry = 300

[emby]
url = http://127.0.0.1:9
api_key = testkey

[sources]
"""
    for i in range(1, 13):
        cfg += f"source{i}_url = \\\\\\\\127.0.0.1\\\\media\\\\LiveTV\\\\src{i}.m3u\nsource{i}_priority = {i}\n"
    with open('test_config_rot.ini', 'w') as f:
        f.write(cfg)
    return m.M3UHLSRedirectProxy('test_config_rot.ini')


def report(label, ok):
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    return ok


def assign(p, stream_key, channel='BIG TEN NETWORK HD', ip='127.0.0.1'):
    """The source-selection half of handle_hls_playlist, without the HTTP layer."""
    if p._mapping_is_fresh(stream_key):
        return p.get_source_by_priority(p.stream_source_map[stream_key])
    if stream_key in p.stream_source_map:
        del p.stream_source_map[stream_key]
        p.stream_assign_time.pop(stream_key, None)
    src = p._get_next_available_source(exclude_priorities=set())
    if not src:
        return None
    p.stream_source_map[stream_key] = src.priority
    p.stream_assign_time[stream_key] = m.utcnow()
    return src


def age_everything(p, seconds):
    """Pretend `seconds` elapsed for mappings and cooldowns."""
    delta = timedelta(seconds=seconds)
    for k in p.stream_assign_time:
        p.stream_assign_time[k] -= delta
    for s in p.sources:
        if s.last_assigned:
            s.last_assigned -= delta


def main():
    results = []
    KEY = '127.0.0.1:BIG TEN NETWORK HD'

    # ---------------------------------------------------------------
    print("\nTest 1: eight restarts over ~20 min rotate instead of pinning source 1")
    print("  log evidence: ffmpeg ingests at 17:12,17:14,17:15,17:18,17:23,17:27,17:29,17:30")
    p = make_proxy()
    gaps = [0, 120, 65, 156, 322, 220, 106, 92]   # real gaps from the log
    picked = []
    for g in gaps:
        if g:
            age_everything(p, g)
        s = assign(p, KEY)
        picked.append(s.priority)
    print(f"  sources used: {picked}")
    results.append(report("more than one source used", len(set(picked)) > 1))
    results.append(report("at least 6 distinct accounts over 8 restarts",
                          len(set(picked)) >= 6))
    results.append(report("source 1 not used more than twice",
                          picked.count(1) <= 2))

    # ---------------------------------------------------------------
    print("\nTest 2: a source just used is not handed straight back")
    p = make_proxy()
    first = assign(p, KEY)
    age_everything(p, m.FailoverTuning.source_map_ttl + 5)   # mapping expires, cooldown still on
    second = assign(p, KEY)
    results.append(report("different source after mapping expiry",
                          second.priority != first.priority))
    results.append(report("first source still resting", first.in_cooldown()))
    age_everything(p, m.FailoverTuning.source_cooldown + 5)
    results.append(report("first source rested and reusable", not first.in_cooldown()))

    # ---------------------------------------------------------------
    print("\nTest 3: rapid repeat requests keep the same source")
    p = make_proxy()
    a = assign(p, KEY)
    age_everything(p, 20)
    b = assign(p, KEY)
    results.append(report("same source within the TTL", a.priority == b.priority))
    results.append(report("mapping reported fresh", p._mapping_is_fresh(KEY)))

    # ---------------------------------------------------------------
    print("\nTest 4: every source in cooldown still serves a stream")
    p = make_proxy()
    for s in p.sources:
        s.mark_assigned()
    got = p._get_next_available_source(exclude_priorities=set())
    results.append(report("a source is still returned", got is not None))
    results.append(report("no exception, no 503 path", got is not None and got.priority in range(1, 13)))

    # ---------------------------------------------------------------
    print("\nTest 5: twelve back-to-back tunes use twelve different accounts")
    p = make_proxy()
    used = []
    for i in range(12):
        s = assign(p, f'127.0.0.1:CHANNEL {i}')
        used.append(s.priority)
    print(f"  sources used: {used}")
    results.append(report("all twelve accounts used exactly once",
                          sorted(used) == list(range(1, 13))))

    # ---------------------------------------------------------------
    print("\nTest 6: cooldown does not leak across a failover release")
    p = make_proxy()
    key2 = '127.0.0.1:TNT HD'
    s1 = assign(p, key2)
    p.stream_assign_time.pop(key2, None)
    p.stream_source_map.pop(key2, None)
    s2 = assign(p, key2)
    results.append(report("failover retry avoids the account just used",
                          s2.priority != s1.priority))

    print(f"\n{sum(results)}/{len(results)} passed")
    return 0 if all(results) else 1


sys.exit(main())
