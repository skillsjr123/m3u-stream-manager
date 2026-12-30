#!/usr/bin/env python3
"""
M3U HLS Redirect Proxy with Emby Integration and Automatic Failover

This proxy provides reliable IPTV streaming with automatic source switching:
- Redirects Emby to fresh provider HLS URLs
- Monitors Emby playback state to detect stream failures
- Automatically switches to next source when failures detected
- Native HLS streaming preserved - no conversion to MPEG-TS

Flow:
1. Emby requests: /stream/XXX.m3u8
2. Proxy fetches fresh M3U from provider to get current HLS URL
3. Proxy redirects (302) Emby to that HLS URL
4. Emby fetches playlist and segments directly from provider
5. Proxy monitors Emby sessions - if stream fails, clears source mapping
6. On next request, Emby gets redirected to a different source

Failover triggers:
- Stream stops unexpectedly within 30 seconds of starting (likely failed)
- Emby reports playback error state
- Stream disappears from Emby sessions without user action

Requires config.ini with [emby] section for stream tracking and failover.
"""

import asyncio
import base64
import bisect
import configparser
import gzip
import hashlib
import hmac
import io
import ipaddress
import itertools
import json
import logging
import math
import os
import platform
import re
import secrets
import shutil
import smtplib
import ssl
import struct
import sys
import tempfile
import time
import urllib.parse
import zipfile
from collections import Counter, OrderedDict, defaultdict, deque
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple
from dataclasses import dataclass, field
from enum import Enum
from email.message import EmailMessage
from email.utils import formataddr, formatdate, make_msgid

import aiohttp
from aiohttp import web


def _err(e: BaseException, limit: int = 200) -> str:
    """
    An exception, short enough to log.

    repr() of a decode error carries the entire undecodable body. When the
    provider's accounts expired (late Nov 2026) every playlist request came back
    as binary, and logging {e!r} wrote a megabyte per line until the log reached
    369 MB of escaped bytes.
    """
    text = str(e) or repr(e)
    if len(text) > limit:
        text = text[:limit] + '...'
    return f"{type(e).__name__}: {text}"

# Configure logging. The file rotates by size: unrotated, it reached 369 MB
# once (see _err). Size and backup count come from [logging] in config.ini and
# can be changed live from the dashboard; these are the defaults until the
# config is read.
LOG_FILE = 'm3u_manager.log'
# A log line that starts a new entry; lines without it continue the one before.
LOG_LINE_TS = re.compile(r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d')
LOG_DEFAULT_MAX_MB = 10
LOG_DEFAULT_BACKUPS = 5
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        RotatingFileHandler(LOG_FILE, maxBytes=LOG_DEFAULT_MAX_MB * 1024 * 1024,
                            backupCount=LOG_DEFAULT_BACKUPS, encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)


class FailoverTuning:
    """
    Failure-detection tuning. Overridable from config.ini [failover].

    Background: in redirect mode the proxy never sees the media stream. The only
    health signal is whether Emby reports the channel in /emby/Sessions. Emby
    drops ChannelName from NowPlayingItem during EPG program transitions and
    internal transcode restarts, so short gaps are normal and must NOT be
    treated as stream failures.
    """
    poll_interval = 5                  # seconds between Emby session polls
    missing_polls_before_failover = 12  # 12 * 5s = 60s of absence before acting
    blip_polls = 6                     # absences shorter than this are blips
    never_started_seconds = 90         # was 30; Emby needs time to report a tune
    failover_hold_seconds = 300        # hold the old account this long after failover
    ghost_confirm_timeout = 180        # was 60; confirmed stream unseen this long = ended
    ghost_unconfirmed_timeout = 120    # was 45; never-confirmed stream this old = ghost
    source_map_ttl = 30                # a stream's source assignment expires after this
    source_cooldown = 180              # a source just handed out is skipped for this long
    # Serve the media playlist ourselves instead of 302-ing Emby to the provider.
    # This is what lets the proxy SEE a failure and rotate accounts underneath a
    # running ffmpeg, with no restart and no re-tune. Set false for the old
    # redirect behaviour.
    serve_playlist = 1
    playlist_fetch_retries = 2         # immediate retries before touching the token
    playlist_rotate_after = 2          # failed attempts on an account before rotating
    playlist_stale_seconds = 90        # serve the last good playlist for this long
    # Seconds for a provider request. The portal normally answers in ~0.3s, so
    # this only matters when it hangs. Dropped from 10 to 6 on 2026-09-23: a
    # hanging edge node made every tune-in walk five accounts at 10s each, so a
    # viewer spun for ~55s before getting the placeholder.
    playlist_timeout = 6
    # Rotation rate limiting. Without these, one bad reload swept every account
    # inside a second, which the provider answered with HTTP 888 across the
    # board - a stampede we caused ourselves.
    rotation_min_interval = 25         # seconds between rotations for one channel
    rotation_max_per_request = 2       # accounts to try in a single reload
    # Starvation detection. Segments bypass the proxy, so a provider that keeps
    # serving the playlist but trickles segment data is invisible to it - that
    # is how CBS 62 died on 2026-09-20 after 3h on one account with no errors
    # anywhere. ffmpeg only reloads the playlist between segments, so when
    # segment downloads crawl, the reloads stretch out. A reload gap this long
    # while Emby still shows someone watching means the ingest is starving.
    # Raised from 30 to 60 on 2026-09-22: an ingest running behind the live
    # edge grabs several segments from one playlist and legitimately does not
    # reload for ~30s, which fired a pointless switch on MSNBC at 21:12.
    starvation_gap_seconds = 60
    # A feed that brings less than this share of real time over 90 s is slow:
    # viewers buffer though nothing fails. Say so, and try one other account.
    # 0 disables.
    slow_feed_percent = 75
    # Proactive rotation. Mid-stream switches are invisible to viewers, so move
    # a channel to a fresh account after this long on one, before the account
    # has a chance to degrade. 0 disables.
    proactive_rotate_minutes = 120
    # Global portal backoff. When several DIFFERENT accounts are refused within
    # a few seconds, the provider is refusing our IP, not those accounts, and
    # rotating just makes more portal requests during the window where request
    # volume is the suspected cause. Observed 2026-09-20 10:38: source 5, 6, 7
    # and 8 all refused inside 45s, fresh idle accounts included.
    portal_backoff_sources = 3         # distinct accounts refused...
    portal_backoff_window = 10         # ...within this many seconds = IP-level
    portal_backoff_seconds = 30        # stop touching the portal for this long
    # Transport failures (timeouts, DNS, resets) get their own, wider window. A
    # hang is never account-specific, and each one burns a full playlist_timeout,
    # so failures on different accounts land too far apart to fit the refusal
    # window above. On 2026-09-23 sources 1-4 all timed out on one tune-in and
    # the refusal detector never fired, so every tune-in walked the whole list.
    transport_backoff_sources = 2      # distinct accounts hanging...
    transport_backoff_window = 60      # ...within this many seconds = upstream down
    # HTTP 888 is the provider's explicit "too many requests" code. It is a
    # statement about our IP's request rate, never about an account, so one is
    # proof enough - probing two more accounts to confirm just adds to the rate
    # that caused it.
    #
    # Rate-limit backoff is half-open rather than a fixed pause: portal requests
    # stop for this long, then exactly ONE is allowed through as a trial. If it
    # succeeds the backoff clears at once; if it is refused again, another short
    # pause. That matters because a viewer whose channel will not start just
    # backs out and tries again, over and over - with a half-open window their
    # next attempt IS the trial, so they get in as soon as the provider lets up
    # instead of waiting out a timer. Worst case this is 6 portal requests a
    # minute, far below the burst that provokes the limit.
    rate_limit_probe_interval = 10
    # Absolute ceiling on a rate-limit backoff. However the probing goes, after
    # this long the proxy resumes normal operation rather than staying shut.
    # On 2026-10-01 a stuck flag blocked every new tune-in for 3h40m while the
    # provider was answering fine; a backoff that cannot expire is worse than
    # one that lifts too early.
    rate_limit_max_seconds = 120
    # How long the last good playlist may be served when the failures are
    # HANGS rather than refusals. A refused account's segments are dead, so a
    # stale playlist is poison and the 90s limit above applies. A hung portal
    # says nothing about the segments: on 2026-10-04 the portal timed out on
    # every account for hours while TBS played for nearly three hours straight
    # on a cached edge URL. Ending those ingests at 90s just put viewers into a
    # restart loop (black screen, spinner, repeat) while the edge was fine.
    playlist_stale_seconds_hang = 300
    # Failing reloads a channel gets before its ingest is ended. The first
    # failure buys one more reload (~10s) on the last good playlist instead of
    # an immediate ENDLIST. On 2026-10-05 17:13 a 27-second-old MSNBC ingest -
    # one successful fetch behind it - was ended by a single bad round, and the
    # channel was serving again a minute later. Brief refusals are common
    # enough that one reload of patience is worth the ~10s it costs.
    endlist_grace_rounds = 1
    # How long a playing stream rides out REFUSALS (on every account tried)
    # before the proxy ends it. The new provider (Dec 2026) answers HTTP 407 in
    # short bursts across several accounts at once, including accounts idle
    # all evening, and a few seconds to a minute later the same channel works
    # again. Ending the stream at the first burst is the worst outcome: since
    # the provider switch, a Roku whose stream is ended sits at 33% and never
    # recovers (Discovery, 2026-12-01 and 12-02 21:41). Holding the last good
    # playlist freezes the picture briefly, then either a fresh account answers
    # and playback continues, or the hold runs out and the stream ends as
    # before. Comfortably longer than portal_backoff_seconds so at least one
    # fresh attempt happens after the pause. 0 ends the stream immediately.
    refusal_hold_seconds = 45
    # While a channel is on hold its own account is asked again this often,
    # even during a portal backoff. Both holds in the Dec 15 and Dec 16
    # exports ended seconds after the 30s backoff did: the provider had been
    # back for a while and nobody asked.
    hold_probe_seconds = 8
    # Once one account has not answered in a round, the portal is struggling:
    # the next accounts get this long instead of the full playlist_timeout,
    # so three hangs cost about 8s before the hold rather than 12s.
    resolve_timeout_after_hang = 2.0
    # A refusal on a playing stream is first answered with a fresh token on
    # the same account. Each fresh token starts a new session at the provider,
    # which restarts the feed, and media servers handle that badly: on
    # 2026-12-13 NBC 4 was refused on source 6 at 20:17, 20:23 and 20:35, and
    # the restarts stalled a Roku (timestamps jumped back 350s) and then
    # crashed Emby's hardware transcode. If the same account refuses again
    # within this many minutes of a fresh token, move to another account
    # instead. 0 keeps the old behaviour.
    refusal_repeat_minutes = 30
    # When the feed restarts (account switch, or a fresh token that starts a
    # new provider session), keep segment numbering continuous and mark the
    # break with #EXT-X-DISCONTINUITY instead of handing the media server a
    # playlist that has gone back to sequence 0.
    mark_feed_restarts = 1
    # With mark_feed_restarts: pass every segment through the proxy and, when
    # the provider restarts a feed with its clock back at 0, shift the new
    # feed's timestamps so they carry on from where the old feed stopped. The
    # media server's own ffmpeg keeps the original timestamps (-copyts), so
    # without this the player sees the video clock jump (on 2026-12-14 a Roku
    # was handed a jump from 0:11:30 to 22:01:13).
    smooth_timestamps = 1
    # While a playing channel is on hold, send the media server a short
    # "Reconnecting" card instead of the same stale playlist, which froze the
    # picture (47s on ABC 13, 2026-12-16 07:45). The card is made to match the
    # channel and its clock carries on from the live picture, so to the media
    # server it is just another feed restart. Needs smooth_timestamps.
    hold_card = 1
    # A proxied segment download that sends nothing for this many seconds is
    # given up and tried once more at once. On 2026-12-14 the provider stalled
    # mid-segment three times in 15 minutes; each wait ran the full 30s limit
    # and froze the stream for about 40s. A retry usually arrives at once.
    # 0 = old behaviour (wait up to 30s, no retry).
    segment_stall_seconds = 8
    # Consecutive placeholder responses before a channel is marked down at the
    # provider. Raised from 3 on 2026-10-05: MSNBC was marked down twice in
    # five minutes while someone was actively re-tuning it, and each mark costs
    # every viewer on the channel a kill and a placeholder round.
    # A channel marked down serves the "channel unavailable" clip to new
    # tune-ins straight away instead of walking every account, which is both
    # faster for the viewer and far less portal load.
    serve_down_after = 5
    # Check that a playlist's SEGMENTS are actually served before handing the
    # playlist to Emby. The proxy only ever sees playlists; segments go straight
    # from Emby to the provider's edge. On 2026-10-29 from 07:15 to 09:41 the
    # portal handed out good playlists on six different accounts while the edge
    # refused every segment in them (404, X-Panel-Reason AUTH_BAD_CREDENTIALS).
    # The proxy reported success throughout; Emby retried for ~50s per tune-in
    # and gave up, over and over. One small request per new edge URL closes
    # that blind spot: a refused segment is treated exactly like a refused
    # playlist, so the usual rotation and down-marking take over. 0 disables.
    segment_probe = 1
    # A verified edge URL is re-checked this often, so segment refusal that
    # starts mid-stream is caught and rotated around instead of starving the
    # ingest. One request per stream per interval.
    segment_probe_recheck_seconds = 300
    # Some channels send HE-AAC audio whose header says "AAC Main" although no
    # Main-only feature is used. Roku cannot direct-play AAC Main, so every
    # such tune-in failed twice before Emby fell back to a full transcode
    # (~20s of spinner and black, measured 2026-12-12). When on, the proxy
    # checks each channel's audio once and, for those channels only, passes
    # the segments through itself with the two profile bits corrected. Audio
    # and video bytes are otherwise untouched. 0 disables.
    audio_fix = 1
    # How often a down channel is retested, and how many are tested per pass.
    # A retest is one portal request, so a handful of down channels at 10s
    # each is still a trickle - but the batch cap keeps a long down-list from
    # becoming its own burst. Retests are skipped entirely during a backoff.
    down_retest_seconds = 10
    down_retest_batch = 2
    # Seconds between each account's M3U pull when refreshing the channel
    # cache. Twelve full-catalogue fetches fired inside half a second is the
    # single biggest burst this proxy makes, and both 2026-09-23 incidents
    # began within seconds of a refresh.
    cache_refresh_stagger = 1
    # When a channel's ingest has to be ended, also kill Emby's own transcode
    # for the clients watching it. Ending our ingest alone is not enough: Emby
    # keeps answering the client's playlist requests from a transcode directory
    # whose ffmpeg has exited, so the viewer sees a spinner and nothing else.
    # On 2026-09-24 that left CINEMAX spinning for 203s while the client polled
    # ~30x a minute, until someone re-selected the channel by hand.
    #
    # This kills the encoding rather than sending a Stop playstate command,
    # because a Stop is pushed to the client and the Roku reports
    # SupportsRemoteControl=False - it simply ignores it. Killing the encoding
    # needs no cooperation, and in testing the Roku noticed immediately and
    # restarted playback by itself. Set 0 to leave Emby alone.
    kill_emby_transcode = 1
    # How long a reload waits for another reload of the same channel to finish
    # before giving up and serving the last good playlist. Without this, one
    # request stuck in a long chain of timeouts queues every other ingest on
    # that channel behind it.
    lock_wait_seconds = 2
    # Zombie ingest detection. An orphaned ffmpeg keeps reloading forever, so
    # cleanup releases the stream and the next reload instantly recreates it.
    # Serving one playlist with #EXT-X-ENDLIST makes that ffmpeg exit cleanly.
    zombie_resurrect_window = 30       # a start this soon after cleanup counts
    zombie_endlist_after = 2           # resurrections (new STARTs) before ENDLIST
    # Failure probing. When the serving account fails, try up to this many
    # other accounts straight away and commit to the first that actually serves
    # a playlist. Committing blindly to one candidate and then waiting out
    # rotation_min_interval is what froze FX HD for Aaron on 2026-09-21 20:48:
    # source 5 was individually bad and source 6 would have worked instantly.
    failure_probe_accounts = 3
    # Idle release. A channel that gets no playlist reloads for this long has no
    # ingest pulling from the provider, whatever Emby says. Release its account
    # so it is not billed or blocked. On 2026-09-21 a paused TV held source 4
    # for ~11 hours with nothing pulling, and marked it at the watch-time cap.
    idle_release_minutes = 5
    # Request coalescing. Concurrent reloads for one channel are serialised, and
    # a request that had to wait reuses the playlist the other one just fetched
    # if it is this fresh. Without the lock two reloads that arrive together on
    # a failed account each ran their own probe and rotated the channel twice
    # in 116ms (MSNBC, 2026-09-22 11:17:34).
    request_coalesce_seconds = 3

    KEYS = ('poll_interval', 'missing_polls_before_failover', 'blip_polls',
            'never_started_seconds', 'failover_hold_seconds',
            'ghost_confirm_timeout', 'ghost_unconfirmed_timeout',
            'source_map_ttl', 'source_cooldown',
            'serve_playlist', 'playlist_fetch_retries', 'playlist_rotate_after',
            'playlist_stale_seconds', 'playlist_timeout',
            'rotation_min_interval', 'rotation_max_per_request',
            'portal_backoff_sources', 'portal_backoff_window',
            'portal_backoff_seconds',
            'zombie_resurrect_window', 'zombie_endlist_after',
            'starvation_gap_seconds', 'slow_feed_percent', 'proactive_rotate_minutes',
            'failure_probe_accounts', 'idle_release_minutes',
            'request_coalesce_seconds', 'transport_backoff_sources',
            'transport_backoff_window', 'lock_wait_seconds',
            'rate_limit_probe_interval', 'rate_limit_max_seconds',
            'playlist_stale_seconds_hang', 'endlist_grace_rounds',
            'refusal_hold_seconds', 'refusal_repeat_minutes', 'mark_feed_restarts',
            'smooth_timestamps', 'hold_card', 'segment_stall_seconds',
            'segment_probe', 'segment_probe_recheck_seconds', 'audio_fix',
            'serve_down_after',
            'down_retest_seconds', 'down_retest_batch',
            'cache_refresh_stagger', 'kill_emby_transcode')

    @classmethod
    def load(cls, config):
        if not config.has_section('failover'):
            return
        for name in cls.KEYS:
            if config.has_option('failover', name):
                try:
                    setattr(cls, name, config.getint('failover', name))
                except (ValueError, configparser.Error):
                    raw = config.get('failover', name, raw=True)
                    logger.warning(f"[failover] {name} = {raw!r} is not a whole number; using {getattr(cls, name)}")
        logger.info(f"Failover tuning: failover after "
                    f"{cls.missing_polls_before_failover * cls.poll_interval}s absent, "
                    f"never-started at {cls.never_started_seconds}s, "
                    f"source held {cls.failover_hold_seconds}s after failover")
        logger.info(f"Source rotation: assignment expires after {cls.source_map_ttl}s, "
                    f"a used source rests {cls.source_cooldown}s before reuse")
        logger.info(f"Playlist mode: {'PROXY-SERVED (live rotation)' if cls.serve_playlist else 'REDIRECT (legacy)'}")


# Code defaults, captured before config.ini overrides them, so the dashboard can
# show what each setting falls back to.
FAILOVER_DEFAULTS = {name: getattr(FailoverTuning, name) for name in FailoverTuning.KEYS}


PAGE_TEXT_MAX = 8192      # of a page's code; the message is at the top, and the rest only costs time


def page_text(body: Optional[str]) -> str:
    """The words on a page a provider sent in place of a playlist."""
    text = re.sub(r'(?is)<(script|style)\b.*?</\1>', ' ', (body or '')[:PAGE_TEXT_MAX])
    return ' '.join(re.sub(r'<[^<>]*>', ' ', text).split()) or '(empty response)'


class ProviderResponses:
    """
    What a provider's answer MEANS. Overridable from config.ini [provider].

    Providers do not agree on status codes. The provider used until late Nov
    2026 refused accounts with 403 and rate limited with its own 888; the one
    since Dec 2026 refuses with 407 and has also sent 509, 5xx, and 200
    responses whose body is just "FAILED TO CONNECT". Hardcoding any of those
    breaks on the next provider, so each code is mapped to a meaning here:

      refused         the account said no. Rotate to another account; several
                      accounts refusing together means the IP is refused.
      rate_limit      we are asking too often. Pause the portal for everyone
                      (half-open backoff) without blaming any account.
      provider_error  the provider's own side failed. Treated like a hang: the
                      account is not blamed, the last good playlist is kept
                      longer, and the channel is not marked down for it.

    Codes in no list get other_codes. The defaults reproduce the behaviour
    before this was configurable: everything except a rate limit counts as a
    refusal.
    """
    MEANINGS = {
        'refused': 'account refused',
        'rate_limit': 'rate limited',
        'provider_error': 'provider-side error',
        'hang': 'no answer',
    }
    refused_codes = frozenset({403, 407})
    rate_limit_codes = frozenset({429, 888})
    provider_error_codes = frozenset()
    other_codes = 'refused'
    provider_error_text: Tuple[str, ...] = ()

    @classmethod
    def classify(cls, status: int) -> str:
        """Meaning of a non-success HTTP status. 0 is a transport failure."""
        if status == 0:
            return 'hang'
        if status in cls.rate_limit_codes:
            return 'rate_limit'
        if status in cls.provider_error_codes:
            return 'provider_error'
        if status in cls.refused_codes:
            return 'refused'
        return cls.other_codes

    @classmethod
    def classify_body(cls, body: Optional[str]) -> str:
        """Meaning of a 200 response that is not a playlist."""
        # As it was sent, and as the Provider responses helper shows it: a
        # phrase suggested there must match the page it came from.
        text = (body or '').lower() + '\n' + page_text(body).lower()
        if any(p.lower() in text for p in cls.provider_error_text):
            return 'provider_error'
        return 'refused'

    @classmethod
    def describe(cls, status: int) -> str:
        return cls.MEANINGS.get(cls.classify(status), 'unknown')


def parse_codes(value: str) -> frozenset:
    """'403, 407' -> {403, 407}. Raises ValueError on anything else."""
    codes = set()
    for part in re.split(r'[,\s]+', (value or '').strip()):
        if not part:
            continue
        if not part.isdigit() or not 100 <= int(part) <= 999:
            raise ValueError(f'"{part}" is not an HTTP status code (100 to 999)')
        codes.add(int(part))
    return frozenset(codes)


def format_codes(codes) -> str:
    return ', '.join(str(c) for c in sorted(codes))


def parse_phrases(value: str) -> Tuple[str, ...]:
    """'FAILED TO CONNECT | Offline' -> ('FAILED TO CONNECT', 'Offline')."""
    phrases = []
    for part in (value or '').split('|'):
        part = part.strip()
        if not part:
            continue
        if len(part) > 100:
            raise ValueError('Each phrase must be 100 characters or fewer')
        if part not in phrases:
            phrases.append(part)
    if len(phrases) > 20:
        raise ValueError('20 phrases at most')
    return tuple(phrases)


# ---------------------------------------------------------------------------
# What the provider actually sends
#
# Status codes mean different things at different providers, and a newcomer
# cannot be expected to know that 407 means "account refused" at one of them.
# This watches every failed provider response and what happened around it,
# and suggests a meaning from the behaviour, never from the number alone:
#   - one account fails while other accounts keep working -> the account
#   - several accounts fail with it within seconds        -> the connection
#     or the provider as a whole (5xx: provider-side error; 429: rate limit)
# Suggestions are only shown; nothing changes until the user applies one.
# ---------------------------------------------------------------------------

class TsProgram:
    """The program and track numbers of an MPEG-TS segment, from its PAT and PMT."""
    VIDEO_TYPES = frozenset({0x01, 0x02, 0x10, 0x1B, 0x24})
    AUDIO_TYPES = frozenset({0x03, 0x04, 0x0F, 0x11, 0x81, 0x87})

    @staticmethod
    def _section(pkt: bytes) -> Optional[bytes]:
        afc = (pkt[3] >> 4) & 3
        if afc not in (1, 3):
            return None
        p = 4 if afc == 1 else 5 + pkt[4]
        if p >= len(pkt):
            return None
        p += 1 + pkt[p]                       # pointer field
        return pkt[p:] if p < len(pkt) else None

    @classmethod
    def parse(cls, data: bytes) -> Optional[dict]:
        """{program, pmt_pid, video_pid, video_type, audio_pid, audio_type}, or None."""
        pmt_pid = program = None
        for off in range(0, len(data) - 187, 188):
            pk = data[off:off + 188]
            if pk[0] != 0x47 or not pk[1] & 0x40:
                continue
            pid = ((pk[1] & 0x1F) << 8) | pk[2]
            t = cls._section(pk)
            if t is None or len(t) < 12:
                continue
            length = ((t[1] & 0x0F) << 8) | t[2]
            end = min(len(t), 3 + length - 4)
            if pid == 0 and t[0] == 0 and pmt_pid is None:
                for i in range(8, end - 3, 4):
                    num = (t[i] << 8) | t[i + 1]
                    if num:
                        program, pmt_pid = num, ((t[i + 2] & 0x1F) << 8) | t[i + 3]
                        break
            elif pmt_pid is not None and pid == pmt_pid and t[0] == 2:
                out = {'program': program, 'pmt_pid': pmt_pid, 'video_pid': None,
                       'video_type': None, 'audio_pid': None, 'audio_type': None}
                j = 12 + (((t[10] & 0x0F) << 8) | t[11])
                while j + 5 <= end:
                    st, epid = t[j], ((t[j + 1] & 0x1F) << 8) | t[j + 2]
                    if st in cls.VIDEO_TYPES and out['video_pid'] is None:
                        out['video_pid'], out['video_type'] = epid, st
                    elif st in cls.AUDIO_TYPES and out['audio_pid'] is None:
                        out['audio_pid'], out['audio_type'] = epid, st
                    j += 5 + (((t[j + 3] & 0x0F) << 8) | t[j + 4])
                return out
        return None


class ProxyBridge:
    """The reconnecting card's playlist shape."""
    LEAD = 2          # card segments offered at once, so the player has picture straight away
    WINDOW = 8        # most segments in a card playlist
    CACHE = 24        # card formats kept in memory


class TsTime:
    """
    Read and shift the 90 kHz clock of an MPEG-TS segment: PES PTS/DTS and the
    adaptation-field PCR. Shifting keeps every value modulo 2^33, as the
    format does, and touches nothing else.
    """
    TS = 188
    WRAP = 1 << 33

    @staticmethod
    def _get(b, i):
        return ((((b[i] >> 1) & 7) << 30) | (b[i + 1] << 22) | ((b[i + 2] >> 1) << 15)
                | (b[i + 3] << 7) | (b[i + 4] >> 1))

    @staticmethod
    def _put(b, i, v):
        b[i] = (b[i] & 0xF1) | (((v >> 30) & 7) << 1)
        b[i + 1] = (v >> 22) & 0xFF
        b[i + 2] = (((v >> 15) & 0x7F) << 1) | 1
        b[i + 3] = (v >> 7) & 0xFF
        b[i + 4] = ((v & 0x7F) << 1) | 1

    @classmethod
    def _walk(cls, buf):
        """Yield (pes_header_offset or None, pcr_offset or None, end of packet) per packet."""
        off = buf.find(b'\x47')
        n = len(buf)
        while 0 <= off and off + cls.TS <= n:
            if buf[off] != 0x47:
                off = buf.find(b'\x47', off + 1)
                continue
            b1, b3 = buf[off + 1], buf[off + 3]
            afc = (b3 >> 4) & 3
            p = off + 4
            pcr = None
            if afc in (2, 3):
                alen = buf[p]
                if alen and p + 7 <= off + cls.TS and buf[p + 1] & 0x10:
                    pcr = p + 2
                p += 1 + alen
            pes = None
            if b1 & 0x40 and afc in (1, 3) and p + 14 <= off + cls.TS \
                    and buf[p] == 0 and buf[p + 1] == 0 and buf[p + 2] == 1 \
                    and (buf[p + 3] == 0xBD or 0xC0 <= buf[p + 3] <= 0xEF):
                pes = p
            yield pes, pcr, off + cls.TS
            off += cls.TS

    @classmethod
    def scan(cls, buf):
        """(earliest PTS/DTS, latest PTS, video frame step) in ticks; None when none."""
        w, half = cls.WRAP, cls.WRAP // 2
        ref = None
        lo_d = hi_d = 0
        video = []
        for pes, _, end in cls._walk(buf):
            if pes is None:
                continue
            flags = buf[pes + 7] >> 6
            if flags not in (2, 3):
                continue
            pts = cls._get(buf, pes + 9)
            dts = cls._get(buf, pes + 14) if flags == 3 and pes + 19 <= end else pts
            if ref is None:
                ref = dts
            # Distances from the first value, signed, so a wrap inside the
            # segment does not confuse earliest and latest.
            dd = (dts - ref + half) % w - half
            dp = (pts - ref + half) % w - half
            lo_d = min(lo_d, dd, dp)
            hi_d = max(hi_d, dp)
            if 0xE0 <= buf[pes + 3] <= 0xEF:
                video.append(dp)
        if ref is None:
            return None, None, None
        step = None
        if len(video) > 1:
            v = sorted(set(video))
            gaps = [y - x for x, y in zip(v, v[1:]) if 0 < y - x < 90000]
            step = min(gaps) if gaps else None
        return (ref + lo_d) % w, (ref + hi_d) % w, step

    @classmethod
    def shift(cls, buf, offset):
        """A copy of buf with every timestamp moved by offset ticks."""
        if not offset:
            return buf
        out = bytearray(buf)
        w = cls.WRAP
        for pes, pcr, end in cls._walk(buf):
            if pcr is not None:
                b = out
                base = (b[pcr] << 25) | (b[pcr + 1] << 17) | (b[pcr + 2] << 9) | (b[pcr + 3] << 1) | (b[pcr + 4] >> 7)
                base = (base + offset) % w
                b[pcr] = (base >> 25) & 0xFF
                b[pcr + 1] = (base >> 17) & 0xFF
                b[pcr + 2] = (base >> 9) & 0xFF
                b[pcr + 3] = (base >> 1) & 0xFF
                b[pcr + 4] = ((base & 1) << 7) | (b[pcr + 4] & 0x7F)
            if pes is not None:
                flags = out[pes + 7] >> 6
                if flags in (2, 3):
                    cls._put(out, pes + 9, (cls._get(out, pes + 9) + offset) % w)
                    if flags == 3 and pes + 19 <= end:
                        cls._put(out, pes + 14, (cls._get(out, pes + 14) + offset) % w)
        return bytes(out)


class AdtsRelabel:
    """
    AAC "Main" -> AAC-LC relabel inside an MPEG-TS segment, without re-encoding.

    An ADTS frame tagged Main is valid AAC-LC when it uses no Main-only tool;
    the only one a frame can switch on is prediction (predictor_data_present).
    If no frame uses it, setting the two profile bits in each ADTS header to
    LC gives the same audio with a label every decoder accepts.
    """
    TS = 188

    class _Bits:
        def __init__(self, data, pos=0):
            self.d, self.p = data, pos * 8

        def get(self, n):
            v = 0
            for _ in range(n):
                v = (v << 1) | ((self.d[self.p >> 3] >> (7 - (self.p & 7))) & 1)
                self.p += 1
            return v

    @classmethod
    def _packets(cls, buf):
        off = buf.find(b'\x47')
        while 0 <= off and off + cls.TS <= len(buf):
            if buf[off] != 0x47:
                off = buf.find(b'\x47', off + 1)
                continue
            yield off
            off += cls.TS

    @staticmethod
    def _payload(buf, off):
        b1, b2, b3 = buf[off + 1], buf[off + 2], buf[off + 3]
        pid, pusi, afc, p = ((b1 & 0x1F) << 8) | b2, bool(b1 & 0x40), (b3 >> 4) & 3, off + 4
        if afc in (2, 3):
            p += 1 + buf[p]
        return pid, pusi, (p if afc in (1, 3) else None)

    @classmethod
    def _audio_pids(cls, buf):
        pmts, audio = set(), set()
        for off in cls._packets(buf):
            pid, pusi, p = cls._payload(buf, off)
            if p is None or not pusi or p >= off + cls.TS:
                continue
            try:
                if pid == 0:
                    p += 1 + buf[p]
                    end = p + 3 + (((buf[p + 1] & 0x0F) << 8) | buf[p + 2]) - 4
                    q = p + 8
                    while q + 4 <= end:
                        if (buf[q] << 8) | buf[q + 1]:
                            pmts.add(((buf[q + 2] & 0x1F) << 8) | buf[q + 3])
                        q += 4
                elif pid in pmts:
                    p += 1 + buf[p]
                    end = p + 3 + (((buf[p + 1] & 0x0F) << 8) | buf[p + 2]) - 4
                    q = p + 12 + (((buf[p + 10] & 0x0F) << 8) | buf[p + 11])
                    while q + 5 <= end:
                        if buf[q] == 0x0F:                      # ADTS AAC
                            audio.add(((buf[q + 1] & 0x1F) << 8) | buf[q + 2])
                        q += 5 + (((buf[q + 3] & 0x0F) << 8) | buf[q + 4])
                    if audio:
                        return audio
            except IndexError:
                continue
        return audio

    @classmethod
    def _pes(cls, buf, pid):
        """Each PES of `pid` as (contiguous ES bytes, [(es_start, file_off, len)])."""
        chunks, skip = None, 0

        def done(ch):
            data, where, total = bytearray(), [], 0
            for o, n in ch:
                where.append((total, o, n))
                data += buf[o:o + n]
                total += n
            return bytes(data), where

        for off in cls._packets(buf):
            p_pid, pusi, p = cls._payload(buf, off)
            if p_pid != pid or p is None:
                continue
            end = off + cls.TS
            if pusi:
                if chunks:
                    yield done(chunks)
                chunks = None
                if p + 9 <= end and buf[p:p + 3] == b'\x00\x00\x01':
                    chunks, skip = [], 9 + buf[p + 8]
                continue_from = p
            else:
                continue_from = p
            if chunks is None:
                continue
            take = continue_from + skip
            skip = max(0, skip - (end - continue_from))
            if take < end:
                chunks.append((take, end - take))
        if chunks:
            yield done(chunks)

    @classmethod
    def _streams(cls, buf, pid):
        """The sound of `pid` as one run of bytes: a frame may start in one PES
        and end in the next."""
        data, where = bytearray(), []
        for part, spots in cls._pes(buf, pid):
            where += [(len(data) + es, o, n) for es, o, n in spots]
            data += part
        if where:
            yield bytes(data), where

    @staticmethod
    def _ics_predicts(br):
        br.get(1)
        seq = br.get(2)
        br.get(1)
        if seq == 2:                                   # eight short windows: never predicted
            return False
        br.get(6)
        return bool(br.get(1))

    @classmethod
    def _frame_predicts(cls, data, start):
        """True/False whether this raw block uses prediction; None if unknown."""
        br = cls._Bits(data, start)
        try:
            for _ in range(4):
                ele = br.get(3)
                if ele in (0, 3):                      # SCE, LFE
                    br.get(4); br.get(8)
                    return cls._ics_predicts(br)
                if ele == 1:                           # CPE
                    br.get(4)
                    if br.get(1):
                        return cls._ics_predicts(br)
                    br.get(8)
                    return True if cls._ics_predicts(br) else None
                if ele == 6:                           # FIL
                    n = br.get(4)
                    if n == 15:
                        n += br.get(8) - 1
                    br.p += 8 * n
                    continue
                if ele == 4:                           # DSE
                    br.get(4)
                    align, n = br.get(1), br.get(8)
                    if n == 255:
                        n += br.get(8)
                    if align:
                        br.p = (br.p + 7) & ~7
                    br.p += 8 * n
                    continue
                return None
        except IndexError:
            return None
        return None

    @classmethod
    def scan(cls, buf, relabel=False):
        """
        Returns (report, data). report counts frames by profile and prediction
        use; data is the relabeled copy when relabel=True and it is safe, else
        the input unchanged.
        """
        rep = {'frames': 0, 'main': 0, 'lc': 0, 'other': 0, 'predicts': 0,
               'unknown': 0, 'crc': 0}
        positions = []

        def header(data, i):
            """Frame length when an ADTS header can start here, else 0."""
            if i + 7 > len(data) or data[i] != 0xFF or (data[i + 1] & 0xF6) != 0xF0 or (data[i + 2] >> 2) & 15 > 12:
                return 0
            n = ((data[i + 3] & 3) << 11) | (data[i + 4] << 3) | (data[i + 5] >> 5)
            return n if n > 7 else 0

        for pid in cls._audio_pids(buf):
            for data, where in cls._streams(buf, pid):
                starts = [w[0] for w in where]
                i, synced = 0, False
                while i + 7 <= len(data):
                    flen = header(data, i)
                    # Searching, not following on: the same bytes turn up inside
                    # sound too, so the next header must be where this one says.
                    if flen and not synced and i + flen + 7 <= len(data) and not header(data, i + flen):
                        flen = 0
                    if not flen:
                        i, synced = i + 1, False
                        continue
                    synced = True
                    profile = data[i + 2] >> 6
                    rep['frames'] += 1
                    rep['main' if profile == 0 else 'lc' if profile == 1 else 'other'] += 1
                    crc = not (data[i + 1] & 1)
                    rep['crc'] += crc
                    if i + flen <= len(data):
                        used = cls._frame_predicts(data, i + (9 if crc else 7))
                        if used is None:
                            rep['unknown'] += 1
                        elif used:
                            rep['predicts'] += 1
                    if profile == 0:
                        es0, o, _ = where[bisect.bisect_right(starts, i + 2) - 1]
                        positions.append(o + (i + 2 - es0))
                    i += flen
        if not relabel or not positions or not cls.safe(rep):
            return rep, buf
        out = bytearray(buf)
        for pos in positions:
            out[pos] = (out[pos] & 0x3F) | 0x40
        return rep, bytes(out)

    @staticmethod
    def safe(rep):
        """Main-labelled audio that provably uses nothing Main-only."""
        return (rep['main'] > 0 and rep['predicts'] == 0 and rep['crc'] == 0
                and rep['unknown'] <= max(1, rep['frames'] // 50))


# ---------------------------------------------------------------------------
# Support export redaction
# ---------------------------------------------------------------------------
# Redaction for the support export.
#
# The export has to be safe to attach to a public GitHub issue without the user
# reading it first, so this works in layers and fails closed:
#
#   1. Exact known secrets (API key, provider user/pass/host, account file names,
#      Emby users and devices) are replaced first. The proxy knows the real
#      values, so the most important things never depend on pattern guessing.
#   2. Emby wraps sensitive values in invisible markers: U+200C + 2x U+200D for
#      hosts and IPs, U+200C + 4x U+200D for each URL path segment, closed by
#      U+200C. Marked values are replaced by kind.
#   3. Generic patterns catch what is left: URLs (host pseudonymised, unknown
#      path segments and all query values dropped), public IPs, 32-hex ids and
#      UUIDs, e-mail addresses, internet host names.
#   4. verify() scans the result again. Known secrets left over are fatal; other
#      leftovers make the caller drop the line.
#
# Pseudonyms are consistent across every file in one export (the same viewer is
# ip-2 everywhere), so timelines can still be lined up.
#
# Emby's own log is not redacted line by line: emby_extract() keeps only the
# line types that matter for playback trouble and rebuilds the JSON ones field
# by field. HTTP request lines, which carry nearly all the personal data and
# almost none of the diagnosis, are never copied.

INVISIBLE = re.compile(r'[\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]')
MARKED = re.compile(r'\u200c(\u200d{4}|\u200d{2})([^\u200b-\u200f\u2060-\u206f]{0,300}?)\u200c')
# Any scheme, with an IPv6 host in brackets too.
URL = re.compile(r'\b[a-z][a-z0-9+.-]{1,15}://(?:[^\s"\'<>()\[\]/@]*@)?(?:\[[^\]\s]*\])?[^\s"\'<>()\[\]]*', re.I)
ENCODED_URL = re.compile(r'\b[a-z][a-z0-9+.-]{1,15}%3a%2f%2f[^\s"\'<>&]*', re.I)
# A full stop after an address ends the sentence, not the address.
IPV4 = re.compile(r'(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?!\d|\.\d)')
# Any run of hex digits and colons with at least two colons: short forms
# (2607:fb90::1) included. Candidates are checked with ipaddress before use,
# so clock times (12:30:45) and MAC addresses never count.
IPV6 = re.compile(r'(?<![\w:.])(?=[0-9a-f]*:[0-9a-f]*:)[0-9a-f:]{2,46}(?![\w:])', re.I)
HEX32 = re.compile(r'(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])', re.I)
UUID = re.compile(r'\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b', re.I)
EMAIL = re.compile(r'\b[\w.+-]{1,64}(?:@|%40)[\w-]+(?:\.[\w-]+)+\b', re.I)
TLDS = ('com|net|org|xyz|io|tv|me|info|co|us|uk|ca|de|nl|fr|eu|biz|app|dev|cloud|live|'
        'online|site|top|club|pro|link|stream|one|cc|ru|in|au|br|es|it|pl|se|no|ch|be|at|duckdns|ddns|'
        'cx|to|ws|su|tk|ml|ga|cf|gq|ly|la|vip|lol|fun|icu|rocks|space|website|tech|store|shop|host|'
        'network|digital|media|world|zone|today|cam|xxx|asia|mobi|name|tw|hk|sg|my|ph|vn|kr|jp|cn|ir|'
        'tr|ua|ro|cz|sk|hu|gr|pt|dk|fi|ie|lt|lv|ee|is|mx|ar|cl|pe|ve|za|ng|ke|eg|ae|sa|il|pk|bd|nz|'
        'sbs|gg|pw|life|ai|watch|video|lu|bond|cfd|cyou|beauty|monster|quest|buzz|win|bid|tube|movie|show|'
        'plus|zip|sh|im|st|fm|am|li|rs|bg|hr|si|cy|mt|md|by|kz|ge|ma|tn|dz|th|id|xn--[a-z0-9-]{2,59}')
# Starts are taken once per name, and names are bounded, so a long dotted run
# costs one pass instead of one per dot.
_NAME_START = r'(?<![\w-])(?<!\w\.)'
HOSTNAME = re.compile(_NAME_START + r'(?:[\w-]{1,63}\.){1,12}(?:' + TLDS + r')\b(?![\w-])', re.I)
# Three parts or more, whatever the ending: new endings appear every year.
HOST_ANY = re.compile(_NAME_START + r'(?:[a-z0-9-]{1,63}\.){2,12}[a-z][a-z-]{1,23}(?![\w-]|\.\w)', re.I)
FILE_ENDINGS = frozenset('ts m3u m3u8 txt json log py mp4 mkv avi m4s m4v mov so dll exe ini html xml js css tmp bak '
                         'gz conf srt vtt ass aac ac3 mp3 db lock pid sock yml yaml sql png jpg jpeg svg'.split())
# Names that are also everyday words here. They identify nobody, and replacing
# them everywhere would garble the log (or stop the export on its own wording).
PLAIN_NAMES = frozenset('emby jellyfin plex kodi ffmpeg media server mediaserver private public account accounts user '
                        'users device devices admin viewer proxy live stream streams playlist hls http https test local '
                        'localhost home docker unraid tower main provider source channel channels'.split())
LINE_MAX = 20000               # characters of one line looked at; the rest is cut
_MEDIA_FILE = r'\.(mkv|mp4|m4v|avi|mov|wmv|webm|mpe?g|iso|ts|m2ts|strm|mp3|flac|m4a|srt|ass|sub|nfo|jpe?g|png)\b'
MEDIA_PATH = re.compile(r'(?<![\w:/.%-])(?:[a-z]:\\|\\\\|/)(?:[^/\\\n"<>|]{1,200}[/\\]){1,20}[^/\\\n"<>|]{0,200}?' + _MEDIA_FILE, re.I)
MEDIA_TAG = re.compile(r'^(\s*(?:title|artist|album|album_artist|show|comment|description|synopsis|composer|genre|'
                       r'service_provider|location|filename)\s*: ).*$', re.I)

# Path segments that say how a URL is built, never who it belongs to.
SAFE_SEGMENTS = {
    'live', 'hls', 'emby', 'videos', 'livetv', 'livestreamfiles', 'stream', 'aac', 'placeholder',
    'playlist.m3u', 'master.m3u8', 'live.m3u8', 'main.m3u8', 'index.m3u8', 'stream.ts', 'stream.m3u8',
    'hls1', 'items', 'playbackinfo', 'sessions', 'system', 'logs', 'status',
}
SEGMENT_FILE = re.compile(r'\d+(?:_\d+)?\.(?:ts|m3u8|aac|mp4|m4s)|\d{1,7}', re.I)
# Query keys whose values are technical and safe to keep.
SAFE_QUERY = {
    'videocodec', 'audiocodec', 'videobitrate', 'audiobitrate', 'maxwidth', 'maxheight',
    'audiostreamindex', 'transcodingmaxaudiochannels', 'segmentcontainer', 'segmentlength',
    'minsegments', 'allowinterlacedvideostreamcopy', 'breakonnonkeyframes', 'maxstreamingbitrate',
    'isplayback', 'autoopenlivestream', 'starttimeticks', 'format', 'size', 'playsessionid',
}


def _is_private(ip: str) -> bool:
    try:
        a = ipaddress.ip_address(ip)
    except ValueError:
        return False
    return a.is_private or a.is_loopback or a.is_link_local or a.is_unspecified


class Redactor:
    def __init__(self):
        self._exact: Dict[str, str] = {}          # secret -> replacement
        self._words: Dict[str, str] = {}          # name -> pseudonym, whole words only
        self._word_rx = None
        self._hosts: Dict[str, str] = {}          # lower-case host -> pseudonym, any case
        self._host_rx = None
        self._pseudo: Dict[str, Dict[str, str]] = defaultdict(dict)
        self.counts: Counter = Counter()

    # ---- registration -------------------------------------------------
    def add_secret(self, value: Optional[str], label: str):
        """A value that must never appear. Replaced by a fixed label."""
        if not value or len(value) < 3:
            return
        for form in (urllib.parse.quote(value, safe=''), urllib.parse.quote(value), value.lower()):
            if form != value and len(form) >= 8 and form not in self._exact:
                self._exact[form] = label
        if len(value) < 8 or value.isdigit():
            # A short or all-digit password ("1234") would otherwise be cut out
            # of timestamps and byte counts; match it only as a whole word.
            self._words[value] = label
            self._word_rx = None
        else:
            self._exact[value] = label

    def add_named(self, kind: str, value: Optional[str]):
        """A name that gets a consistent pseudonym (user-1, device-2 ...)."""
        # Short values (Emby's numeric device Id "19", a device called "TV")
        # would match inside timestamps and ordinary words. Ids must be long
        # enough to be unique; names need 4+ characters.
        if not value:
            return
        if kind == 'id' and (len(value) < 8 or value.isdigit()):
            return
        if kind in ('host', 'provider-host'):
            if '.' not in value and ':' not in value:
                return          # "emby", "media": a name on the home network only
            # Host names are case-insensitive, and urlsplit() lower-cases them:
            # a provider host registered from a parsed URL must still catch the
            # original spelling in a log line.
            self._hosts[value.lower()] = self.pseudo(kind, value.lower(), count=False)
            self._host_rx = None
            return
        if len(value) >= 4:
            self._exact[value] = self.pseudo(kind, value, count=False)

    def add_word(self, kind: str, value: Optional[str]):
        """
        A name replaced only as a whole word, so a user called "Dad" does not
        cut "Dadeland" apart. Common words are still replaced wherever they
        stand alone, which is why account display names are only registered
        when they are long enough to be distinctive (see _register_secrets).
        """
        value = (value or '').strip()
        if len(value) >= 3 and value not in self._exact and value.lower() not in PLAIN_NAMES:
            self._words[value] = self.pseudo(kind, value, count=False)
            self._word_rx = None

    def _hosts_rx(self):
        if self._host_rx is None and self._hosts:
            alts = '|'.join(re.escape(h) for h in sorted(self._hosts, key=len, reverse=True))
            self._host_rx = re.compile(r'(?<![\w.-])(' + alts + r')(?![\w-])', re.I)
        return self._host_rx

    def _words_rx(self):
        if self._word_rx is None and self._words:
            alts = '|'.join(re.escape(w) for w in sorted(self._words, key=len, reverse=True))
            self._word_rx = re.compile(r'(?<![\w-])(' + alts + r')(?![\w-])')
        return self._word_rx

    def pseudo(self, kind: str, value: str, count: bool = True) -> str:
        table = self._pseudo[kind]
        if value not in table:
            table[value] = f'{kind}-{len(table) + 1}'
        if count:
            self.counts[kind] += 1
        return table[value]

    @property
    def secrets(self) -> List[str]:
        return list(self._exact) + list(self._words) + list(self._hosts)

    # ---- pieces -------------------------------------------------------
    def host(self, h: str) -> str:
        h = h.strip('[]')
        if h.lower() in ('localhost', 'host.docker.internal') or _is_private(h):
            return h
        try:
            ipaddress.ip_address(h)
            return self.pseudo('ip', h)
        except ValueError:
            return self.pseudo('host', h.lower())

    def segment(self, s: str) -> str:
        if s.lower() in SAFE_SEGMENTS or SEGMENT_FILE.fullmatch(s) or s == '':
            return s
        self.counts['path-segment'] += 1
        m = re.search(r'\.(m3u8?|ts|aac|mp4|txt)$', s, re.I)
        return '<seg>' + (m.group(0) if m else '')

    def url(self, u: str) -> str:
        m = re.match(r'([a-z][a-z0-9+.-]*)://([^/?#]*)([^?#]*)(\?[^#]*)?', u, re.I)
        if not m:
            return '<url>'
        scheme, netloc, path, query = m.group(1), m.group(2), m.group(3), m.group(4) or ''
        if '@' in netloc:                                  # user:pass@host
            netloc = netloc.split('@', 1)[1]
            self.counts['url-credentials'] += 1
        hostpart, _, port = netloc.rpartition(':') if re.search(r':\d+$', netloc) else (netloc, '', '')
        out = f'{scheme}://{self.host(hostpart)}' + (f':{port}' if port else '')
        out += '/'.join(self.segment(p) for p in path.split('/'))
        if query:
            kept = []
            for pair in query[1:].split('&'):
                k, eq, v = pair.partition('=')
                if not eq or not re.fullmatch(r'[\w.\[\]-]{1,32}', k):
                    kept.append('<x>')           # a bare token, not a name with a value
                    continue
                kept.append(f'{k}={v}' if k.lower() in SAFE_QUERY and re.fullmatch(r'[\w.,-]*', v) else f'{k}=<x>')
            out += '?' + '&'.join(kept)
        return out

    # ---- whole text ---------------------------------------------------
    def known(self, s: str) -> str:
        """Replace the values registered as private, and nothing else."""
        hrx = self._hosts_rx()
        if hrx:
            def hostrep(m):
                self.counts['known value'] += 1
                return self._hosts[m.group(1).lower()]
            s = hrx.sub(hostrep, s)
        for secret in sorted(self._exact, key=len, reverse=True):
            if secret in s:
                self.counts['known value'] += s.count(secret)
                s = s.replace(secret, self._exact[secret])
        rx = self._words_rx()
        if rx:
            def word(m):
                self.counts['known value'] += 1
                return self._words[m.group(1)]
            s = rx.sub(word, s)
        return s

    def text(self, s: str) -> str:
        if len(s) > LINE_MAX and '\n' not in s:
            s = s[:LINE_MAX] + ' ... (line cut)'
        if ':\\/\\/' in s:
            s = s.replace('\\/', '/')            # a URL as JSON writes it
        s = self.known(s)

        def marked(m):
            v = m.group(2)
            if len(m.group(1)) == 2:                       # host / ip / id
                if HEX32.fullmatch(v) or UUID.fullmatch(v):
                    return self.pseudo('id', v.lower())
                if IPV4.fullmatch(v) or IPV6.fullmatch(v) or '.' in v:
                    return self.host(v)
                return self.pseudo('value', v)
            return self.segment(v)                         # url path segment
        s = MARKED.sub(marked, s)
        s = INVISIBLE.sub('', s)
        s = URL.sub(lambda m: self.url(m.group(0)), s)
        s = ENCODED_URL.sub('<url>', s)
        s = EMAIL.sub(lambda m: self.pseudo('email', m.group(0).lower().replace('%40', '@')), s)
        s = UUID.sub(lambda m: self.pseudo('id', m.group(0).lower()), s)
        s = HEX32.sub(lambda m: self.pseudo('id', m.group(0).lower()), s)
        s = IPV4.sub(lambda m: m.group(0) if _is_private(m.group(0)) or not _valid_ip(m.group(0))
                     or _is_version(s, m.start()) else self.pseudo('ip', m.group(0)), s)
        def v6(m):
            ip, rest = _ipv6_part(m.group(0))
            return m.group(0) if not ip or _is_private(ip) else self.pseudo('ip', ip) + rest
        s = IPV6.sub(v6, s)
        for rx in (HOSTNAME, HOST_ANY):
            s = rx.sub(lambda m: m.group(0) if _not_a_host(m.group(0))
                       else self.pseudo('host', m.group(0).lower()), s)
        return s

    def verify(self, s: str) -> Tuple[List[str], List[str]]:
        """(fatal, suspicious). Fatal: a known secret survived."""
        fatal = [lbl for sec, lbl in self._exact.items() if sec in s]
        hrx = self._hosts_rx()
        if hrx:
            fatal += [self._hosts[h.lower()] for h in set(hrx.findall(s))]
        rx = self._words_rx()
        if rx:
            fatal += [self._words[w] for w in set(rx.findall(s))]
        sus = []
        if INVISIBLE.search(s):
            sus.append('invisible marker')
        for m in IPV4.finditer(s):
            if _valid_ip(m.group(0)) and not _is_private(m.group(0)) and not _is_version(s, m.start()):
                sus.append('public ip')
        for m in IPV6.finditer(s):
            ip, _ = _ipv6_part(m.group(0))
            if ip and not _is_private(ip):
                sus.append('public ip')
        if HEX32.search(s) or UUID.search(s):
            sus.append('raw id')
        if EMAIL.search(s):
            sus.append('email')
        if any(not _not_a_host(h.group(0)) for rx in (HOSTNAME, HOST_ANY) for h in rx.finditer(s)):
            sus.append('host name')
        for u in URL.findall(s):
            if re.search(r'=(?!<x>)[^&\s]{12,}', u):
                sus.append('url query value')
        return fatal, sus


# "System.Net.Http" in a .NET stack trace ends in a top-level domain but is a
# namespace, not a server.
CODE_NAMESPACES = ('system.', 'microsoft.', 'mediabrowser.', 'emby.')


def _is_code_name(h: str) -> bool:
    """System.Net.Http and the like. emby.example.com is a server: code names
    are written with capitals, addresses are not."""
    parts = h.split('.')
    if all(p[:1].isupper() for p in parts):
        return True
    return h[:1].isupper() and h.lower().startswith(CODE_NAMESPACES) and not re.fullmatch(TLDS, parts[-1])


def _not_a_host(h: str) -> bool:
    return _is_code_name(h) or h.rsplit('.', 1)[-1].lower() in FILE_ENDINGS


def _ipv6_part(s: str) -> Tuple[Optional[str], str]:
    """(address, what follows it) of a run of hex digits and colons: the address
    may be followed by a colon or a port. (None, s) for a time or a MAC."""
    if _valid_ip(s):
        return s, ''
    head, _, tail = s.rpartition(':')
    if head and _valid_ip(head) and (not tail or tail.isdigit()):
        return head, ':' + tail
    return None, s


def _scrub_media(line: str) -> str:
    """File paths and tags name what is in someone's library."""
    line = MEDIA_TAG.sub(r'\1<x>', line[:LINE_MAX])
    return MEDIA_PATH.sub(lambda m: m.group(0) if 'transcod' in m.group(0).lower() or m.group(0).lower().startswith('//')
                          else f'<path>.{m.group(1)}', line)


def _ago_text(seconds: float) -> str:
    """45 min / 3 h 10 min / 1 day 4 h"""
    m = int(seconds // 60)
    if m < 60:
        return f"{m} min"
    h, m = divmod(m, 60)
    if h < 24:
        return f"{h} h {m} min" if m else f"{h} h"
    d, h = divmod(h, 24)
    return f"{d} day{'' if d == 1 else 's'}" + (f" {h} h" if h else '')


def _is_version(s: str, pos: int) -> bool:
    """'Emby Server version: 4.9.1.80', 'Roku SG 4.1.80', 'Unix 6.6.68.0' are versions, not IPs."""
    return bool(re.search(r'(?i)(?:\b(?:version|ver|v|unix|windows|linux|build)|\bapp (?:(?!(?:from|at|on|to)\b)\w+ )*)["\':=\s]*$',
                          s[max(0, pos - 40):pos]))


# A media playlist is a few kilobytes; a provider that answers with megabytes
# is sending something else (a video file, an error page gone wrong).
PLAYLIST_MAX_BYTES = 2 * 1024 * 1024


class BodyTooLarge(Exception):
    pass


async def _read_text(resp, limit: int = PLAYLIST_MAX_BYTES) -> str:
    """A response body as text, never more than limit bytes. Bytes that are not
    valid in the declared character set are replaced instead of failing the
    read, so one odd character in a channel title is not a dead playlist."""
    length = getattr(resp, 'content_length', None)
    if length is not None and length > limit:
        raise BodyTooLarge(length)
    content = getattr(resp, 'content', None)
    if content is not None and hasattr(content, 'iter_chunked'):
        buf = bytearray()
        async for chunk in content.iter_chunked(65536):
            buf += chunk
            if len(buf) > limit:
                raise BodyTooLarge(len(buf))
        data = bytes(buf)
    elif hasattr(resp, 'read'):
        data = await resp.read()
        if len(data) > limit:
            raise BodyTooLarge(len(data))
    else:
        return await resp.text()
    charset = getattr(resp, 'charset', None) or 'utf-8'
    try:
        return data.decode(charset, errors='replace')
    except LookupError:
        return data.decode('utf-8', errors='replace')


def _valid_ip(v: str) -> bool:
    try:
        ipaddress.ip_address(v)
        return True
    except ValueError:
        return False


# ---------------------------------------------------------------------------
# Emby log extraction
# ---------------------------------------------------------------------------
EMBY_LINE = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+) (\w+) ([\w.]+)(?:-[\w:]+)?: (.*)$')

def _playbackinfo(msg: str) -> str:
    """'GetPostedPlaybackInfo request: {json}' -> the fields that explain a decision."""
    try:
        data, _ = json.JSONDecoder().raw_decode(msg[msg.index('{'):])
    except (ValueError, json.JSONDecodeError):
        return 'GetPostedPlaybackInfo request: <unparsed>'
    keep = {k: v for k, v in data.items()
            if k.startswith(('Allow', 'Enable', 'Max', 'Is', 'Always', 'Direct', 'Break'))
            or k in ('StartTimeTicks', 'AudioStreamIndex', 'SubtitleStreamIndex')}
    prof = data.get('DeviceProfile') or {}
    keep['DeviceProfile'] = {k: prof.get(k) for k in ('Name', 'MaxStreamingBitrate') if k in prof}
    tp = prof.get('TranscodingProfiles') or []
    keep['DeviceProfile']['TranscodingProfiles'] = [
        {k: p.get(k) for k in ('Type', 'Container', 'VideoCodec', 'AudioCodec', 'Protocol') if p.get(k)}
        for p in tp if p.get('Type') == 'Video']
    dp = prof.get('DirectPlayProfiles') or []
    keep['DeviceProfile']['DirectPlayProfiles'] = [
        {k: p.get(k) for k in ('Container', 'VideoCodec', 'AudioCodec') if p.get(k)}
        for p in dp if p.get('Type') == 'Video']
    cp = prof.get('CodecProfiles') or []
    if cp:
        keep['DeviceProfile']['CodecProfiles'] = cp
    return 'GetPostedPlaybackInfo request (selected fields): ' + json.dumps(keep, separators=(',', ':'))


def _livestream(msg: str) -> str:
    """'Live stream opened: {json}' -> container and per-stream codec facts."""
    try:
        data, _ = json.JSONDecoder().raw_decode(msg[msg.index('{'):])
    except (ValueError, json.JSONDecodeError):
        return 'Live stream opened: <unparsed>'
    fields = ('Type', 'Codec', 'Profile', 'Level', 'Width', 'Height', 'BitRate', 'Channels', 'SampleRate',
              'IsInterlaced', 'RealFrameRate', 'AverageFrameRate', 'BitDepth', 'VideoRange', 'ChannelLayout')
    streams = [{k: s.get(k) for k in fields if s.get(k) is not None} for s in data.get('MediaStreams') or []]
    keep = {k: data.get(k) for k in ('Container', 'Bitrate', 'SupportsDirectPlay', 'SupportsDirectStream',
                                      'SupportsTranscoding') if k in data}
    keep['MediaStreams'] = streams
    return 'Live stream opened (selected fields): ' + json.dumps(keep, separators=(',', ':'))


def emby_extract(lines: Iterable[str], start: str, end: str, channels: Set[str],
                 red: Redactor) -> Tuple[List[str], Counter]:
    """
    Keep only playback-relevant lines between start and end ('YYYY-MM-DD HH:MM:SS').
    Returns (redacted lines, Counter of dropped lines by component).
    """
    out, dropped = [], Counter()
    # Error reports are held until they end, then kept in full the first time
    # and shortened after. They are matched on message plus exception: Emby
    # heads every report "Error processing request", whatever went wrong.
    seen_errors: Dict[str, str] = {}      # message + exception -> time its full report was kept
    pending: Optional[Tuple[str, str, List[str]]] = None   # (message, time, report lines)

    def flush():
        nonlocal pending
        if pending is None:
            return
        msg, at, body = pending
        pending = None
        exc = next((b for b in body if re.search(r'\w(Exception|Error)\b', b) and not b.startswith('at ')), '')
        # "Error getting programs for channel X" differs only by channel name.
        key = re.sub(r'(for channel) .+$', r'\1 *', INVISIBLE.sub('', msg)) + '|' + re.sub(r'\[[0-9a-f]{16,}:[^\]]*\]|0x[0-9A-Fa-f]+', '', INVISIBLE.sub('', exc))
        if key in seen_errors:
            out.append(f'    (same error report as at {seen_errors[key]})')
            return
        seen_errors[key] = at
        out.extend('    ' + red.text(_scrub_media(b)) for b in body)

    for raw in lines:
        raw = raw.rstrip('\n')
        m = EMBY_LINE.match(raw)
        if not m:
            if pending is not None and raw.strip():       # stack trace of a kept error
                pending[2].append(raw.strip())
            continue
        flush()
        ts, level, comp, msg = m.groups()
        if ts[:19] < start or ts[:19] > end:
            continue
        line = None
        is_http = re.match(r'http/\d\.\d (GET|POST|HEAD|DELETE|PUT)|http/\d\.\d Response', msg)
        if comp == 'SessionManager' and re.search(
                r'Playback (start|stopped) reported|has been idle for|has gone idle', msg):
            line = msg
        elif 'GetPostedPlaybackInfo request:' in msg:
            line = _playbackinfo(msg)
        elif 'Live stream opened:' in msg:
            line = _livestream(msg)
        elif re.search(r'GetPostedPlaybackInfo request\.|User policy for|exceeds (DirectPlay|DirectStream) limit|'
                       r'TranscodeReason|DirectPlay|DirectStream', msg) and not is_http:
            line = msg
        elif comp == 'SharedHttpPipelineSource' and re.search(
                r'Beginning|consumerId|[Cc]los|startsDiscontinuity=True|[Ff]ail|[Ee]rror|[Rr]etry|[Rr]econnect', msg):
            line = msg
        elif re.search(r"ProcessRun '[^']+' (Execute|Started|Exit|exit|Process exited|Kill|kill)", msg) or \
                'CodecValidation' in msg or comp == 'EncodingManager':
            line = msg
        elif level in ('Error', 'Fatal', 'Warn') and not is_http:
            line = msg
            pending = (msg, ts[11:19], [])
        if line is None:
            dropped[comp] += 1
            continue
        line = _scrub_names(line, channels, red)
        out.append(f'{ts} {level} {comp}: {red.text(_scrub_media(line))}')
    flush()
    return out, dropped


# What the player did, from Emby's log: its progress reports and its requests
# for playlists and video. A player that stops asking for video while the
# stream keeps flowing is the clearest sign of a freeze, and none of this is
# in the lines emby_extract keeps.
_TL_PROGRESS = re.compile(r'Playback progress \(TimeUpdate\) reported by app (.+?) on (.+?) playing (.+?)\. '
                          r'Position: (\d+) ms\. PlaySessionId: ([0-9A-F]{12})-\d+\. IsPaused: (\w+)')
_TL_STARTSTOP = re.compile(r'Playback (start|stopped) reported by app (.+?) on (.+?) playing (.+?)\. '
                           r'Position: (\d+) ms\. PlaySessionId: ([0-9A-F]{12})')
_TL_IDLE = re.compile(r'PlaySession ([0-9A-F]{12})-\d+ has gone idle')
_TL_SEGMENT = re.compile(r'http/\d\.\d GET \S*?/hls\d*/([0-9A-F]{5,12})-\d+/[0-9A-F]{5,12}-\d+_(\d+)\.(?:ts|m4s|mp4)')
_TL_PLAYLIST = re.compile(r'http/\d\.\d GET \S*?\.m3u8\?\S*?PlaySessionId=([0-9A-F]{12})')
# On direct play the player reads the server's own copy of the live stream, and
# those addresses name the stream but no play session (dev VM, 2026-12-29). Who
# asked is told by the stream, the address and the app together.
_TL_DIRECT = re.compile(r'http/\d\.\d GET \S*?/LiveStreamFiles/([0-9a-f]{16,})/hls\d*/(?:(\d+)\.(?:ts|m4s|mp4)|(\w+)\.m3u8)'
                        r'.*?Source Ip: ([^\s,]+)(?:.*?User-Agent=(.*?)(?:, [A-Z][\w-]*=|$))?')
TIMELINE_DETAIL_MINUTES = 20     # minute-by-minute rows this far either side of the mark
# Roku players fetch video in bursts and routinely pause 15-20s between them
# on sessions that play perfectly (measured 2026-12-13: of 44 gaps of 15s+
# in two hours, 39 were 16-19s). Only longer silences are worth a reader's time.
TIMELINE_VIDEO_GAP = 30
TIMELINE_SILENT_GAP = 20         # no playlist or video request at all
TIMELINE_BACKSTEP = 5            # pieces back before "asked for older video" counts
TIMELINE_MAX_SESSIONS = 12


def _hms(ms: int) -> str:
    sec = ms // 1000
    return f"{sec // 3600}:{sec % 3600 // 60:02d}:{sec % 60:02d}"


def _direct_owners(sess: Dict[str, dict], asked: List[tuple]) -> List[str]:
    """
    The play sessions behind one direct-play stream's requests, in the order they
    started: those that began as the player loaded the stream's master playlist, or,
    when the log starts later than that, the only session it can be.
    """
    free = {k: d for k, d in sess.items() if d['label'] and not d['segs'] and not d['pls']}
    loads = [t for t, what, _ in asked if what == 'master']
    began = {k: d['start'] for k, d in free.items() if d['start']}
    owners = []
    for t in loads:
        near = [(abs((t - b).total_seconds()), k) for k, b in began.items() if k not in owners]
        if near and min(near)[0] <= 5:
            owners.append(min(near)[1])
    if not owners:
        first, last = asked[0][0], asked[-1][0]
        maybe = [k for k, d in free.items() if not d['start'] and d['first'] <= last and d['last'] >= first]
        owners = maybe if len(maybe) == 1 else []
    return sorted(owners, key=lambda k: sess[k]['start'] or sess[k]['first'])


def emby_timeline(lines: Iterable[str], center: datetime, channels: Set[str],
                  red: Redactor) -> Tuple[List[str], List[str]]:
    """
    Per play session: gaps in the player's requests, jumps in its position,
    and minute-by-minute counts near the mark. Only numbers, the channel and
    pseudonyms leave this function. Returns (file lines, summary lines).
    """
    sess: Dict[str, dict] = {}

    def get(sid):
        return sess.setdefault(sid, {'label': None, 'segs': [], 'pls': [], 'progress': [],
                                     'events': [], 'first': None, 'last': None, 'start': None, 'shared': False})

    def touch(d, t):
        d['first'] = d['first'] or t
        d['last'] = t

    by_prefix: Dict[str, List[Tuple[datetime, int]]] = {}
    direct: Dict[tuple, List[tuple]] = {}       # (stream, address, app) -> [(time, what, piece)]
    for raw in lines:
        m = EMBY_LINE.match(raw.rstrip('\n'))
        if not m:
            continue
        try:
            t = datetime.strptime(m.group(1)[:19], '%Y-%m-%d %H:%M:%S')
            t = t.replace(microsecond=int((m.group(1)[20:26] or '0').ljust(6, '0')))
        except ValueError:
            continue
        msg = INVISIBLE.sub('', m.group(4))
        p = _TL_PROGRESS.search(msg) or _TL_STARTSTOP.search(msg)
        if p:
            if p.re is _TL_PROGRESS:
                app, dev, title, pos, sid, paused = p.groups()
                kind = None
            else:
                kind, app, dev, title, pos, sid = p.groups()
                paused = 'False'
            d = get(sid)
            if d['label'] is None:
                d['label'] = (f"{title if title in channels else '<library item>'} on "
                              f"{red.pseudo('device', dev)} ({red.text(app)})")
            if kind:
                if kind == 'start':
                    d['start'] = d['start'] or t
                d['events'].append((t, f"playback {kind} reported at position {_hms(int(pos))}"))
            else:
                d['progress'].append((t, int(pos), paused == 'True'))
            touch(d, t)
            continue
        i = _TL_IDLE.search(msg)
        if i:
            d = get(i.group(1))
            d['events'].append((t, 'Emby marked the session idle (no report from the player for about a minute)'))
            touch(d, t)
            continue
        sg = _TL_SEGMENT.search(msg)
        if sg:
            # Segment paths carry a prefix of the session id; matched up below.
            by_prefix.setdefault(sg.group(1), []).append((t, int(sg.group(2))))
            continue
        dr = _TL_DIRECT.search(msg)
        if dr:
            stream, piece, playlist, who, app = dr.groups()
            direct.setdefault((stream, who, app), []).append((t, playlist or 'piece', int(piece or 0)))
            continue
        pl = _TL_PLAYLIST.search(msg)
        if pl:
            d = get(pl.group(1))
            d['pls'].append(t)
            touch(d, t)

    for prefix, items in by_prefix.items():
        sid = next((k for k in sess if k.startswith(prefix)), None) or prefix
        d = get(sid)
        d['segs'] = sorted(d['segs'] + items)
        for t, _ in items:
            d['first'] = min(d['first'] or t, t)
            d['last'] = max(d['last'] or t, t)

    for asked in direct.values():
        owners = _direct_owners(sess, asked)
        if not owners:
            continue
        spans = [(sess[k]['start'] or sess[k]['first'], sess[k]['last']) for k in owners]
        if any(b[0] < a[1] - timedelta(seconds=5) for a, b in zip(spans, spans[1:])):
            for k in owners:                    # two players at once, and nothing in a request says which
                sess[k]['shared'] = True
        for t, what, piece in asked:
            begun = [k for k, sp in zip(owners, spans) if sp[0] <= t + timedelta(seconds=5)] or owners[:1]
            for k in ([k for k in begun if sess[k]['shared']] if sess[begun[-1]]['shared'] else begun[-1:]):
                d = sess[k]
                if what == 'piece':
                    d['segs'].append((t, piece))
                else:
                    d['pls'].append(t)
                d['first'], d['last'] = min(d['first'], t), max(d['last'], t)

    out = ['Playback timeline, from the media server\'s log',
           'For each play session: gaps in what the player asked for, jumps in its position, and',
           f'minute-by-minute counts within {TIMELINE_DETAIL_MINUTES} minutes of the marked time.',
           'A player that stops asking for video while the stream is still running has frozen;',
           'a gap that ends with a new play session usually means the player gave up and reopened.', '']
    summary: List[str] = []
    ordered = sorted(sess.items(), key=lambda kv: kv[1]['first'] or center)
    if len(ordered) > TIMELINE_MAX_SESSIONS:
        ordered.sort(key=lambda kv: abs(((kv[1]['first'] or center) - center).total_seconds()))
        out.append(f'({len(ordered) - TIMELINE_MAX_SESSIONS} sessions further from the mark left out)')
        ordered = sorted(ordered[:TIMELINE_MAX_SESSIONS], key=lambda kv: kv[1]['first'] or center)
    for sid, d in ordered:
        out.append(f"Play session {sid}: {d['label'] or '(not named in this window)'}")
        out.append(f"  seen {d['first']:%H:%M:%S} to {d['last']:%H:%M:%S}, {len(d['segs'])} video requests, "
                   f"{len(d['pls'])} playlist requests, {len(d['progress'])} progress reports")
        if d['progress'] and not d['segs'] and not d['pls']:
            out.append("  (this app's video requests are not in a form this timeline can follow; only its "
                       "progress reports are shown)")
        if d['shared']:
            out.append("  (another player at the same address had this channel open too: their requests cannot be "
                       "told apart and are counted together)")
        notes = list(d['events'])
        segs = d['segs']
        for (a, na), (b, nb) in zip(segs, segs[1:]):
            gap = (b - a).total_seconds()
            if gap >= TIMELINE_VIDEO_GAP:
                again = ', so that part played twice' if na - TIMELINE_BACKSTEP <= nb <= na else ''
                notes.append((a, f"no video requested for {gap:.0f}s (after piece {na}, next {nb}{again})"))
                summary.append(f"  {a:%H:%M:%S}  {d['label'] or sid}: no video requested for {gap:.0f}s")
            elif nb < na - TIMELINE_BACKSTEP:
                notes.append((b, f"asked for older video again (piece {nb} after {na})"))
        allreq = sorted([t for t, _ in segs] + d['pls'])
        for a, b in zip(allreq, allreq[1:]):
            gap = (b - a).total_seconds()
            if gap >= TIMELINE_SILENT_GAP and d['pls']:
                notes.append((a, f"no requests at all for {gap:.0f}s"))
        prog = d['progress']
        for (a, pa, _), (b, pb, paused) in zip(prog, prog[1:]):
            el = (b - a).total_seconds()
            if el >= 25:
                notes.append((a, f"no progress report for {el:.0f}s"))
            if pb < pa or pb - pa > (el + 15) * 1000:
                notes.append((b, f"position jumped from {_hms(pa)} to {_hms(pb)} "
                                 f"(a new programme in the guide, or the player restarting)"))
        if prog:
            paused_at = [t for t, _, ps in prog if ps]
            if paused_at:
                notes.append((paused_at[0], f"paused ({len(paused_at)} reports while paused)"))
        out.append('  Events:' if notes else '  Events: none')
        for t, text in sorted(notes, key=lambda x: x[0])[:60]:
            out.append(f"    {t:%H:%M:%S}  {text}")
        rows = []
        lo, hi = center - timedelta(minutes=TIMELINE_DETAIL_MINUTES), center + timedelta(minutes=TIMELINE_DETAIL_MINUTES)
        minute = (max(d['first'], lo)).replace(second=0, microsecond=0)
        while minute <= min(d['last'], hi):
            nxt = minute + timedelta(minutes=1)
            ss = [n for t, n in segs if minute <= t < nxt]
            pc = sum(1 for t in d['pls'] if minute <= t < nxt)
            pr = [(pos, ps) for t, pos, ps in prog if minute <= t < nxt]
            row = f"    {minute:%H:%M}  video {len(ss):>3}"
            row += f" ({min(ss)}-{max(ss)})" if ss else ''
            row = row.ljust(34) + f"playlist {pc:>3}   "
            row += (f"position {_hms(pr[-1][0])}{' paused' if pr[-1][1] else ''}" if pr else 'no progress report')
            rows.append(row)
            minute = nxt
        if rows:
            out.append('  Minute by minute:')
            out += rows
        out.append('')
    if not sess:
        out.append('No play sessions in the window.')
    else:
        lo = center - timedelta(minutes=TIMELINE_DETAIL_MINUTES)
        hi = center + timedelta(minutes=TIMELINE_DETAIL_MINUTES)
        if not any(d['first'] <= hi and d['last'] >= lo for d in sess.values()):
            out.append(f'No play session within {TIMELINE_DETAIL_MINUTES} minutes of the marked time '
                       f'({center:%H:%M}), so there are no minute-by-minute rows.')
    summary.sort(key=lambda l: l[2:10])
    return out, summary


# Media servers that can report who is watching. Only Emby is connected today;
# each viewer and each server entry in /status names its kind, so sessions from
# several servers can be told apart once more are supported.
MEDIA_SERVER_LABELS = {'emby': 'Emby', 'jellyfin': 'Jellyfin', 'plex': 'Plex'}


# What a viewer may learn about who is watching: a first name and a kind of
# device, never the media server login, the device's own name or the app.
def first_name(name) -> str:
    """'jim.harris' -> 'Jim'. Anything without a usable first part -> 'Someone'."""
    for part in re.split(r'[._@\-\s]+', str(name or '').strip()):
        if part and any(ch.isalnum() for ch in part):
            part = part[:20]
            return part[:1].upper() + part[1:].lower()
    return 'Someone'


_DEVICE_KINDS = (
    ('tablet', re.compile(r'ipad|tablet|\bfire hd\b|kindle|galaxy tab|\btab [as]\d')),
    ('phone', re.compile(r'iphone|\bphone\b|pixel|galaxy [asz]\d|oneplus|motorola|\bmoto\b')),
    ('TV', re.compile(r'\btv\b|androidtv|android tv|google tv|apple ?tv|roku|fire ?stick|fire ?tv|shield|'
                      r'chromecast|streambar|tizen|webos|bravia|xbox|playstation|\bps[45]\b|\bonn\b')),
    ('computer', re.compile(r'desktop|laptop|\bpc\b|\bmac\b|macbook|windows|\bweb\b|chrome|firefox|'
                            r'\bedge\b|safari|browser|theater')),
)


def device_type(device, client=None) -> str:
    """TV, phone, tablet, computer, or 'a device' when the names don't say."""
    text = f"{device or ''} {client or ''}".lower()
    for kind, rx in _DEVICE_KINDS:
        if rx.search(text):
            return kind
    return 'a device'


def _scrub_proxy_names(line: str, red: Redactor) -> str:
    """The proxy's own [DISCOVERED] lines name the device and the user."""
    if '[AUTH]' in line:            # every name is quoted, of people since removed too
        return re.sub(r"'([^']{1,254})'", lambda m: f"'{red.pseudo('login', m.group(1))}'", line)
    if '[TEST]' in line or '[VIDEO]' in line or '[END-NOW]' in line:
        def who(m):
            return m.group(1) + (m.group(2) if m.group(2) in ('admin', 'an', 'the') else red.pseudo('login', m.group(2))) + m.group(3)
        line = re.sub(r"( test started by )(\S+)( on \d+ accounts)", who, line)
        line = re.sub(r"(\[VIDEO\] )(\S+)( uploaded a )", who, line)
        return re.sub(r"(\bby ')([^']+)(')", who, line)
    return re.sub(r"(\[DISCOVERED\] '.*?' playing on )(.+?)( \()(.+?)(\) from )",
                  lambda m: (m.group(1) + red.pseudo('device', m.group(2)) + m.group(3)
                             + red.pseudo('user', m.group(4)) + m.group(5)), line)


def _scrub_names(line: str, channels: Set[str], red: Redactor) -> str:
    """Names Emby does not mark: users, devices, titles. Replaced even if unknown."""
    line = re.sub(r'(User policy for )(.+?)(\. Enable|\. (?!.*\. Enable))', lambda m: m.group(1) + red.pseudo('user', m.group(2)) + m.group(3), line)
    def dev(m):
        return m.group(1) + red.pseudo('device', m.group(2)) + m.group(3)
    line = re.sub(r'( on )(.+?)( playing )', dev, line)
    def title(m):
        t = m.group(2)
        return m.group(1) + (t if t in channels else '<library item>') + m.group(3)
    line = re.sub(r'(playing )(.+?)(\. (?:Position|PlaySessionId))', title, line)
    return line


# ---------------------------------------------------------------------------
# ffmpeg per-play logs
# ---------------------------------------------------------------------------
FFMPEG_DETAIL_MINUTES = 10    # progress kept (one line per 10s) this far either side of the mark
FFMPEG_STALL_SECONDS = 20     # frame count unchanged this long is reported


def ffmpeg_extract(text: str, red: Redactor, head: int = 80,
                   center: Optional[datetime] = None) -> List[str]:
    """
    Command, stream info and errors. Progress lines are thinned: the first and
    last few, one every 10s within FFMPEG_DETAIL_MINUTES of the marked time,
    and a line for every stretch where the frame count stopped moving.
    """
    lines = text.splitlines()
    progress = [i for i, l in enumerate(lines)
                if re.match(r'\s*(\d\d:\d\d:\d\d\.\d+\s+)?(frame=|size=|SegmentComplete=)', l)]
    prog = set(progress)
    keep_prog = set(progress[:3] + progress[-3:])
    # Progress lines carry only a time of day; the log's first line has the date.
    when: Dict[int, datetime] = {}
    day = None
    mday = re.match(r'(\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d)', lines[0]) if lines else None
    if mday:
        day = datetime.strptime(mday.group(1), '%Y-%m-%d')
        prev = None
        for i in progress:
            mt = re.match(r'\s*(\d\d):(\d\d):(\d\d)\.(\d+)', lines[i])
            if not mt:
                continue
            t = day + timedelta(hours=int(mt.group(1)), minutes=int(mt.group(2)), seconds=int(mt.group(3)))
            if prev is not None and t < prev - timedelta(hours=12):
                day += timedelta(days=1)          # ran past midnight
                t += timedelta(days=1)
            when[i] = prev = t
    stalls: Dict[int, str] = {}
    quiet: Set[int] = set()        # thinned inside the detail stretch: no "omitted" note
    zone_first = zone_last = None
    if when:
        if center is not None:
            lo = center - timedelta(minutes=FFMPEG_DETAIL_MINUTES)
            hi = center + timedelta(minutes=FFMPEG_DETAIL_MINUTES)
            last_kept = None
            for i in progress:
                t = when.get(i)
                if t and lo <= t <= hi:
                    if 'frame=' in lines[i] and (last_kept is None or (t - last_kept).total_seconds() >= 10):
                        keep_prog.add(i)
                        last_kept = t
                        zone_first = zone_first if zone_first is not None else i
                        zone_last = i
                    else:
                        quiet.add(i)
        frames = []
        for i in progress:
            fm = re.search(r'frame=\s*(\d+)', lines[i])
            if fm and i in when:
                frames.append((i, fm.group(1), when[i]))
        run = 0
        for k in range(1, len(frames) + 1):
            if k == len(frames) or frames[k][1] != frames[run][1]:
                last = frames[k - 1]
                secs = (last[2] - frames[run][2]).total_seconds()
                if secs >= FFMPEG_STALL_SECONDS:
                    stalls[last[0]] = (f"... frame={frames[run][1]} did not move from "
                                       f"{frames[run][2]:%H:%M:%S} to {last[2]:%H:%M:%S} ({secs:.0f}s) ...")
                run = k
    out, omitted = [], 0
    if center is not None and when and zone_first is None:
        out.append(f'(This log has no progress within {FFMPEG_DETAIL_MINUTES} minutes of the marked time; '
                   f'it covers {min(when.values()):%H:%M:%S} to {max(when.values()):%H:%M:%S}.)')

    def flush():
        nonlocal omitted
        if omitted:
            out.append(f'... {omitted} progress lines omitted ...')
            omitted = 0
    for i, l in enumerate(lines):
        if i in stalls:
            flush()
            out.append(stalls[i])
        if i == zone_first:
            flush()
            out.append(f'... one progress line every 10s from here to {when[zone_last]:%H:%M:%S} '
                       f'({FFMPEG_DETAIL_MINUTES} minutes either side of the marked time) ...')
        if i in quiet and not (zone_first is not None and zone_first <= i <= zone_last):
            quiet.discard(i)
        if i in quiet and i not in stalls:
            continue
        if i in prog and i not in keep_prog:
            omitted += 1
            continue
        if i in prog:
            flush()
        if i < head or i in keep_prog or re.search(
                r'Stream #|Input #|Output #|Duration|Error|error|Warn|warn|fail|Invalid|corrupt|'
                r'non-monoton|discontinu|exit|Exiting|Conversion failed|bitrate|Reconfiguring', l):
            flush()
            out.append(red.text(_scrub_media(l)))
    flush()
    return out


class ViewingHistory:
    """Who watched which channel on which device, and when.

    Emby's own logs name the device but not the person, and this proxy's log
    names neither, so a suggestion could not say who was watching without
    this. Kept beside the other state files, never put in an export, and
    trimmed to a week (the furthest back a problem can be marked).
    """
    KEEP_DAYS = 7
    JOIN_GAP = 180          # seconds; a shorter gap (a pause, a missed poll) is one sitting
    SAVE_EVERY = 300
    MAX_SPANS = 20000

    def __init__(self, path: str):
        self.path = path
        self.spans: List[dict] = []
        self._open: Dict[tuple, dict] = {}
        self._dirty = False
        self._saved = time.time()
        self._load()

    def _load(self):
        try:
            with open(self.path, encoding='utf-8') as f:
                data = json.load(f)
        except (OSError, ValueError):
            return
        floor = time.time() - self.KEEP_DAYS * 86400
        for s in data if isinstance(data, list) else []:
            try:
                span = {'c': str(s['c']), 'u': str(s.get('u') or ''), 'd': str(s.get('d') or ''),
                        's': int(s['s']), 'e': int(s['e'])}
            except (KeyError, TypeError, ValueError):
                continue
            if span['e'] >= floor and span['s'] <= span['e']:
                self.spans.append(span)
        self.spans = self.spans[-self.MAX_SPANS:]
        for span in self.spans:
            self._open[(span['c'], span['u'], span['d'])] = span

    def observe(self, watching: Iterable[tuple], now: Optional[float] = None):
        """watching: (channel, user, device) for everyone playing right now."""
        now = int(now if now is not None else time.time())
        for channel, user, device in set(watching):
            if not channel:
                continue
            user = '' if not user or user == 'unknown' else str(user)
            device = '' if not device or device == 'unknown' else str(device)
            key = (str(channel), user, device)
            span = self._open.get(key)
            if span and now - span['e'] <= self.JOIN_GAP:
                span['e'] = now
            else:
                span = {'c': key[0], 'u': user, 'd': device, 's': now, 'e': now}
                self.spans.append(span)
                self._open[key] = span
            self._dirty = True
        floor = now - self.KEEP_DAYS * 86400
        if self.spans and (self.spans[0]['e'] < floor or len(self.spans) > self.MAX_SPANS):
            self.spans = [s for s in self.spans if s['e'] >= floor][-self.MAX_SPANS:]
            keep = {id(s) for s in self.spans}
            self._open = {k: s for k, s in self._open.items() if id(s) in keep}
        if self._dirty and now - self._saved >= self.SAVE_EVERY:
            self.save()

    def save(self):
        if not self._dirty:
            return
        try:
            tmp = self.path + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(self.spans, f, separators=(',', ':'))
            os.replace(tmp, self.path)
            self._dirty = False
        except OSError as e:
            logger.warning(f"Could not save {self.path}: {_err(e)}")
        self._saved = time.time()

    def during(self, start: float, end: float, channel: Optional[str] = None) -> List[dict]:
        return [s for s in self.spans if s['s'] <= end and s['e'] >= start
                and (channel is None or s['c'] == channel)]

    def since(self) -> Optional[float]:
        return min((s['s'] for s in self.spans), default=None)

    def names(self) -> Set[Tuple[str, str]]:
        out = set()
        for s in self.spans:
            if s['u']:
                out.add(('user', s['u']))
            if s['d']:
                out.add(('device', s['d']))
        return out


class PlayStats:
    """Seven days of play history, for the account report card, channel
    history and start-up times.

    Requests are counted per hour per account: a playlist reload every few
    seconds is far too many to keep one by one. Rarer things (a start, a
    hold, a freeze, an account switch) are kept one by one. Holds account
    ids and channel names only, never a person, and is never put in an export.
    """
    KEEP_DAYS = 7
    SAVE_EVERY = 300
    MAX_EVENTS = 50000
    KINDS = ('start', 'hold', 'freeze', 'switch')
    OUTCOMES = ('ok', 'refused', 'failed')
    # Worst first: a freeze is what a viewer sees, a hold is a covered stall,
    # a switch is usually invisible.
    WEIGHT = {'freeze': 3, 'hold': 2, 'switch': 1}

    def __init__(self, path: Optional[str]):
        self.path = path
        self.req: Dict[int, Dict[str, List[int]]] = {}
        self.events: List[list] = []
        self._dirty = False
        self._saved = time.time()
        self._load()

    def _load(self):
        if not self.path:
            return
        try:
            with open(self.path, encoding='utf-8') as f:
                data = json.load(f)
        except (OSError, ValueError):
            return
        if not isinstance(data, dict):
            return
        floor = time.time() - self.KEEP_DAYS * 86400
        for hour, accts in (data.get('req') or {}).items() if isinstance(data.get('req'), dict) else ():
            try:
                h = int(hour)
            except (TypeError, ValueError):
                continue
            if h * 3600 < floor - 3600 or not isinstance(accts, dict):
                continue
            for acct, counts in accts.items():
                if (isinstance(counts, list) and len(counts) == 3
                        and all(isinstance(n, int) and not isinstance(n, bool) and n >= 0 for n in counts)):
                    self.req.setdefault(h, {})[str(acct)] = list(counts)
        for ev in data.get('ev') or [] if isinstance(data.get('ev'), list) else []:
            try:
                t, kind, acct, channel = float(ev[0]), str(ev[1]), str(ev[2] or ''), str(ev[3] or '')
                value = ev[4] if len(ev) > 4 else None
            except (TypeError, ValueError, IndexError, KeyError):
                continue
            if kind not in self.KINDS or not math.isfinite(t) or t < floor or t > time.time() + 86400 or not channel:
                continue
            if kind == 'start':
                if (not isinstance(value, (int, float)) or isinstance(value, bool)
                        or not math.isfinite(value) or value < 0):
                    continue
                value = float(value)
            else:
                value = None
            self.events.append([t, kind, acct, channel, value])
        self.events.sort(key=lambda e: e[0])
        self.events = self.events[-self.MAX_EVENTS:]

    def _trim(self, now: float):
        floor = now - self.KEEP_DAYS * 86400
        old = [h for h in self.req if (h + 1) * 3600 < floor]
        for h in old:
            del self.req[h]
        if self.events and (self.events[0][0] < floor or len(self.events) > self.MAX_EVENTS):
            self.events = [e for e in self.events if e[0] >= floor][-self.MAX_EVENTS:]

    def request(self, account: str, outcome: str, now: Optional[float] = None):
        """One provider request by `account`: ok, refused or failed."""
        if outcome not in self.OUTCOMES or not account:
            return
        now = time.time() if now is None else now
        counts = self.req.setdefault(int(now // 3600), {}).setdefault(str(account), [0, 0, 0])
        counts[self.OUTCOMES.index(outcome)] += 1
        self._dirty = True
        self._trim(time.time())

    def note(self, kind: str, account: str, channel: str, value: Optional[float] = None,
             now: Optional[float] = None):
        if kind not in self.KINDS or not channel:
            return
        now = time.time() if now is None else now
        self.events.append([now, kind, str(account or ''), str(channel),
                            float(value) if kind == 'start' and value is not None else None])
        self._dirty = True
        self._trim(time.time())

    def _window(self, now: Optional[float], hours: float):
        now = time.time() if now is None else now
        return now - hours * 3600, now

    def account_report(self, now: Optional[float] = None) -> Dict[str, dict]:
        start, end = self._window(now, self.KEEP_DAYS * 24)
        out: Dict[str, dict] = {}
        for h, accts in self.req.items():
            if (h + 1) * 3600 <= start or h * 3600 > end:
                continue
            for acct, (good, refused, failed) in accts.items():
                a = out.setdefault(acct, {'requests': 0, 'ok': 0, 'refused': 0, 'failed': 0,
                                          'starts': 0, '_sum': 0.0})
                a['ok'] += good; a['refused'] += refused; a['failed'] += failed
                a['requests'] += good + refused + failed
        for t, kind, acct, channel, value in self.events:
            if kind != 'start' or not acct or not start <= t <= end:
                continue
            a = out.setdefault(acct, {'requests': 0, 'ok': 0, 'refused': 0, 'failed': 0,
                                      'starts': 0, '_sum': 0.0})
            a['starts'] += 1
            a['_sum'] += value
        for a in out.values():
            a['ok_share'] = a['ok'] / a['requests'] if a['requests'] else None
            a['startup_avg'] = a['_sum'] / a['starts'] if a['starts'] else None
            del a['_sum']
        return out

    def channel_history(self, now: Optional[float] = None, limit: int = 20) -> List[dict]:
        start, end = self._window(now, self.KEEP_DAYS * 24)
        per: Dict[str, dict] = {}
        for t, kind, acct, channel, value in self.events:
            if kind not in self.WEIGHT or not start <= t <= end:
                continue
            c = per.setdefault(channel, {'channel': channel, 'holds': 0, 'freezes': 0,
                                         'switches': 0, 'last': t})
            c[{'hold': 'holds', 'freeze': 'freezes', 'switch': 'switches'}[kind]] += 1
            c['last'] = max(c['last'], t)
        rows = list(per.values())
        rows.sort(key=lambda c: (c['freezes'] * 3 + c['holds'] * 2 + c['switches'], c['last']),
                  reverse=True)
        return rows[:limit]

    def startup(self, hours: float = 24, now: Optional[float] = None) -> dict:
        start, end = self._window(now, hours)
        starts = [(value, channel) for t, kind, acct, channel, value in self.events
                  if kind == 'start' and start <= t <= end]
        if not starts:
            return {'count': 0, 'avg': None, 'slowest': None}
        slow = max(starts, key=lambda x: x[0])
        return {'count': len(starts), 'avg': sum(v for v, _ in starts) / len(starts),
                'slowest': {'channel': slow[1], 'seconds': slow[0]}}

    def since(self) -> Optional[float]:
        times = [h * 3600 for h in self.req] + [e[0] for e in self.events[:1]]
        return min(times) if times else None

    def save(self, force: bool = False):
        if not self.path or not self._dirty:
            return
        if not force and time.time() - self._saved < self.SAVE_EVERY:
            return
        try:
            tmp = self.path + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump({'req': {str(h): a for h, a in self.req.items()}, 'ev': self.events},
                          f, separators=(',', ':'))
            os.replace(tmp, self.path)
            self._dirty = False
        except OSError as e:
            logger.warning(f"Could not save {self.path}: {_err(e)}")
        self._saved = time.time()


class ProblemScan:
    """Finds the moments in this proxy's log worth marking as a problem.

    Severity 3: the viewer most likely saw it (a freeze, a stop, a channel
    that would not start). 2: the proxy worked around something, which may
    have shown as a short stall. 1: retried hiccups nobody should notice.
    """
    GROUP_GAP = 120          # seconds; events on one channel closer than this are one moment
    MAX_MOMENTS = 60
    # (pattern on the message, severity, plain-language title, kind key). First match wins.
    # The page words each kind key (what happened, whether to act).
    RULES = [
        (r"\[HOLD\] '.+' refused on every account", 3, 'The provider refused it on every account', 'refused_all'),
        (r"\[HOLD\] '.+' still refused after", 3, 'Stopped after the provider kept refusing', 'refused_stop'),
        (r"\[BACKOFF\] \d+ different sources", 3, 'Provider trouble on several accounts at once', 'backoff_many'),
        (r"\[BACKOFF\] rate limit backoff has lasted", 3, 'The provider kept limiting requests', 'backoff_long'),
        (r"segment download .* the media server will ask for it again", 3, 'A piece of video could not be downloaded', 'segment_lost'),
        (r"- ending the ingest", 3, 'The stream was ended because it could not load', 'ingest_ended'),
        (r"could not start: the provider refused several accounts at once", 2,
         'Waited for the provider to stop refusing', 'burst_wait'),
        (r"no playlist available from any source", 3, 'No account could play it', 'no_source'),
        (r"all sources failing", 3, 'Every account was failing', 'all_failing'),
        (r"\[CHANNEL-DOWN\]", 3, 'Channel marked down', 'channel_down'),
        (r"\[PROVIDER-DOWN\] '.+' marked as down", 3, 'Channel marked down', 'channel_down'),
        (r"\[FAILOVER\] '.+' - failed on \d+ sources", 3, 'Channel marked down', 'channel_down'),
        (r"\[FAILOVER\] '.+' max retries exceeded", 3, 'Gave up after several accounts failed', 'gave_up'),
        (r"never started playing after", 3, 'It never started playing', 'never_started'),
        (r"\[CHANNEL-ISSUE\]", 2, 'The channel kept failing', 'channel_issue'),
        (r"\[FAILOVER\] '.+' - ", 2, 'Moved to another account after a failure', 'failover'),
        (r"\[SLOW\] '.+' is coming in slowly", 3, 'The provider sent it slower than it plays', 'slow_feed'),
        (r"\[SLOW\] '.+' switched source", 2, 'Moved to another account mid-stream', 'rotate'),
        (r"\[ROTATE\]", 2, 'Moved to another account mid-stream', 'rotate'),
        (r"\[REFRESH\] '.+' switched source", 2, 'Moved to another account mid-stream', 'rotate'),
        (r"refused again .* after a fresh token", 2, 'An account was refused, moved to another', 'token_refused'),
        (r"provider feed restarted", 2, 'The provider restarted the feed', 'feed_restart'),
        (r"\[STARVE\]", 2, 'Long gap between playlist reloads', 'starve'),
        (r"first failing reload", 2, 'A playlist reload failed', 'reload_failed'),
        (r"absent from Emby for .*\(confirmed missing", 2, 'Playback disappeared from the media server', 'emby_missing'),
        (r"\[EMBY-KILL\]", 2, 'The media server transcode had to be ended', 'emby_kill'),
        (r"\[SEGMENT\] playlist was served but the edge", 2, "The provider's video server refused", 'edge_refused'),
        (r"\[BACKOFF\] source \d+ returned", 2, 'The provider limited requests', 'backoff_one'),
        (r"segment download .* trying it again", 1, 'A download hiccup, retried', 'segment_retry'),
        (r"\[ZOMBIE\]", 1, 'A stream kept being restarted', 'zombie'),
        (r"\[SERVE\] '.+' (?:candidate )?source \d+ (?:got|returned) ", 1, 'An account did not answer once', 'no_answer'),
        (r"\[SERVE\] resolve for '.+' on source \d+ returned", 1, 'An account did not answer once', 'no_answer'),
    ]
    _RULES = [(re.compile(p), sev, title, kind) for p, sev, title, kind in RULES]
    _KEYS = ('[HOLD]', '[BACKOFF]', '[SERVE]', '[CHANNEL-', '[PROVIDER-DOWN]', '[FAILOVER]',
             '[ROTATE]', '[REFRESH]', '[STARVE]', '[SLOW]', '[EMBY-KILL]', '[SEGMENT]', '[ZOMBIE]', "Stream '")
    _LINE = re.compile(r'(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ - (\w+) - (.*)')
    _CHANNEL = re.compile(r"'(.{1,120}?)'(?=[\s:,.)]|$)")      # 'Women's Sports HD' is one name

    @classmethod
    def classify(cls, line: str) -> Optional[dict]:
        if not any(k in line for k in cls._KEYS):
            return None
        m = cls._LINE.match(line)
        if not m:
            return None
        ts, level, msg = m.groups()
        if level == 'DEBUG' or msg.startswith(('[REPORT]', '[AUTH]', '[EXPORT]', '[EMAIL]')):
            return None   # a typed note could quote anything
        for rx, sev, title, kind in cls._RULES:
            if rx.search(msg):
                ch = cls._CHANNEL.search(msg)
                return {'t': ts, 'sev': sev, 'title': title, 'kind': kind,
                        'channel': ch.group(1) if ch else None}
        return None

    @classmethod
    def group(cls, events: List[dict]) -> List[dict]:
        """Events (oldest first) -> moments, one per burst on one channel."""
        open_: Dict[Optional[str], dict] = {}
        moments: List[dict] = []
        for ev in events:
            t = datetime.strptime(ev['t'], '%Y-%m-%d %H:%M:%S')
            m = open_.get(ev['channel'])
            if m is None or (t - m['_until']).total_seconds() > cls.GROUP_GAP:
                m = {'_at': t, '_until': t, 'channel': ev['channel'], 'severity': 0,
                     'title': '', 'kind': '', 'counts': Counter()}
                open_[ev['channel']] = m
                moments.append(m)
            m['_until'] = t
            m['counts'][ev['title']] += 1
            if ev['sev'] > m['severity']:
                m['severity'], m['title'], m['kind'] = ev['sev'], ev['title'], ev.get('kind', '')
        return moments


class ProviderCodeStats:
    WINDOW = 60          # seconds either side of a failure to look for other accounts working
    BURST = 10           # seconds either side for "several accounts at once"
    MIN_EVENTS = 5       # no suggestion below this many judged events
    STRONG_EVENTS = 15
    DOMINANT = 0.7       # share of events that must agree
    ATTENTION_MIN = 3    # unlisted codes seen this often in 7 days get a dashboard notice
    SAVE_EVERY = 60
    KEEP_DAYS = 30       # an answer not seen for this long is forgotten
    MAX_CODES = 200      # and only this many are kept, newest first
    REPEAT = 10          # the same code from the same account this soon is one incident

    def __init__(self, path: Optional[str] = 'provider_codes.json'):
        self.path = path
        self.codes: Dict[str, dict] = {}
        self.pending: List[Tuple[float, str, str]] = []
        self.recent_fail: deque = deque()
        self.recent_ok: Dict[str, deque] = {}
        self.since: Optional[float] = None
        self.last_hit: Dict[Tuple[str, str], float] = {}
        self.hints_dismissed: set = set()
        self.dirty = False
        self.last_save = 0.0
        self.load()

    # -- keys ---------------------------------------------------------------
    @staticmethod
    def _body_key(body: str) -> Tuple[str, str]:
        text = page_text(body)
        if text == '(empty response)':
            return 'body:(empty)', text
        masked = re.sub(r'https?://\S+', '[link]', text)
        # Numbers and request ids differ on every page: they make no new entry.
        norm = re.sub(r'\b(?=[a-f]*\d)[0-9a-f]{8,}\b|\d+', '#', masked.lower())[:80].strip()
        return f"body:{norm}", masked[:120]

    # -- recording ----------------------------------------------------------
    def record_fail(self, status: int, account: str, body: Optional[str] = None,
                    now: Optional[float] = None):
        if not status:
            return            # a hang has no code to sort
        now = time.time() if now is None else now
        if 200 <= status < 300:
            key, sample = self._body_key(body or '')
        else:
            key, sample = str(status), None
        # One refusal is followed by quick retries on the same URL; they are
        # the same incident, not more evidence.
        prev = self.last_hit.get((key, account))
        self.last_hit[(key, account)] = now
        if prev is not None and 0 <= now - prev < self.REPEAT:
            agg = self.codes.get(key)
            if agg is not None:
                agg['last'] = now
            return
        agg = self.codes.get(key)
        if agg is None:
            agg = self.codes[key] = {'status': status, 'sample': sample, 'count': 0,
                                     'isolated': 0, 'widespread': 0, 'unclear': 0,
                                     'accounts': {}, 'first': now, 'last': now, 'days': {}}
        agg['count'] += 1
        agg['last'] = now
        agg['accounts'][account] = agg['accounts'].get(account, 0) + 1
        day = _to_local(datetime.fromtimestamp(now, timezone.utc)).strftime('%Y-%m-%d')
        agg['days'][day] = agg['days'].get(day, 0) + 1
        if len(agg['days']) > 14:
            for d in sorted(agg['days'])[:-14]:
                del agg['days'][d]
        if self.since is None:
            self.since = now
        self.pending.append((now, key, account))
        self.recent_fail.append((now, key, account))
        self.dirty = True

    def record_ok(self, account: str, now: Optional[float] = None):
        now = time.time() if now is None else now
        dq = self.recent_ok.setdefault(account, deque())
        if not dq or now - dq[-1] >= 1:      # one per second is plenty
            dq.append(now)

    # -- judging ------------------------------------------------------------
    def evaluate(self, now: Optional[float] = None):
        """Judge each failure once its window has passed."""
        now = time.time() if now is None else now
        ready = [e for e in self.pending if now - e[0] >= self.WINDOW]
        if ready:
            self.pending = [e for e in self.pending if now - e[0] < self.WINDOW]
        for t0, key, account in ready:
            others = {a for (t1, k, a) in self.recent_fail
                      if k == key and a != account and abs(t1 - t0) <= self.BURST}
            others_ok = any(t0 - self.WINDOW <= x <= t0 + self.WINDOW
                            for a, dq in self.recent_ok.items() if a != account for x in dq)
            agg = self.codes.get(key)
            if agg is None:
                continue          # history was cleared meanwhile
            # .get: an older or hand-edited provider_codes.json may lack a counter.
            verdict = 'widespread' if len(others) >= 2 else 'isolated' if not others and others_ok else 'unclear'
            agg[verdict] = agg.get(verdict, 0) + 1
            self.dirty = True
        old = {k for k, a in self.codes.items() if now - a.get('last', now) > self.KEEP_DAYS * 86400}
        if len(self.codes) - len(old) > self.MAX_CODES:
            by_age = sorted((k for k in self.codes if k not in old), key=lambda k: self.codes[k].get('last', 0))
            old.update(by_age[:-self.MAX_CODES])
        for k in old:
            del self.codes[k]
            self.dirty = True
        keep = now - (self.WINDOW + self.BURST) * 2
        self.last_hit = {k: v for k, v in self.last_hit.items() if v >= keep}
        while self.recent_fail and self.recent_fail[0][0] < keep:
            self.recent_fail.popleft()
        for dq in self.recent_ok.values():
            while dq and dq[0] < keep:
                dq.popleft()

    @staticmethod
    def _phrase_from(sample: str) -> str:
        words = re.findall(r"[A-Za-z][A-Za-z' ]{2,}", sample or '')
        phrase = (words[0] if words else (sample or '')).strip()
        return phrase[:40].strip()

    def suggest(self, agg: dict) -> dict:
        """A suggested meaning with the reason, judged from behaviour."""
        status = agg['status']
        body = 200 <= status < 300
        judged = agg['isolated'] + agg['widespread'] + agg['unclear']
        current = ProviderResponses.classify_body(agg['sample']) if body \
            else ProviderResponses.classify(status)
        # The listed phrases this page matches: what would have to come off
        # Provider-side error text for it to count against the account again.
        sample = (agg['sample'] or '').lower()
        listed = [p for p in ProviderResponses.provider_error_text
                  if p and p.lower() in sample] if body else []
        out = {'current': current, 'judged': judged, 'meaning': None, 'phrase': None,
               'change': False, 'strength': None, 'reason': '', 'remove': []}
        if judged < self.MIN_EVENTS:
            out['reason'] = f"Not enough to go on yet ({judged} of {self.MIN_EVENTS} needed)."
            return out
        iso, wide = agg['isolated'] / judged, agg['widespread'] / judged
        # Clear: most events agree. Leaning: at least half agree and the
        # other pattern is less than half as common. Leaning is only "likely".
        lean_iso = iso >= self.DOMINANT or (iso >= 0.5 and iso >= 2 * wide)
        lean_wide = wide >= self.DOMINANT or (wide >= 0.5 and wide >= 2 * iso)
        clear = max(iso, wide) >= self.DOMINANT
        out['strength'] = 'strong' if clear and judged >= self.STRONG_EVENTS else 'likely'
        if lean_iso:
            out['meaning'] = 'refused'
            out['reason'] = (f"It {'mostly ' if not clear else ''}hit one account at a time "
                             f"({agg['isolated']} of {judged}) while other accounts kept working, "
                             f"which points at the account.")
        elif lean_wide:
            many = f"{'mostly ' if not clear else ''}several accounts at once ({agg['widespread']} of {judged})"
            if body:
                out['meaning'] = 'provider_error'
                out['phrase'] = self._phrase_from(agg['sample'])
                out['reason'] = (f"This page hit {many}, so it is the provider failing, not an account. "
                                 f"Adding its wording as a provider-side phrase stops accounts being blamed.")
            elif 500 <= status <= 599:
                out['meaning'] = 'provider_error'
                out['reason'] = (f"A {status} means the provider's own server failed, and it hit {many}.")
            elif status == 429:
                out['meaning'] = 'rate_limit'
                out['reason'] = f"429 is the standard \"too many requests\" code, and it hit {many}."
            else:
                out['meaning'] = current if current in ('refused', 'rate_limit') else 'rate_limit'
                out['reason'] = (f"It hit {many}, so it is about your connection, not one account. "
                                 f"\"Account refused\" and \"Rate limited\" both pause and retry when "
                                 f"that happens, so either works.")
        else:
            out['reason'] = (f"No clear pattern yet: {agg['isolated']} one account at a time, "
                             f"{agg['widespread']} several at once, {agg['unclear']} unclear.")
            return out
        # For a page, current is provider_error exactly when a listed phrase
        # matches, so this one comparison covers both directions.
        out['change'] = out['meaning'] != current
        if out['change'] and body and out['meaning'] == 'refused':
            # Evidence points at the account, but a listed phrase makes it a
            # provider-side error. Saying "looks right" here hid the conflict.
            out['remove'] = listed
            names = ', '.join(f'"{p}"' for p in listed)
            out['reason'] += (f" It is handled as a provider-side error only because {names} "
                              f"{'is' if len(listed) == 1 else 'are'} on your Provider-side error text list.")
        return out

    def summary(self, now: Optional[float] = None, names: Optional[Dict[str, str]] = None) -> List[dict]:
        now = time.time() if now is None else now
        self.evaluate(now)
        names = names or {}
        today = _to_local(datetime.fromtimestamp(now, timezone.utc)).date()
        week = {(today - timedelta(days=i)).isoformat() for i in range(7)}   # a 23-hour day skips none
        listed = (ProviderResponses.refused_codes | ProviderResponses.rate_limit_codes
                  | ProviderResponses.provider_error_codes)
        items = []
        for key, agg in self.codes.items():
            s = self.suggest(agg)
            status = agg['status']
            body = 200 <= status < 300
            explicit = body or status in listed
            last7 = sum(n for d, n in agg['days'].items() if d in week)
            attention = (not explicit and last7 >= self.ATTENTION_MIN) or \
                        (s['change'] and s['meaning'] is not None)
            seen = agg.get('dismissed')
            dismissed = bool(seen) and seen.get('current') == s['current'] \
                and seen.get('meaning') == s['meaning']
            attention = attention and not dismissed
            accounts = sorted(agg['accounts'].items(), key=lambda kv: -kv[1])
            items.append({
                'key': key, 'status': status, 'body': body, 'sample': agg['sample'],
                'count': agg['count'], 'last7': last7,
                'first_seconds_ago': max(0, int(now - agg['first'])),
                'last_seconds_ago': max(0, int(now - agg['last'])),
                'accounts': [{'name': names.get(a, f'{a} (removed)' if names else a), 'count': n}
                             for a, n in accounts],
                'pattern': {'isolated': agg['isolated'], 'widespread': agg['widespread'],
                            'unclear': agg['unclear'], 'pending': sum(1 for e in self.pending if e[1] == key)},
                'explicit': explicit, 'attention': attention, 'dismissed': dismissed, **s,
            })
        items.sort(key=lambda i: (not i['attention'], -i['count']))
        return items

    # Codes most providers send when their own server fails. Offered while the
    # Provider-side error list is empty, until Keep is pressed (new installs get them
    # through the sample config.ini; the code default stays empty).
    DEFAULT_HINTS = {'default:provider_error': ('provider.provider_error_codes', (500, 502, 503, 504))}

    def default_hint(self) -> Optional[dict]:
        key = 'default:provider_error'
        # Nothing to offer when unlisted codes already count as the provider's fault.
        if key in self.hints_dismissed or ProviderResponses.provider_error_codes \
                or ProviderResponses.other_codes == 'provider_error':
            return None
        taken = ProviderResponses.refused_codes | ProviderResponses.rate_limit_codes
        setting, codes = self.DEFAULT_HINTS[key]
        free = [c for c in codes if c not in taken]
        return {'key': key, 'codes': free, 'list': setting} if free else None

    def dismiss(self, key: str, now: Optional[float] = None) -> bool:
        """Keep things as they are: hide this code until its advice changes."""
        if key in self.DEFAULT_HINTS:
            self.hints_dismissed.add(key)
            self.dirty = True
            self.save(force=True)
            return True
        self.evaluate(now)
        agg = self.codes.get(key)
        if agg is None:
            return False
        s = self.suggest(agg)
        agg['dismissed'] = {'current': s['current'], 'meaning': s['meaning']}
        self.dirty = True
        self.save(force=True)
        return True

    def clear(self):
        self.codes.clear()
        self.pending.clear()
        self.recent_fail.clear()
        self.last_hit.clear()
        self.since = None
        self.dirty = True
        self.save(force=True)

    # -- persistence --------------------------------------------------------
    def load(self):
        if not self.path or not os.path.exists(self.path):
            return
        try:
            with open(self.path, encoding='utf-8') as f:
                data = json.load(f)
            if not isinstance(data, dict) or not isinstance(data.get('codes', {}), dict):
                raise ValueError('not a provider code history')
            blank = {'sample': None, 'count': 0, 'isolated': 0, 'widespread': 0, 'unclear': 0,
                     'first': time.time(), 'last': time.time()}
            self.codes = {k: {**blank, 'accounts': {}, 'days': {}, **v} for k, v in data.get('codes', {}).items()
                          if isinstance(v, dict) and isinstance(v.get('status'), int)}
            self.since = data.get('since')
            seen = data.get('hints_dismissed')
            self.hints_dismissed = ({k for k in seen if isinstance(k, str) and k in self.DEFAULT_HINTS}
                                    if isinstance(seen, list) else set())
        except (OSError, ValueError) as e:
            logger.warning(f"Provider code history not loaded ({_err(e)}); starting fresh")
            self.codes = {}

    def save(self, force: bool = False, now: Optional[float] = None):
        now = time.time() if now is None else now
        if not self.path or not self.dirty or (not force and now - self.last_save < self.SAVE_EVERY):
            return
        tmp = self.path + '.tmp'
        try:
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump({'version': 1, 'since': self.since, 'codes': self.codes,
                           'hints_dismissed': sorted(self.hints_dismissed)}, f)
            os.replace(tmp, self.path)
            self.dirty = False
            self.last_save = now
        except OSError as e:
            logger.warning(f"Provider code history not saved: {_err(e)}")


# ---------------------------------------------------------------------------
# Settings editable from the dashboard
#
# One list drives the settings page, validation and config.ini writes. Every
# setting here takes effect live: the code reads these values each time it
# uses them, so saving never needs a restart. [server] host and port are left
# out on purpose: the port must match the container's port mapping.
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Setting:
    section: str
    option: str
    group: str
    label: str
    help: str = ''
    kind: str = 'int'      # int | float | bool | text | secret | time | url | source
                           # | codes | phrases | choice | line | email
    min: Optional[float] = None
    max: Optional[float] = None
    unit: str = ''
    default: object = None
    row: str = ''          # settings sharing a row label are drawn on one line
    options: Tuple[Tuple[str, str], ...] = ()   # (value, label) for kind 'choice'

    @property
    def key(self) -> str:
        return f"{self.section}.{self.option}"


SETTINGS_GROUPS = (
    ('accounts', 'Accounts', 'Names, watch-time limits and how accounts are shared out.'),
    ('emby', 'Media server', 'The media server that plays these channels, and how its sessions are read to tell whether anyone is still watching. Playback monitoring currently supports Emby; any player that accepts an M3U tuner can use the playlist itself.'),
    ('serving', 'Playlist serving', 'How playlists are fetched from the provider and handed to the media server.'),
    ('rotation', 'Account rotation', 'When a channel moves to a different account.'),
    ('provider', 'Provider responses',
     'What each HTTP status from the provider means. Providers use different codes, so check '
     'these after switching provider: the Logs show every code with the meaning it was given.'),
    ('protection', 'Provider protection', 'Backoffs that keep the proxy from hammering the provider portal.'),
    ('down', 'Down channels', 'Channels the provider is not serving, what viewers see meanwhile, and orphaned ingests.'),
    ('logging', 'Logging', 'Size limits for m3u_manager.log. Older logs are kept as .1, .2 and so on.'),
    ('security', 'Sign-in and access',
     'Who can open this dashboard, and what the media server needs to fetch channels. Users, two-step sign-in '
     'and the media server key itself are under People.'),
    ('notify', 'Notifications',
     'Tell people when something happens, by email, Discord, ntfy (phone push) or Home Assistant. Set up a '
     'destination, then choose what goes where. Nothing is sent to a destination left blank.'),
    ('email', 'Email (optional)',
     'Lets an account with a linked, confirmed email address sign in with it, get password reset codes by email, '
     'and hear about changes to its sign-in. Leave it off to use only the local recovery options. The Guide shows '
     'how to make an app password with common providers. Outlook, Hotmail and Microsoft 365 accounts cannot be used '
     'to send: Microsoft no longer accepts app passwords for this.'),
)


# Rarely changed settings, folded under "Advanced" in each Settings group.
ADVANCED_SETTINGS = frozenset({
    'failover.source_map_ttl',
    'failover.missing_polls_before_failover', 'failover.blip_polls', 'failover.never_started_seconds',
    'failover.ghost_confirm_timeout', 'failover.ghost_unconfirmed_timeout',
    'failover.playlist_fetch_retries', 'failover.playlist_stale_seconds_hang', 'failover.refusal_repeat_minutes',
    'failover.mark_feed_restarts', 'failover.segment_stall_seconds', 'failover.endlist_grace_rounds',
    'failover.segment_probe_recheck_seconds', 'failover.lock_wait_seconds', 'failover.request_coalesce_seconds',
    'failover.rotation_max_per_request', 'failover.failure_probe_accounts', 'failover.starvation_gap_seconds', 'failover.slow_feed_percent',
    'failover.transport_backoff_sources', 'failover.transport_backoff_window',
    'failover.rate_limit_probe_interval', 'failover.rate_limit_max_seconds', 'failover.cache_refresh_stagger',
    'failover.zombie_resurrect_window', 'failover.zombie_endlist_after', 'failover.down_retest_batch',
})


def _f(option, group, label, help='', lo=None, hi=None, unit='s', kind='int'):
    """A [failover] setting; its default is the code default."""
    return Setting('failover', option, group, label, help, kind, lo, hi,
                   '' if kind == 'bool' else unit, FAILOVER_DEFAULTS[option])


# Dashboard color themes each person picks for themselves; the first of each is the default.
THEME_MODES = ('dark', 'dim', 'tinted', 'black', 'light')
THEME_ACCENTS = ('indigo', 'violet', 'pink', 'rose', 'orange', 'green', 'teal', 'blue')


def theme_of(user: dict) -> dict:
    t = user.get('theme') if isinstance(user.get('theme'), dict) else {}
    return {'mode': t.get('mode') if t.get('mode') in THEME_MODES else THEME_MODES[0],
            'accent': t.get('accent') if t.get('accent') in THEME_ACCENTS else THEME_ACCENTS[0]}


# What can be sent, and where. (key, label, help)
NOTIFY_EVENTS = (
    ('provider_down', 'Provider down', 'The provider stops answering on every account, and again when it is back.'),
    ('account_expiring', 'Account ending', 'An account ends within a week, or has ended.'),
    ('account_refused', 'Account refused', 'The provider keeps refusing an account, so it is flagged.'),
    ('channel_down', 'Channel down', 'A channel stays down at the provider longer than the time set below.'),
    ('test_finished', 'Test finished', 'A channel test you started in Troubleshoot finishes.'),
)
def channel_test_summary(channel: str, results: list) -> str:
    """One sentence for a finished Test a channel run; skipped accounts are named apart, not counted as failures."""
    works = sum(1 for r in results if r.get('state') == 'works')
    skipped = sum(1 for r in results if r.get('state') == 'skipped')
    tried = len(results) - skipped
    if not skipped:
        return f"{channel} works on {works} of {len(results)} account{'' if len(results) == 1 else 's'}."
    if not tried:
        return f"{channel} was not tested: all {skipped} accounts were skipped." if skipped > 1 \
            else f"{channel} was not tested: its only account was skipped."
    return (f"{channel} works on {works} of {tried} account{'' if tried == 1 else 's'} tested; "
            f"{skipped} {'was' if skipped == 1 else 'were'} skipped.")


NOTIFY_DESTS = (('email', 'Email'), ('discord', 'Discord'), ('ntfy', 'ntfy'), ('ha', 'Home Assistant'))

NOTIFY_SETTINGS = (
    Setting('notify', 'email_to', 'notify', 'Email to',
            'The address that gets notifications by email. Sent through the Email settings.', 'email', default=''),
    Setting('notify', 'discord_url', 'notify', 'Discord webhook',
            "In Discord: the channel's settings, Integrations, Webhooks, New Webhook, Copy Webhook URL. "
            'Stored in config.ini; never shown here.', 'secret', default=''),
    Setting('notify', 'ntfy_url', 'notify', 'ntfy topic',
            'The full topic address, such as https://ntfy.sh/a-long-private-name, or one on your own ntfy server. '
            'Subscribe to the same topic in the ntfy app. Stored in config.ini; never shown here.', 'secret', default=''),
    Setting('notify', 'ha_url', 'notify', 'Home Assistant webhook',
            'In Home Assistant: an automation with a Webhook trigger. Its address looks like '
            'http://homeassistant.local:8123/api/webhook/your-id. Stored in config.ini; never shown here.',
            'secret', default=''),
    Setting('notify', 'channel_down_minutes', 'notify', 'Channel down for',
            'How long a channel stays down at the provider before Channel down is sent.', 'int', 1, 1440, 'min', 10),
    Setting('notify', 'quiet_start', 'notify', 'Quiet hours from',
            'Nothing is sent from this time until the next. What happens meanwhile is sent as one summary when '
            'quiet hours end. 24-hour time; leave blank for none.', 'time', default=''),
    Setting('notify', 'quiet_end', 'notify', 'Quiet hours until',
            'When quiet hours end. 24-hour time.', 'time', default=''),
) + tuple(Setting('notify', f'{ev}_{dest}', 'notify', dlabel, help, 'bool', default=0 if ev == 'test_finished' else 1,
                  row=label)
          for ev, label, help in NOTIFY_EVENTS for dest, dlabel in NOTIFY_DESTS)

SETTINGS = (
    # Accounts
    Setting('accounts', 'watch_cap_hours', 'accounts', 'Watch-time cap',
            'An account that has served this long is taken out of rotation until the next reset.',
            'float', 0.5, 24, 'hours', 2.5),
    Setting('accounts', 'daily_reset', 'accounts', 'Daily reset',
            'Clears every account\'s watch time and failure counts at this time each day, '
            'without interrupting anything. 24-hour time. Leave blank to never reset.',
            'time', default='04:45'),
    _f('source_cooldown', 'accounts', 'Rest after use',
       'An account just handed out is skipped this long, so the provider can free the slot.', 0, 3600),
    _f('source_map_ttl', 'accounts', 'Assignment lifetime',
       'How long a channel keeps its account between requests. The media server opens each channel twice in quick succession, and this keeps both on one account.', 5, 600),
    _f('failover_hold_seconds', 'accounts', 'Hold after failover',
       'After a channel moves to another account because of a failure, the old account stays reserved this long.', 0, 3600),
    # Emby
    Setting('emby', 'url', 'emby', 'Server URL', 'For example http://192.168.1.10:8096', 'url',
            default=''),
    Setting('emby', 'api_key', 'emby', 'API key',
            'In Emby: Dashboard, Advanced, API Keys. Stored in config.ini; never shown here.', 'secret',
            default=''),
    _f('poll_interval', 'emby', 'Viewer check interval', 'How often the proxy asks the media server who is watching what.', 1, 60),
    _f('missing_polls_before_failover', 'emby', 'Missed checks before switching',
       'How many checks in a row a channel must be missing from the media server before the proxy treats it as failed and tries another account.',
       1, 120, 'polls'),
    _f('blip_polls', 'emby', 'Missed checks to ignore',
       'A channel missing from the media server for fewer checks than this is a reporting hiccup, never a failure.', 1, 120, 'polls'),
    _f('never_started_seconds', 'emby', 'Wait for playback to start',
       'How long a tune may go unconfirmed by the media server before it counts as never started.', 10, 600),
    _f('ghost_confirm_timeout', 'emby', 'Clean up after (was playing)',
       'A channel the media server has confirmed, then not seen for this long, is treated as ended and cleaned up.', 10, 3600),
    _f('ghost_unconfirmed_timeout', 'emby', 'Clean up after (never played)',
       'A channel the media server never confirmed is treated as stopped and cleaned up after this long.', 10, 3600),
    _f('kill_emby_transcode', 'emby', 'End media server transcodes',
       'When the proxy stops a channel, also stop the media server\'s conversion of it, so the viewer is not left on a spinning wheel.',
       kind='bool'),
    # Playlist serving
    _f('serve_playlist', 'serving', 'Proxy-served playlists',
       'On: the proxy serves each playlist and can switch accounts under a running stream. '
       'Off: the media server is redirected to the provider (legacy, no live rotation). Applies to new tune-ins.',
       kind='bool'),
    _f('playlist_timeout', 'serving', 'Provider request timeout',
       'Seconds before a playlist request to the provider is abandoned.', 1, 60),
    _f('playlist_fetch_retries', 'serving', 'Quick retries',
       'Retries against the same address before asking the provider for a fresh link.', 0, 10, 'tries'),
    _f('playlist_rotate_after', 'serving', 'Failures before switching',
       'Failed attempts on one account before switching to another.', 1, 10, 'tries'),
    _f('playlist_stale_seconds', 'serving', 'Stale playlist limit (refusals)',
       'How long the last good playlist is served while every account refuses.', 0, 3600),
    _f('playlist_stale_seconds_hang', 'serving', 'Stale playlist limit (hangs)',
       'The same limit when the portal hangs rather than refuses.', 0, 3600),
    _f('refusal_hold_seconds', 'serving', 'Refusal hold',
       'How long a playing stream rides out refusals before it is ended. 0 ends it at once.', 0, 600),
    _f('refusal_repeat_minutes', 'serving', 'Repeat refusal window',
       'If an account refuses a playing channel again within this many minutes of getting a fresh token, '
       'switch the channel to another account instead of asking for another token. 0 turns this off.', 0, 240, 'min'),
    _f('mark_feed_restarts', 'serving', 'Mark feed restarts',
       'When the provider restarts a channel, keep the numbering of its video pieces counting up and tell the media server '
       'there is a break, instead of handing it a playlist that starts over at 0.',
       kind='bool'),
    _f('smooth_timestamps', 'serving', 'Smooth feed restarts',
       'Send video through the proxy so that, when the provider restarts a feed with its clock back at zero, '
       'the new feed\'s timestamps carry on from the old one and players never see the video clock jump. '
       'Needs Mark feed restarts.',
       kind='bool'),
    _f('hold_card', 'serving', 'Reconnecting card during a hold',
       'While a playing channel is on hold because the provider refused it, show a short Reconnecting card '
       'instead of a frozen picture, then go back to the channel when the provider answers. The card is made '
       'to match each channel, so the media server carries on without restarting. Needs Smooth feed restarts.',
       kind='bool'),
    _f('segment_stall_seconds', 'serving', 'Give up on stalled video after',
       'When the provider stops sending part-way through a piece of video for this long, give up on it and '
       'download it again straight away, instead of waiting up to 30 seconds. 0 turns this off.', 0, 30),
    _f('endlist_grace_rounds', 'serving', 'Failed reloads before stopping',
       'How many failed playlist reloads in a row a channel gets before the proxy stops it.', 0, 10, 'reloads'),
    _f('segment_probe', 'serving', 'Check video before handing over',
       'Before handing a playlist to the media server, check that the provider really serves the video pieces it lists.', kind='bool'),
    _f('segment_probe_recheck_seconds', 'serving', 'Video server recheck',
       'How often the provider\'s video server is checked again after it passed the check above.', 30, 3600),
    _f('audio_fix', 'serving', 'Fix mislabeled audio',
       'Some channels label their audio "AAC Main" when it is ordinary AAC. Roku and some other players '
       'refuse that label, so the media server tries twice and then transcodes, which makes the channel '
       'slow to start. When on, those channels\' segments pass through the proxy with the label '
       'corrected. Other channels are not touched. Applies to new tune-ins.', kind='bool'),
    _f('lock_wait_seconds', 'serving', 'Wait for a reload in progress',
       'How long a reload waits for another reload of the same channel.', 0, 30),
    _f('request_coalesce_seconds', 'serving', 'Reuse a fresh playlist for',
       'A reload that had to wait reuses a playlist fetched this recently.', 0, 30),
    # Rotation
    _f('rotation_min_interval', 'rotation', 'Minimum time between switches',
       'Seconds a channel waits between account switches.', 0, 600),
    _f('rotation_max_per_request', 'rotation', 'Accounts per reload',
       'Accounts tried within a single playlist reload.', 1, 20, 'accounts'),
    _f('failure_probe_accounts', 'rotation', 'Accounts to try on failure',
       'Other accounts tried straight away when the serving account fails.', 0, 20, 'accounts'),
    _f('proactive_rotate_minutes', 'rotation', 'Proactive rotation',
       'Move a channel to a fresh account after this long on one. 0 disables.', 0, 1440, 'min'),
    _f('starvation_gap_seconds', 'rotation', 'Switch when reloads stop for',
       'A reload gap this long while the media server shows a viewer triggers an account switch. 0 disables.',
       0, 600),
    _f('slow_feed_percent', 'rotation', 'Slow channel below',
       'When new video arrives slower than this share of normal speed for 90 seconds, the dashboard says so '
       'and the channel tries one other account. 0 disables.',
       0, 95, '%'),
    _f('idle_release_minutes', 'rotation', 'Idle release',
       'Release a channel\'s account after this long with no playlist reloads. 0 disables.',
       0, 1440, 'min'),
    # Provider responses
    Setting('provider', 'refused_codes', 'provider', 'Account refused',
            'The account said no. The proxy moves the channel to another account, and when several '
            'accounts refuse within seconds it treats the whole IP as refused. '
            'For example 403 and 407.',
            'codes', default=format_codes(ProviderResponses.refused_codes)),
    Setting('provider', 'rate_limit_codes', 'provider', 'Rate limited',
            'The provider says we are asking too often. The portal is paused for every channel and '
            'retried with one request at a time; no account is blamed.',
            'codes', default=format_codes(ProviderResponses.rate_limit_codes)),
    Setting('provider', 'provider_error_codes', 'provider', 'Provider-side error',
            'The provider\'s own servers failed, for example 502 or 504. Handled like a timeout: the '
            'account is not blamed and the last good playlist is kept playing longer.',
            'codes', default=''),
    Setting('provider', 'other_codes', 'provider', 'Any other code',
            'How to treat a status that is in none of the lists above.',
            'choice', default=ProviderResponses.other_codes,
            options=(('refused', 'Account refused'), ('provider_error', 'Provider-side error'))),
    Setting('provider', 'provider_error_text', 'provider', 'Provider-side error text',
            'A 200 response that is not a playlist normally counts as the account refusing. If it '
            'contains one of these phrases it counts as a provider-side error instead. '
            'Separate phrases with |, for example FAILED TO CONNECT.',
            'phrases', default=''),
    # Provider protection
    _f('portal_backoff_sources', 'protection', 'Refusals that trigger a backoff',
       'How many different accounts refused within the window below mean the provider is refusing this home\'s internet address, not one account.',
       1, 20, 'accounts'),
    _f('portal_backoff_window', 'protection', 'Refusal window', '', 1, 600),
    _f('portal_backoff_seconds', 'protection', 'Backoff length',
       'How long the proxy stops asking the provider for anything after it refuses this home\'s address. Channels already playing keep playing.', 0, 3600),
    _f('transport_backoff_sources', 'protection', 'Hangs that trigger a backoff',
       'How many different accounts not answering within the window below mean the provider itself is down, so new requests pause.',
       1, 20, 'accounts'),
    _f('transport_backoff_window', 'protection', 'Hang window', '', 1, 600),
    _f('rate_limit_probe_interval', 'protection', 'Test request while limited',
       'While the provider is limiting requests, one test request is let through this often to see if it has lifted.', 1, 600),
    _f('rate_limit_max_seconds', 'protection', 'Longest pause when limited',
       'A pause for the provider\'s request limit never lasts longer than this.', 10, 3600),
    _f('cache_refresh_stagger', 'protection', 'Channel refresh spacing',
       'Seconds between each account\'s playlist download when the channel list is refreshed.', 0, 30),
    Setting('server', 'cache_expiry', 'protection', 'Channel list refresh',
            'How often the channel list is reloaded from the M3U sources.', 'int', 30, 86400, 's', 300),
    # Down channels
    _f('serve_down_after', 'down', 'Placeholders before marking down',
       'How many times in a row the provider can send its "channel unavailable" stand-in before the channel is marked down.',
       1, 50, 'times'),
    _f('down_retest_seconds', 'down', 'Retest interval', 'How often down channels are retested.', 5, 3600),
    _f('down_retest_batch', 'down', 'Retests per pass', 'Down channels tested per pass.', 1, 50, 'channels'),
    _f('zombie_resurrect_window', 'down', 'Leftover stream window',
       'A channel that starts again this soon after it was cleaned up counts as a leftover stream restarting, not a new viewer.', 0, 600),
    _f('zombie_endlist_after', 'down', 'Leftover stream restarts',
       'How many times a leftover stream may restart before the proxy tells it the channel has ended.', 1, 20, 'times'),
    # Sign-in and access
    Setting('security', 'login', 'security', 'Require sign-in',
            'Everyone must sign in to see or change anything here. Turn off only on a network you fully trust. '
            'Always on in public-facing mode.', 'bool', default=1),
    Setting('security', 'require_2fa', 'security', 'Require two-step sign-in',
            'Who must use a code from an authenticator app as well as a password. Anyone it covers who has not '
            'set it up is asked to straight away, and cannot turn it off. You can also require it for one '
            'person under People, Manage.', 'choice', default='0',
            options=(('0', 'Optional'), ('2', 'Required for admins'), ('1', 'Required for everyone'))),
    Setting('security', 'host_reset', 'security', 'Password reset from the server',
            '"Forgot your password?" on the sign-in page writes a one-time code into password_reset.txt in the '
            'data folder. Only someone who can open that folder on the server can use it. Turn off to leave '
            'resets to other admins and the terminal command.', 'bool', default=1),
    Setting('security', 'stream_key', 'security', 'Require media server key',
            'The playlist and channels only answer requests that carry the key. Turning this on means updating the '
            'tuner URL in your media server (People, Media server key). Always on in public-facing mode.',
            'bool', default=0),
    Setting('security', 'public_mode', 'security', 'Public-facing',
            'Turn on before making this reachable from the internet through a web address. Forces sign-in and '
            'the media server key. Put HTTPS in front of it with a reverse proxy; this app does not do HTTPS itself.',
            'bool', default=0),
    Setting('security', 'public_url', 'security', 'Public URL',
            'The web address people use from outside, for example https://tv.example.com. A whole domain or '
            'subdomain, not a folder. Leave blank if it is only used at home.', 'url', default=''),
    Setting('security', 'trusted_proxies', 'security', 'Reverse proxy addresses',
            'Addresses of your reverse proxy, for example 172.17.0.1 or 172.18.0.0/16. Only these may say which '
            'address a visitor really came from and whether they used HTTPS. Leave blank without a reverse proxy.',
            'cidrs', default=''),
    Setting('security', 'frame_from', 'security', 'Show inside other pages',
            'Pages allowed to show the dashboard inside them, such as Organizr at http://192.168.1.10:8080. Up '
            'to 5, separated by commas; list every address you open that page by. Sign-in works there only on '
            'the same address or domain as the dashboard. Leave blank to keep it out of every other page.',
            'origins', default=''),
    Setting('security', 'confirm_admin', 'security', 'Ask again before admin changes',
            'Ask for your password again, and your two-step code if you use it, before adding or promoting an '
            'admin, changing someone\'s role, turning an account off, removing an admin, or changing anything '
            'under Sign-in and access or Email. Protects against someone using a dashboard left signed in.',
            'bool', default=0),
    Setting('security', 'seg_expire', 'security', 'Segment links expire',
            'Links to stream segments stop working after the time below, and the provider\'s address inside '
            'them is scrambled instead of only signed. Playback is not affected: the media server fetches each '
            'segment within seconds of getting the link. Worth turning on if the playlist can be reached from '
            'outside your home.', 'bool', default=0),
    Setting('security', 'seg_minutes', 'security', 'Segment link lifetime',
            'How long a segment link keeps working once it has been handed out. 60 minutes matches how long Emby '
            'keeps an idle live TV session open. Only used while Segment links expire is on.',
            'int', 5, 1440, 'min', 60),
    # Email (optional)
    Setting('email', 'enabled', 'email', 'Use email',
            'Turn on once the server details below are filled in. Use Send a test email under Your account to '
            'check them.', 'bool', default=0),
    Setting('email', 'smtp_host', 'email', 'SMTP server',
            'For example smtp.gmail.com. The Guide lists the settings for common providers. Microsoft servers '
            '(Outlook, Hotmail, Microsoft 365) will not work.', 'line', default=''),
    Setting('email', 'smtp_port', 'email', 'Port', '587 for STARTTLS, 465 for SSL/TLS.', 'int', 1, 65535, '',
            587),
    Setting('email', 'security', 'email', 'Encryption',
            'How the connection to the email server is protected. Unencrypted sending is not offered.', 'choice',
            default='starttls', options=(('starttls', 'STARTTLS (usually port 587)'),
                                         ('ssl', 'SSL/TLS (usually port 465)'))),
    Setting('email', 'username', 'email', 'Username', 'Usually your full email address.', 'line', default=''),
    Setting('email', 'password', 'email', 'App password',
            'An app password made for this, not your normal email password. Stored in config.ini; never shown '
            'here.', 'secret', default=''),
    Setting('email', 'from_address', 'email', 'Send from',
            'The address emails come from. Leave blank to use the username.', 'email', default=''),
    # Logging
    Setting('logging', 'max_mb', 'logging', 'Start a new log at',
            'The log is rotated when it reaches this size.', 'int', 1, 500, 'MB', LOG_DEFAULT_MAX_MB),
    Setting('logging', 'backups', 'logging', 'Rotated logs kept',
            'Older logs beyond this many are deleted.', 'int', 1, 50, 'files', LOG_DEFAULT_BACKUPS),
) + NOTIFY_SETTINGS
_SETTINGS_BY_KEY = {s.key: s for s in SETTINGS}

# Release version. Bump it with every image you publish and add a CHANGELOG.md entry.
APP_VERSION = '1.2.1'

_TIME_RE = re.compile(r'^([01]?\d|2[0-3]):([0-5]\d)$')
_CONTROL_RE = re.compile(r'[\x00-\x1f\x7f]')


def notify_url_problem(dest: str, url: str) -> Optional[str]:
    """Why a notification address looks wrong, or None. Only the shape is
    checked; Send test is what proves it works."""
    try:
        parts = urllib.parse.urlsplit(url)
        host = (parts.hostname or '').lower()
    except ValueError:
        return 'Not a web address'
    if parts.scheme not in ('http', 'https') or not host:
        return 'Must start with http:// or https://'
    if parts.username or parts.password:
        return 'Leave the name and password out of the address'
    if dest == 'discord':
        if parts.scheme != 'https' or host not in ('discord.com', 'discordapp.com', 'ptb.discord.com',
                                                   'canary.discord.com') \
                or not re.match(r'^/api/webhooks/\d+/[\w-]+/?$', parts.path):
            return 'Paste the Discord webhook address, https://discord.com/api/webhooks/...'
    elif dest == 'ntfy':
        if not re.match(r'^/[\w-]{1,64}/?$', parts.path):
            return 'Add the topic after the server, such as https://ntfy.sh/your-topic'
    elif dest == 'ha':
        if not re.match(r'^/api/webhook/[\w-]+/?$', parts.path):
            return 'Paste the webhook address, http://homeassistant.local:8123/api/webhook/your-id'
    return None


def coerce_setting(s: Setting, raw):
    """Validate a value from the dashboard. Returns the clean value or raises ValueError."""
    if s.kind in ('int', 'float'):
        if isinstance(raw, bool) or raw is None or raw == '':
            raise ValueError('Enter a number')
        try:
            num = float(raw)
        except (TypeError, ValueError):
            raise ValueError('Enter a number')
        if num != num or num in (float('inf'), float('-inf')):
            raise ValueError('Enter a number')
        if s.kind == 'int':
            if num != int(num):
                raise ValueError('Enter a whole number')
            num = int(num)
        else:
            num = round(num, 2)
        if s.min is not None and num < s.min:
            raise ValueError(f'Must be at least {s.min:g}')
        if s.max is not None and num > s.max:
            raise ValueError(f'Must be at most {s.max:g}')
        return num
    if s.kind == 'bool':
        if raw in (True, 1, '1', 'true', 'on'):
            return 1
        if raw in (False, 0, '0', 'false', 'off'):
            return 0
        raise ValueError('Must be on or off')
    if not isinstance(raw, str):
        raise ValueError('Must be text')
    value = raw.strip()
    if _CONTROL_RE.search(value) or any(not ch.isprintable() for ch in value):
        raise ValueError('Must be a single line of plain characters')
    if s.kind == 'text':
        if len(value) > 40:
            raise ValueError('40 characters at most')
        return value
    if s.kind == 'codes':
        return format_codes(parse_codes(value))
    if s.kind == 'phrases':
        return ' | '.join(parse_phrases(value))
    if s.kind == 'choice':
        if value not in {v for v, _ in s.options}:
            raise ValueError('Not one of the choices')
        return value
    if s.kind == 'line':
        if len(value) > 254 or re.search(r'\s', value):
            raise ValueError('254 characters at most, with no spaces')
        return value
    if s.kind == 'email':
        if value and not valid_email(value):
            raise ValueError('Not an email address')
        return value
    if s.kind == 'secret':
        if s.key == 'email.password':
            value = re.sub(r'\s', '', value)      # app passwords are often shown in groups of four
        if s.section == 'notify':
            if not value or len(value) > 500 or re.search(r'\s', value):
                raise ValueError('Must be 1 to 500 characters with no spaces')
            why = notify_url_problem(s.option[:-len('_url')], value)
            if why:
                raise ValueError(why)
            return value
        if not value or len(value) > 200 or re.search(r'\s', value):
            raise ValueError('Must be 1 to 200 characters with no spaces')
        return value
    if s.kind == 'time':
        if not value:
            return ''
        m = _TIME_RE.match(value)
        if not m:
            raise ValueError('Use 24-hour HH:MM, or leave blank')
        return f"{int(m.group(1)):02d}:{m.group(2)}"
    if s.kind == 'cidrs':
        if len(value) > 500:
            raise ValueError('500 characters at most')
        try:
            nets = parse_cidrs(value)
        except ValueError:
            raise ValueError('Use addresses or ranges such as 172.17.0.1 or 172.18.0.0/16, separated by commas')
        if len(nets) > 20:
            raise ValueError('20 addresses at most')
        return ', '.join(str(n) if n.num_addresses > 1 else str(n.network_address) for n in nets)
    if s.kind == 'origins':
        if len(value) > 1000:
            raise ValueError('1000 characters at most')
        try:
            return ', '.join(parse_frame_origins(value))
        except ValueError as e:
            raise ValueError(str(e) if 'address' in str(e) or 'port' in str(e) else
                             'Use addresses such as http://192.168.1.10:8080, separated by commas')
    if s.key == 'security.public_url':
        if not value:
            return ''
        parsed = urllib.parse.urlsplit(value)
        if parsed.scheme not in ('http', 'https') or not parsed.hostname or re.search(r'\s', value):
            raise ValueError('Must start with https:// (or http://)')
        if parsed.path not in ('', '/') or parsed.query or parsed.fragment:
            raise ValueError('Use the address alone, without a folder: https://tv.example.com')
        if parsed.username or parsed.password:
            raise ValueError('Must not contain a name or password')
        return f"{parsed.scheme}://{parsed.netloc}"
    if s.kind in ('url', 'source'):
        if re.search(r'\s', value) or len(value) > 1000:
            raise ValueError('Must not contain spaces')
        parsed = urllib.parse.urlsplit(value)
        if parsed.scheme in ('http', 'https') and parsed.netloc:
            return value.rstrip('/') if s.kind == 'url' else value
        if s.kind == 'url':
            raise ValueError('Must start with http:// or https://')
        if not value.startswith('/'):
            raise ValueError('Must be an http(s) URL or an absolute file path such as /m3u/list.m3u')
        if not os.path.isfile(value):
            raise ValueError('No such file inside the container')
        return value
    raise ValueError('Unsupported setting')


def ini_value(value) -> str:
    """A value as written to config.ini. ConfigParser interpolates %, so it is doubled."""
    if isinstance(value, float):
        text = f"{value:g}"
    else:
        text = str(value)
    return text.replace('%', '%%')


_INI_SECTION_RE = re.compile(r'^\s*\[([^\]]+)\]\s*$')
_INI_KEY_RE = re.compile(r'^(\s*)([^\s=:#;][^=:]*?)\s*[=:]')


def ini_update(text: str, updates: Dict[Tuple[str, str], str]) -> str:
    """
    Set options in INI text, keeping every comment and blank line.

    ConfigParser.write() would drop the comments that document most of the
    [failover] tuning, so lines are edited in place. An option already present
    is rewritten where it stands; a new one goes after the last option of its
    section; a new section is added at the end. Values must already be
    escaped (ini_value).
    """
    nl = '\r\n' if '\r\n' in text else '\n'
    lines = _ini_lines(text)
    pending = {(sec, opt.lower()): val for (sec, opt), val in updates.items()}
    section = None
    last_line: Dict[str, int] = {}   # section -> index of its last option or header
    i = 0
    while i < len(lines):
        line = lines[i]
        m = _INI_SECTION_RE.match(line)
        if m:
            section = m.group(1).strip()
            last_line[section] = i
            i += 1
            continue
        k = _INI_KEY_RE.match(line)
        if section is not None and k and not line.startswith((' ', '\t')):
            key = (section, k.group(2).strip().lower())
            if key in pending:
                lines[i] = f"{k.group(1)}{k.group(2).strip()} = {pending.pop(key)}"
                # Drop continuation lines of a multi-line value.
                while (i + 1 < len(lines) and lines[i + 1][:1] in (' ', '\t')
                       and lines[i + 1].strip()
                       and not lines[i + 1].strip().startswith(('#', ';'))):
                    del lines[i + 1]
            last_line[section] = i
        i += 1
    # Options not present yet: insert after the last option of their section.
    by_section: Dict[str, List[Tuple[str, str]]] = {}
    for (sec, opt), val in pending.items():
        by_section.setdefault(sec, []).append((opt, val))
    for sec in sorted((s for s in by_section if s in last_line),
                      key=lambda s: last_line[s], reverse=True):
        at = last_line[sec] + 1
        lines[at:at] = [f"{opt} = {val}" for opt, val in by_section[sec]]
    for sec, opts in by_section.items():
        if sec in last_line:
            continue
        while lines and not lines[-1].strip():
            lines.pop()
        lines += ['', f'[{sec}]'] + [f"{opt} = {val}" for opt, val in opts]
    return nl.join(lines) + nl


def _ini_lines(text: str) -> List[str]:
    """Split on real line ends only, as configparser does (not U+2028 and friends)."""
    lines = [ln[:-1] if ln.endswith('\r') else ln for ln in text.split('\n')]
    if lines and lines[-1] == '':
        lines.pop()
    return lines


def ini_remove(text: str, section: str, options) -> str:
    """Delete options (and their continuation lines) from one section, keeping everything else."""
    nl = '\r\n' if '\r\n' in text else '\n'
    drop = {o.lower() for o in options}
    lines = _ini_lines(text)
    out = []
    current = None
    skipping = False
    for line in lines:
        m = _INI_SECTION_RE.match(line)
        if m:
            current = m.group(1).strip()
            skipping = False
            out.append(line)
            continue
        if skipping and line[:1] in (' ', '\t') and line.strip() \
                and not line.strip().startswith(('#', ';')):
            continue   # continuation of a removed value
        skipping = False
        k = _INI_KEY_RE.match(line)
        if current == section and k and not line.startswith((' ', '\t')) \
                and k.group(2).strip().lower() in drop:
            skipping = True
            continue
        out.append(line)
    return nl.join(out) + nl


def write_config_atomic(path: str, text: str):
    """Replace config.ini in one step, keeping a .bak and the file's owner and mode."""
    st = os.stat(path)
    backup = path + '.bak'
    shutil.copy2(path, backup)
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8', newline='') as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.chmod(tmp, st.st_mode & 0o7777)
    # The file is usually edited over SMB as well; a root-owned replacement
    # would lock the user out of it.
    for p in (tmp, backup):
        try:
            os.chown(p, st.st_uid, st.st_gid)
        except (AttributeError, OSError):
            pass
    os.replace(tmp, path)


_CREDENTIAL_PATTERNS = (
    re.compile(r'//[^/@\s]+:[^/@\s]+@'),
    re.compile(r'(?i)[?&](username|password|passwd|token|api_key|apikey)='),
    re.compile(r'/(live|movie|series|timeshift|get\.php)/'),
)


def log_safe(text) -> str:
    """One log line: control and line-separator characters shown as '?'."""
    return ''.join(ch if ch.isprintable() else '?' for ch in str(text))[:300]


def source_log_label(url: str) -> str:
    """A playlist address as the log may show it: a web address by scheme and
    host only (its path or query can be the account's secret in any shape), a
    file path as it is."""
    try:
        parts = urllib.parse.urlsplit(url or '')
    except ValueError:
        return '(address hidden)'
    if parts.scheme in ('http', 'https'):
        return f"{parts.scheme}://{parts.hostname or ''}/..."
    return log_safe(url or '')


def mask_credentials(url: str) -> Optional[str]:
    """A display version of url with credentials hidden, or None if it has none."""
    if not any(p.search(url) for p in _CREDENTIAL_PATTERNS):
        return None
    parsed = urllib.parse.urlsplit(url)
    host = parsed.hostname or ''
    return f"{parsed.scheme}://{host}/..." if parsed.scheme else '(hidden)'


# Time. Everything the proxy stores or subtracts is an aware UTC datetime from
# utcnow(): that clock never jumps, so spans stay right across daylight saving
# (local spans gained an hour at spring forward and lost one at fall back).
# Local time is only for what people read and for the daily reset, a local
# wall-clock time. Mixing an aware time with a naive one raises TypeError, so a
# missed spot fails loudly instead of being an hour off.
def account_info_url(source_url: str) -> Optional[str]:
    """The provider's account info address for an M3U source, or None.

    Panels that hand out get.php?username=..&password=.. lists answer
    player_api.php with the same credentials, giving the account's end date
    and connection limit. Anything else (a file, a list without credentials)
    has no such address."""
    try:
        parts = urllib.parse.urlsplit(source_url or '')
    except ValueError:
        return None
    if parts.scheme not in ('http', 'https') or not parts.netloc:
        return None
    q = dict(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    if not q.get('username') or not q.get('password'):
        return None
    query = urllib.parse.urlencode({'username': q['username'], 'password': q['password']},
                                   quote_via=urllib.parse.quote)
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, '/player_api.php', query, ''))


_STREAM_ACCOUNT = re.compile(r'^/(?:live/)?([^/]+)/([^/]+)/\d+(?:\.\w+)?$')


def account_info_url_from_stream(stream_url: Optional[str]) -> Optional[str]:
    """The account info address for the account inside a stream link, or None.

    Lists saved as files still carry the account in every stream link
    (/live/<user>/<pass>/<id>), and the panel answers player_api.php with the
    same two parts. A link with a query string (a signed edge link) is not
    the account's own, and neither is one whose first part is a known word."""
    try:
        parts = urllib.parse.urlsplit(stream_url or '')
    except ValueError:
        return None
    if parts.scheme not in ('http', 'https') or not parts.netloc or parts.query:
        return None
    mm = _STREAM_ACCOUNT.match(parts.path)
    if not mm or mm.group(1).lower() in SAFE_SEGMENTS:
        return None
    query = urllib.parse.urlencode({'username': urllib.parse.unquote(mm.group(1)),
                                    'password': urllib.parse.unquote(mm.group(2))},
                                   quote_via=urllib.parse.quote)
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, '/player_api.php', query, ''))


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _local_tz():
    """The zone people read times in: None means this machine's local zone
    (TZ in the container). Tests replace this; on Windows TZ does not change
    Python's local zone."""
    return None


def _to_local(dt: datetime) -> datetime:
    """An aware time as naive local wall time, for display and the log's own text."""
    return dt.astimezone(_local_tz()).replace(tzinfo=None)


def local_now() -> datetime:
    """Naive local wall time now. For display and log-text windows only, never for spans."""
    return _to_local(utcnow())


def _from_local(wall: datetime) -> datetime:
    """Naive local wall time (the log's, the old saved files') as aware UTC. A time
    that happens twice at fall back reads as the first one unless fold=1."""
    tz = _local_tz()
    if tz is None:
        return wall.astimezone(timezone.utc)      # naive = this machine's local time
    return wall.replace(tzinfo=tz).astimezone(timezone.utc)


def _shown_iso(t: datetime) -> str:
    """A time for the dashboard, with this server's offset: the browser may be in
    another time zone. A naive time is local, as the log writes it."""
    return (_from_local(t) if t.tzinfo is None else t).astimezone(_local_tz()).replace(microsecond=0).isoformat()


def _parse_saved(text: str) -> datetime:
    """A time from a saved file: aware ISO (current) or naive local ISO (before 1.0.1)."""
    t = datetime.fromisoformat(str(text).replace('Z', '+00:00'))
    return _from_local(t) if t.tzinfo is None else t.astimezone(timezone.utc)


def _saved(dt: datetime) -> str:
    """A time as earlier builds wrote it: naive local wall time. Kept so a rollback
    can still read the file; the exact instant goes beside it (_saved_utc)."""
    return _to_local(dt).isoformat()


def _saved_utc(dt: datetime) -> str:
    """The exact instant, unambiguous in the hour that happens twice."""
    return dt.astimezone(timezone.utc).isoformat()


def _saved_at(entry: dict, key: str) -> datetime:
    """A saved time: the exact <key>_utc when there is one, else <key> (local)."""
    exact = entry.get(f'{key}_utc')
    if exact:
        try:
            return _parse_saved(exact)
        except (TypeError, ValueError):
            pass
    return _parse_saved(entry[key])


def next_daily_time(now: datetime, hhmm: str) -> Optional[datetime]:
    """The next local HH:MM after now (aware UTC), or None when blank.

    A time skipped at spring forward runs at the first moment after it (03:00
    for 02:30); a time that happens twice at fall back runs at the first one.
    Either way it runs once that day."""
    if not hhmm:
        return None
    if now.tzinfo is None:
        now = _from_local(now)
    h, m = (int(x) for x in hhmm.split(':'))
    day = _to_local(now).date()
    for i in range(3):
        wall = datetime(day.year, day.month, day.day, h, m) + timedelta(days=i)
        at = _from_local(wall)
        if _to_local(at) != wall:
            # Not on the clock today (spring forward): the first minute after it.
            at = _from_local(wall.replace(fold=1))
            while _to_local(at) < wall:
                at += timedelta(minutes=1)
        if at > now:
            return at
    return None


class StreamState(Enum):
    """Playback state for a stream"""
    STARTING = "starting"      # Just assigned, waiting for playback
    PLAYING = "playing"        # Confirmed playing in Emby
    PAUSED = "paused"          # User paused
    FAILED = "failed"          # Detected failure
    STOPPED = "stopped"        # Normal stop


@dataclass
class ActiveStream:
    """Tracks an active stream session with enhanced state monitoring"""
    channel_name: str
    source: 'SourceStatus'
    client_ip: str
    start_time: datetime = field(default_factory=utcnow)
    last_seen: datetime = field(default_factory=utcnow)
    state: StreamState = StreamState.STARTING
    first_seen_playing: Optional[datetime] = None
    retry_count: int = 0
    max_retries: int = 3
    consecutive_missing: int = 0  # Track how many polls stream has been missing
    last_emby_confirm: Optional[datetime] = None  # Last time Emby confirmed this stream
    # Watch time already charged to a source. remove_stream() bills from here,
    # not from start_time, so a mid-stream rotation charges the outgoing source
    # only for the slice it actually served. Billing duration() on every
    # rotation charged each account the WHOLE session and inflated every
    # source's total past the 2.5h cap in one burst.
    billed_until: Optional[datetime] = None
    failover_pending: bool = False  # Failover fired; awaiting a new source assignment
    failover_time: Optional[datetime] = None  # When failover fired (for hold expiry)
    
    def touch(self, reset_missing: bool = True):
        """
        Update last seen time and mark as playing if first time.

        reset_missing=False is for serve mode, where a proxy request is ffmpeg
        reloading the playlist, not evidence that a viewer is watching.
        Resetting there let an orphaned ingest's reloads keep wiping Emby's
        absence count every ~10s, which is the "Missing 1x, 0, 1x" flicker seen
        on ABC 8 NEW HAVEN on 2026-09-19.
        """
        self.last_seen = utcnow()
        if reset_missing:
            self.consecutive_missing = 0
        if self.state == StreamState.STARTING:
            self.state = StreamState.PLAYING
            self.first_seen_playing = utcnow()
            logger.info(f"Stream '{self.channel_name}' confirmed playing")
    
    def confirm_from_emby(self, is_paused: bool = False):
        """Mark stream as confirmed by Emby session poll"""
        self.last_emby_confirm = utcnow()
        self.last_seen = utcnow()
        self.consecutive_missing = 0
        if is_paused:
            self.state = StreamState.PAUSED
        elif self.state in [StreamState.STARTING, StreamState.PAUSED, StreamState.FAILED]:
            self.state = StreamState.PLAYING
            if not self.first_seen_playing:
                self.first_seen_playing = utcnow()
                logger.info(f"Stream '{self.channel_name}' confirmed playing by Emby")

    def clear_failover(self):
        """Stream came back on its own - cancel the pending failover."""
        self.failover_pending = False
        self.failover_time = None
        self.consecutive_missing = 0
    
    def duration(self) -> timedelta:
        """Get stream duration"""
        return utcnow() - self.start_time
    
    def playback_duration(self) -> float:
        """Get confirmed playback duration in seconds"""
        if self.first_seen_playing:
            return (utcnow() - self.first_seen_playing).total_seconds()
        return 0
    
    def idle_time(self) -> float:
        """Seconds since last activity"""
        return (utcnow() - self.last_seen).total_seconds()
    
    def time_since_started(self) -> float:
        """Seconds since stream was assigned"""
        return (utcnow() - self.start_time).total_seconds()
    
    def is_early_failure(self) -> bool:
        """Check if stream failed early (within 30 seconds of starting)"""
        # If never confirmed playing and been starting past the never-started window
        if (self.state == StreamState.STARTING
                and self.time_since_started() > FailoverTuning.never_started_seconds):
            return True
        # If was playing but stopped very quickly (< 30 seconds of confirmed playback)
        if self.first_seen_playing:
            playback_duration = self.playback_duration()
            if self.state == StreamState.FAILED and playback_duration < 30:
                return True
        return False
    
    def is_network_blip(self) -> bool:
        """
        Determine if this looks like a transient reporting gap vs a real failure.

        Emby stops reporting ChannelName during EPG program transitions and
        transcode restarts. Those gaps are a handful of polls long and the
        channel comes straight back. Anything shorter than blip_polls is
        treated as a blip and must not trigger failover.

        NOTE: this is keyed on consecutive_missing, not idle_time(). idle_time()
        is reset by confirm_from_emby() on every poll the stream IS seen, so it
        can never distinguish a blip from a real outage.
        """
        if self.consecutive_missing < FailoverTuning.blip_polls:
            return True
        # An established stream (>2 min of playback) gets extra tolerance
        if self.first_seen_playing and self.playback_duration() > 120:
            if self.consecutive_missing < FailoverTuning.blip_polls * 2:
                return True
        return False
    
    def seconds_since_emby_confirm(self) -> float:
        """Seconds since last Emby confirmation"""
        if self.last_emby_confirm:
            return (utcnow() - self.last_emby_confirm).total_seconds()
        return float('inf')
    
    def is_ghost(self) -> bool:
        """
        Check if this stream appears to be a ghost (not actually playing).
        A ghost is a stream we think is active but Emby hasn't confirmed.
        """
        return self.ghost_reason() is not None

    def ghost_reason(self) -> Optional[str]:
        """
        Why this stream looks dead, or None if it looks alive.

        Two very different cases that the old code logged identically:
          - never confirmed: the tune never showed up in Emby at all
          - ended: it played fine and Emby stopped reporting it (user stopped)
        """
        # Never confirmed by Emby and old enough = a tune that never landed
        if (self.last_emby_confirm is None
                and self.time_since_started() > FailoverTuning.ghost_unconfirmed_timeout):
            return f"never confirmed by Emby (age: {self.time_since_started():.0f}s)"
        # Was confirmed but Emby has not reported it for a long time = viewing ended
        if (self.last_emby_confirm
                and self.seconds_since_emby_confirm() > FailoverTuning.ghost_confirm_timeout):
            return (f"ended - no Emby session for {self.seconds_since_emby_confirm():.0f}s "
                    f"(played {self.playback_duration():.0f}s)")
        return None
    
    def can_retry(self) -> bool:
        """Check if we can retry with another source"""
        return self.retry_count < self.max_retries


class FeedPace:
    """
    How fast a provider feed brings new video, against the clock.

    A feed can answer every request and still fall behind: on 2026-12-21 one
    channel got 330 s of video in 540 s, and every TV on it buffered while no
    request failed. Counted from the provider's own segment numbers, so what a
    late reload missed still counts as published.
    """
    WINDOW = 90             # seconds looked back over
    PAUSE = 30              # no playlist for this long: start again

    def __init__(self):
        self.reset()

    def reset(self):
        self.points: deque = deque()       # (when, seconds of video published so far)
        self.media = 0.0
        self.next_seq: Optional[int] = None

    def add(self, first_seq: int, durations: List[float], now: float):
        if self.points and now - self.points[-1][0] > self.PAUSE:
            self.reset()
        after = first_seq + len(durations)
        if self.next_seq is not None and after < self.next_seq:
            self.reset()
        if self.next_seq is not None and durations:
            new = after - self.next_seq
            got = sum(durations[-new:]) if 0 < new <= len(durations) else \
                (sum(durations) + (new - len(durations)) * sum(durations) / len(durations) if new else 0.0)
            self.media += got
        self.next_seq = after
        self.points.append((now, self.media))
        while len(self.points) > 1 and self.points[1][0] <= now - self.WINDOW:
            self.points.popleft()

    def share(self) -> Optional[float]:
        """New video per second of real time over the window; None until there is a full one."""
        if len(self.points) < 2:
            return None
        spent = self.points[-1][0] - self.points[0][0]
        return (self.points[-1][1] - self.points[0][1]) / spent if spent >= self.WINDOW else None

    def jump(self) -> float:
        """The most video that arrived at once within the window."""
        seen = [media for _, media in self.points]
        return max((b - a for a, b in zip(seen, seen[1:])), default=0.0)

    def behind(self) -> float:
        """Seconds of video missing over the window."""
        if len(self.points) < 2:
            return 0.0
        return (self.points[-1][0] - self.points[0][0]) - (self.points[-1][1] - self.points[0][1])


class ChannelServe:
    """
    What the proxy is currently serving for one channel.

    Emby opens ONE live stream per channel and shares it across every viewer, so
    this is keyed by channel, not by client. The edge URL is resolved once and
    reused; it is only re-resolved when the provider starts refusing it. That
    keeps request volume identical to what ffmpeg did on its own (one playlist
    fetch per reload) instead of minting a new token every 10 seconds.
    """
    def __init__(self, channel_name: str):
        self.channel_name = channel_name
        self.source: Optional['SourceStatus'] = None
        self.edge_url: Optional[str] = None      # tokenised provider playlist URL
        self.last_good_body: Optional[str] = None
        self.last_good_time: Optional[datetime] = None
        self.stream_key: Optional[str] = None    # bookkeeping key for this channel
        self.attempts_on_source = 0              # consecutive failed fetches
        self.rotations = 0
        self.last_rotation: Optional[datetime] = None
        self.source_since = utcnow()       # when the current account took over
        self.opened = time.monotonic()           # press play: the first playlist request
        self.start_noted = False                 # its start-up time has been counted
        self.hold_noted: Optional[float] = None  # monotonic time its last hold was counted
        self.freeze_noted: Optional[float] = None  # and its last freeze
        self.last_request: Optional[datetime] = None   # last playlist reload from ffmpeg
        self.next_switch_attempt: Optional[datetime] = None  # backoff after a failed switch
        self.idle = False                        # account released: no reloads arriving
        self.released_at: Optional[datetime] = None  # last reload before the release
        # True when the account behind the last good playlist REFUSED its own
        # playlist fetch. Its segment URLs are refused too, so that playlist is
        # poison: ffmpeg reloads it happily, gets no data and the picture
        # freezes. That is what held Comedy Central at 33% for 80s on
        # 2026-09-23 22:30. A hang is different - those segments may be fine -
        # so only the serving account's own HTTP refusal sets this.
        self.last_failure_refused = False
        # Broader than last_failure_refused: True when ANY account refused us
        # in the most recent round, including during a probe. The narrow flag
        # above answers "are the segments in my last good playlist dead?" and
        # must stay tied to the serving account's own fetch; this one answers
        # "is the CHANNEL being refused?", which is what decides whether to
        # mark it down at the provider.
        self.saw_refusal = False
        # True when an account went silent on us this round (timeout, DNS,
        # reset). Only positive evidence of a hang suppresses down-marking;
        # absence of evidence - a round skipped because we were already backing
        # off - still counts, or a dead channel would never be marked down.
        self.saw_hang = False
        # Consecutive reloads that produced no playlist. Reset by any good one.
        self.failed_rounds = 0
        # When the current run of refusals began holding the stream open
        # (refusal_hold_seconds). Cleared when a fresh playlist arrives.
        self.refusal_hold_since: Optional[datetime] = None
        # Set by _end_serve. A reload still running on an ended serve must not
        # take an account for it: nothing would ever release that account.
        self.ended = False
        # When the serving account last refused and was answered with a fresh
        # token (refusal_repeat_minutes). Cleared when the account changes.
        self.refusal_refreshed_at: Optional[datetime] = None
        # Sequence mapping (mark_feed_restarts). The provider's numbering
        # restarts with each new session; what we hand out keeps counting.
        self.seq_offset = 0
        self.up_seq: Optional[int] = None        # provider's last media sequence
        self.up_source: Optional[int] = None     # account that playlist came from
        self.out_next: Optional[int] = None      # our number after the last segment served
        self.out_time: Optional[datetime] = None
        self.disc_at: Optional[int] = None       # our number of the first segment after a restart
        self.disc_count = 0                      # restarts so far
        self.restarts = 0
        # Timestamp smoothing (smooth_timestamps). Each provider feed is a
        # generation; segment URLs carry theirs. ts_gens[gen] holds 'prev' (the
        # generation it follows, None for a new ingest), 'offset' (90 kHz ticks
        # added to its timestamps, set by its first segment) and 'end' (where
        # its clock got to, after shifting).
        self.feed_gen: Optional[int] = None
        self.ts_gens: Dict[int, dict] = {}
        # The address and segments of the provider's last playlist, to tell an
        # older copy of it from a feed that restarted.
        self.up_edge: Optional[str] = None
        self.up_paths: Set[str] = set()
        # A master playlist handed on as it is: the player fetches the rest
        # from the provider itself and never reloads here.
        self.master = False
        # How fast the feed runs, and while it is too slow: since, percent,
        # tried (another account was asked for), sources (slow on these).
        self.pace = FeedPace()
        self.slow_since: Optional[float] = None
        self.slow: Optional[dict] = None
        self.slow_before: Optional[Tuple[float, dict]] = None    # when the last slow spell ended, and it
        # Serialises concurrent reloads for this channel so only one can switch
        # accounts at a time.
        self.lock = asyncio.Lock()
        # When the held channel last asked its own account (see hold_probe_seconds).
        self.hold_probe_at: Optional[datetime] = None
        # The reconnecting card (hold_card): the format key of this channel's
        # card ('' = none can match it), whether its format is being read, and
        # while a card is showing, its state.
        self.card_key: Optional[str] = None
        self.card_probe = False
        self.bridge: Optional[dict] = None
        self.created = utcnow()
        self.last_served = utcnow()
        self.total_fetches = 0
        self.total_failures = 0

    def record_good(self, body: str):
        self.last_failure_refused = False
        self.saw_refusal = False
        self.saw_hang = False
        self.failed_rounds = 0
        self.last_good_body = body
        self.last_good_time = utcnow()
        self.last_served = utcnow()
        self.attempts_on_source = 0
        self.total_fetches += 1

    def stale_seconds(self) -> float:
        if not self.last_good_time:
            return float('inf')
        return (utcnow() - self.last_good_time).total_seconds()


# ---------------------------------------------------------------------------
# Outage videos
#
# What a viewer sees while a channel is down, or the whole provider is. Each
# video is a few MPEG-TS segments that are served as a LIVE HLS stream that
# never ends: segment n of the endless stream is segment (n mod count) of the
# video with its timestamps moved on by whole loops and its continuity
# counters renumbered, so the media server's ffmpeg sees one continuous
# broadcast rather than the same clip restarting (which it would refuse:
# timestamps going backwards). The old placeholder was a 30-second clip
# marked finished, so Emby played it once and stopped.
# ---------------------------------------------------------------------------
VIDEO_KINDS = ('channel_down', 'provider_down', 'reconnecting')
VIDEO_LABELS = {'channel_down': 'Channel down', 'provider_down': 'Provider down',
                'reconnecting': 'Reconnecting card'}
# The reconnecting card is not looped as it is: each channel gets a copy made
# to its own format from this video (see _prepare_card).
CARD_VIDEO = 'reconnecting'
VIDEO_UPLOAD_MAX_BYTES = 500 * 1024 * 1024
VIDEO_MAX_SECONDS = 60          # a longer upload is cut to its first minute
VIDEO_MIN_SECONDS = 2
VIDEO_SEGMENT_SECONDS = 4
VIDEO_UPLOAD_EXTS = ('.mp4', '.m4v', '.mov', '.mkv', '.webm', '.ts', '.avi')
# Demuxers ffmpeg may use on an upload. Playlist-style formats (hls, concat)
# are left out on purpose: they can point ffmpeg at other files on the disk.
VIDEO_FORMAT_WHITELIST = 'mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,mpegts,avi'

TS_PACKET = 188
PTS_WRAP = 1 << 33


def _pts_get(b: bytes, i: int) -> int:
    return (((b[i] >> 1) & 0x07) << 30 | b[i + 1] << 22 | (b[i + 2] >> 1) << 15
            | b[i + 3] << 7 | b[i + 4] >> 1)


def _pts_set(b: bytearray, i: int, v: int):
    v %= PTS_WRAP
    b[i] = (b[i] & 0xF0) | ((v >> 29) & 0x0E) | 1
    b[i + 1] = (v >> 22) & 0xFF
    b[i + 2] = ((v >> 14) & 0xFE) | 1
    b[i + 3] = (v >> 7) & 0xFF
    b[i + 4] = ((v << 1) & 0xFE) | 1


def _ts_packet_fields(p) -> Tuple[int, bool, bool, int, int]:
    """(pid, payload_unit_start, has_payload, payload_offset, adaptation_len)."""
    pid = ((p[1] & 0x1F) << 8) | p[2]
    pusi = bool(p[1] & 0x40)
    afc = (p[3] >> 4) & 3
    off = 4
    alen = 0
    if afc & 2:
        alen = p[4]
        off = 5 + alen
    return pid, pusi, bool(afc & 1) and off < TS_PACKET, off, alen


def _pes_header(p, off: int) -> Optional[Tuple[int, int]]:
    """(stream_id, pts) of a PES header starting at off, or None."""
    if off + 14 > TS_PACKET or p[off] != 0 or p[off + 1] != 0 or p[off + 2] != 1:
        return None
    sid = p[off + 3]
    if (p[off + 6] & 0xC0) != 0x80 or not (p[off + 7] & 0x80):
        return None
    return sid, _pts_get(p, off + 9)


class VideoError(Exception):
    """A video that cannot be looped. The message is shown on the dashboard."""


class LoopVideo:
    """One outage video, ready to be served as an endless live stream."""

    # Every piece a player may ask for (12 back, the current one, 2 ahead) stays
    # ready, so asking for them in turn never makes the proxy build one again.
    CACHE_SEGMENTS = 16

    def __init__(self, kind: str, segments: List[bytes], source: str = 'default',
                 name: str = '', added: str = '', gen: int = 0):
        if not segments:
            raise VideoError('The video has no segments')
        self.kind = kind
        self.source = source
        self.name = name
        self.added = added
        self.gen = gen
        self.anchor = time.monotonic()
        self._cache: 'OrderedDict[int, bytes]' = OrderedDict()
        self._prepare(segments)
        self.loop_seconds = self.loop_ticks / 90000.0

    # -- loading ---------------------------------------------------------
    def _prepare(self, segments: List[bytes]):
        # Split into packets, find each stream's PES units and timestamps.
        segs = []
        for raw in segments:
            if len(raw) < TS_PACKET or len(raw) % TS_PACKET:
                raise VideoError('A segment is not MPEG-TS')
            pk = [bytes(raw[i:i + TS_PACKET]) for i in range(0, len(raw), TS_PACKET)]
            if any(p[0] != 0x47 for p in pk):
                raise VideoError('A segment is not MPEG-TS')
            segs.append(pk)
        # Per stream: the PES units in order, as (segment, first packet, pts).
        units: Dict[int, List[Tuple[int, int, int]]] = {}
        video_pids = set()
        for si, pk in enumerate(segs):
            for pi, p in enumerate(pk):
                pid, pusi, has, off, _ = _ts_packet_fields(p)
                if not (pusi and has):
                    continue
                h = _pes_header(p, off)
                if h is None:
                    continue
                sid, pts = h
                units.setdefault(pid, []).append((si, pi, pts))
                if 0xE0 <= sid <= 0xEF:
                    video_pids.add(pid)
        if not video_pids:
            raise VideoError('The video has no picture')
        vpid = min(video_pids)
        vpts = sorted(u[2] for u in units[vpid])
        steps = sorted(b - a for a, b in zip(vpts, vpts[1:]) if b > a)
        if not steps:
            raise VideoError('The video is too short')
        frame = steps[len(steps) // 2]
        self.loop_ticks = vpts[-1] - vpts[0] + frame
        # Each segment lasts from its first frame to the next segment's.
        starts = []
        for si in range(len(segs)):
            mine = [u[2] for u in units[vpid] if u[0] == si]
            if not mine:
                raise VideoError('A segment has no picture')
            starts.append(min(mine))
        ends = starts[1:] + [vpts[0] + self.loop_ticks]
        self.durations = [(e - st) / 90000.0 for st, e in zip(starts, ends)]
        if any(d <= 0 for d in self.durations):
            raise VideoError('The video segments are out of order')
        # Every other stream (audio) must fit inside one loop as well, or the
        # next loop's first audio frame would land before this one's last.
        # Drop trailing units until it does; at most one audio frame goes.
        drop: Dict[int, Set[Tuple[int, int]]] = {}
        for pid, us in units.items():
            if pid == vpid or len(us) < 2:
                continue
            pts = [u[2] for u in us]
            dsteps = sorted(b - a for a, b in zip(pts, pts[1:]) if b > a)
            dur = dsteps[len(dsteps) // 2] if dsteps else 0
            first = pts[0]
            keep = len(us)
            while keep > 1 and us[keep - 1][2] + dur > first + self.loop_ticks:
                keep -= 1
            for u in us[keep:]:
                drop.setdefault(pid, set()).add((u[0], u[1]))
        # Remove the dropped units' packets (a unit runs until that stream's
        # next payload-start packet).
        cleaned = []
        for si, pk in enumerate(segs):
            out = []
            skipping: Dict[int, bool] = {}
            for pi, p in enumerate(pk):
                pid, pusi, has, off, _ = _ts_packet_fields(p)
                if pusi:
                    skipping[pid] = (si, pi) in drop.get(pid, ())
                if skipping.get(pid):
                    continue
                out.append(p)
            cleaned.append(out)
        self._segs = cleaned
        # Continuity counters: payload packets per stream, per segment, so the
        # counter at the start of any segment of the endless stream is known.
        self._counts: List[Dict[int, int]] = []
        totals: Dict[int, int] = {}
        for pk in cleaned:
            c: Dict[int, int] = {}
            for p in pk:
                pid, _, has, _, _ = _ts_packet_fields(p)
                if has:
                    c[pid] = c.get(pid, 0) + 1
            self._counts.append(c)
            for pid, n in c.items():
                totals[pid] = totals.get(pid, 0) + n
        self._totals = totals

    # -- serving ---------------------------------------------------------
    @property
    def count(self) -> int:
        return len(self._segs)

    def current_seq(self, now: Optional[float] = None) -> int:
        """The segment of the endless stream that is 'live' right now."""
        elapsed = max(0.0, (time.monotonic() if now is None else now) - self.anchor)
        loops = int(elapsed // self.loop_seconds)
        rest = elapsed - loops * self.loop_seconds
        j = 0
        for j, d in enumerate(self.durations):
            if rest < d:
                break
            rest -= d
        return loops * self.count + j

    def playlist(self, seg_url, now: Optional[float] = None, window: int = 4) -> str:
        """A live media playlist (no ENDLIST). seg_url(seq) gives each URI."""
        seq = self.current_seq(now)
        first = max(0, seq - window + 1)
        target = int(-(-max(self.durations) // 1))
        lines = ['#EXTM3U', '#EXT-X-VERSION:3', f'#EXT-X-TARGETDURATION:{target}',
                 f'#EXT-X-MEDIA-SEQUENCE:{first}']
        for n in range(first, seq + 1):
            lines.append(f'#EXTINF:{self.durations[n % self.count]:.3f},')
            lines.append(seg_url(n))
        return '\n'.join(lines) + '\n'

    def segment(self, seq: int) -> bytes:
        """Segment seq of the endless stream: timestamps and counters moved on."""
        if seq < 0:
            raise ValueError(seq)
        hit = self._cache.get(seq)
        if hit is not None:
            self._cache.move_to_end(seq)
            return hit
        loops, j = divmod(seq, self.count)
        shift = loops * self.loop_ticks
        cc: Dict[int, int] = {}
        for pid, total in self._totals.items():
            before = sum(c.get(pid, 0) for c in self._counts[:j])
            cc[pid] = (loops * total + before) % 16
        last: Dict[int, int] = {}
        out = bytearray()
        for p in self._segs[j]:
            b = bytearray(p)
            pid, pusi, has, off, alen = _ts_packet_fields(b)
            if has:
                b[3] = (b[3] & 0xF0) | cc.get(pid, 0)
                last[pid] = cc.get(pid, 0)
                cc[pid] = (cc.get(pid, 0) + 1) % 16
            elif pid in last:
                b[3] = (b[3] & 0xF0) | last[pid]
            if shift:
                if alen and b[5] & 0x10:            # PCR
                    base = (b[6] << 25 | b[7] << 17 | b[8] << 9 | b[9] << 1 | b[10] >> 7)
                    base = (base + shift) % PTS_WRAP
                    b[6] = (base >> 25) & 0xFF
                    b[7] = (base >> 17) & 0xFF
                    b[8] = (base >> 9) & 0xFF
                    b[9] = (base >> 1) & 0xFF
                    b[10] = ((base & 1) << 7) | (b[10] & 0x7F)
                if pusi and has and _pes_header(b, off) is not None:
                    flags = b[off + 7] >> 6
                    _pts_set(b, off + 9, _pts_get(b, off + 9) + shift)
                    if flags == 3:
                        _pts_set(b, off + 14, _pts_get(b, off + 14) + shift)
            out += b
        data = bytes(out)
        self._cache[seq] = data
        while len(self._cache) > self.CACHE_SEGMENTS:
            self._cache.popitem(last=False)
        return data


class LoopViewer:
    """An ingest that is being shown an outage video."""
    __slots__ = ('kind', 'channel', 'video', 'started', 'last')

    def __init__(self, kind: str, channel: str, video: LoopVideo, started: float):
        self.kind = kind
        self.channel = channel
        self.video = video
        self.started = started
        self.last = started


def load_loop_video(kind: str, folder: Path, source: str, gen: int) -> LoopVideo:
    """Load a video folder made by build_loop_video (index.json + segments)."""
    meta = json.loads((folder / 'index.json').read_text(encoding='utf-8'))
    segs = []
    for name in meta['segments']:
        name = str(name)
        if not re.fullmatch(r's\d{1,3}\.ts', name):
            raise VideoError('The video index is damaged')
        segs.append((folder / name).read_bytes())
    return LoopVideo(kind, segs, source=source, name=str(meta.get('name', '')),
                     added=str(meta.get('added', '')), gen=gen)


def _ffmpeg_exe() -> Optional[str]:
    return os.environ.get('M3U_FFMPEG') or shutil.which('ffmpeg')


async def _run_ffmpeg(args: List[str], timeout: float) -> Tuple[int, str]:
    exe = _ffmpeg_exe()
    if not exe:
        raise VideoError('ffmpeg is not installed, so videos cannot be converted')
    proc = await asyncio.create_subprocess_exec(
        exe, '-hide_banner', '-nostdin', *args,
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
    try:
        _, err = await asyncio.wait_for(proc.communicate(), timeout)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise VideoError('Converting the video took too long')
    except BaseException:
        if proc.returncode is None:
            proc.kill()
        raise
    return proc.returncode, err.decode('utf-8', 'replace')


async def build_loop_video(src: Path, out: Path, name: str, timeout: float = 900) -> float:
    """Convert any video file into an outage-video folder: 4-second 1080p
    H.264/AAC MPEG-TS segments, index.json and a preview.mp4. The result is
    loaded once to prove it loops. Returns its length in seconds."""
    out.mkdir(parents=True, exist_ok=True)
    guard = ['-protocol_whitelist', 'file', '-format_whitelist', VIDEO_FORMAT_WHITELIST]
    _, info = await _run_ffmpeg([*guard, '-i', str(src)], 60)
    m = re.search(r'Duration: (\d+):(\d\d):(\d\d(?:\.\d+)?)', info)
    if not m or not re.search(r'Stream #\S+: Video:', info):
        raise VideoError("That file couldn't be read as a video")
    dur = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))
    if dur < VIDEO_MIN_SECONDS:
        raise VideoError(f'The video must be at least {VIDEO_MIN_SECONDS} seconds long')
    # 30 fps, and a whole number of 16-frame blocks: 16 frames is also a whole
    # number of AAC frames (1024 samples at 48 kHz), so sound and picture
    # loop together.
    frames = int(min(dur, VIDEO_MAX_SECONDS) * 30) // 16 * 16
    has_audio = bool(re.search(r'Stream #\S+: Audio:', info))
    inputs = [*guard, '-i', str(src)]
    if has_audio:
        maps = ['-map', '0:v:0', '-map', '0:a:0']
    else:
        inputs += ['-f', 'lavfi', '-i', 'anullsrc=r=48000:cl=stereo']
        maps = ['-map', '0:v:0', '-map', '1:a:0']
    for old in out.glob('s*.ts'):
        old.unlink()
    code, err = await _run_ffmpeg([
        '-y', *inputs, *maps,
        '-vf', ('scale=1920:1080:force_original_aspect_ratio=decrease,'
                'pad=1920:1080:(ow-iw)/2:(oh-ih)/2:color=black,fps=30,format=yuv420p,setsar=1'),
        '-af', 'aresample=48000,apad',
        '-frames:v', str(frames), '-t', f'{frames / 30:.4f}',
        '-c:v', 'libx264', '-preset', 'veryfast', '-profile:v', 'high', '-level', '4.0',
        '-crf', '22', '-maxrate', '6M', '-bufsize', '12M',
        '-g', str(VIDEO_SEGMENT_SECONDS * 30), '-keyint_min', str(VIDEO_SEGMENT_SECONDS * 30),
        '-sc_threshold', '0', '-c:a', 'aac', '-b:a', '128k', '-ac', '2', '-ar', '48000',
        '-f', 'segment', '-segment_time', str(VIDEO_SEGMENT_SECONDS),
        '-segment_format', 'mpegts', '-reset_timestamps', '0', '-segment_time_delta', '0.05',
        str(out / 's%d.ts')], timeout)
    names = sorted((p.name for p in out.glob('s*.ts')), key=lambda n: int(n[1:-3]))
    if code != 0 or not names:
        tail = err.strip().splitlines()[-1:] or ['']
        logger.warning(f"[VIDEO] ffmpeg could not convert {name!r}: {tail[0][:200]}")
        raise VideoError("That file couldn't be converted into a video")
    # The preview is the same loop as an MP4 a browser can play.
    concat = 'concat:' + '|'.join(str(out / n) for n in names)
    code, err = await _run_ffmpeg([
        '-y', '-protocol_whitelist', 'file,concat', '-i', concat, '-c', 'copy',
        '-bsf:a', 'aac_adtstoasc', '-movflags', '+faststart', str(out / 'preview.mp4')], timeout)
    if code != 0:
        raise VideoError("The preview couldn't be made")
    (out / 'index.json').write_text(json.dumps({
        'segments': names, 'name': name[:120],
        'added': local_now().strftime('%Y-%m-%d %H:%M')}, indent=1), encoding='utf-8')
    video = load_loop_video('check', out, 'check', 0)
    return video.loop_seconds



CARD_FPS = (('24000/1001', 24000 / 1001), ('24', 24.0), ('25', 25.0), ('30000/1001', 30000 / 1001),
            ('30', 30.0), ('50', 50.0), ('60000/1001', 60000 / 1001), ('60', 60.0))
CARD_PROFILES = {'baseline': 'baseline', 'constrained baseline': 'baseline', 'main': 'main', 'high': 'high'}
CARD_LAYOUTS = {1: 'mono', 2: 'stereo', 6: '5.1'}


@dataclass(frozen=True)
class CardFormat:
    """What a channel's video looks like to the media server, closely enough
    that a card made to it can be spliced in without a transcode restarting."""
    width: int
    height: int
    fps: str
    profile: str
    rate: int
    channels: int
    program: int
    pmt_pid: int
    video_pid: int
    audio_pid: int

    @property
    def key(self) -> str:
        return (f"{self.width}x{self.height}_{self.fps.replace('/', 'd')}_{self.profile}_{self.rate}"
                f"_{self.channels}_{self.program}_{self.pmt_pid}_{self.video_pid}_{self.audio_pid}")

    def describe(self) -> str:
        fps = dict(CARD_FPS)[self.fps]
        return f"{self.width}x{self.height} at {fps:.2f} fps"


async def probe_card_format(data: bytes) -> Optional[CardFormat]:
    """The format of one live segment, or None when a card can't match it
    (not H.264 with AAC, an unusual frame rate, 10-bit, unreadable)."""
    prog = TsProgram.parse(data)
    if (not prog or prog['video_type'] != 0x1B or prog['audio_type'] != 0x0F
            or not prog['program']):
        return None
    fd, name = tempfile.mkstemp(suffix='.ts')
    try:
        with os.fdopen(fd, 'wb') as f:
            f.write(data)
        _, info = await _run_ffmpeg(['-protocol_whitelist', 'file', '-i', name], 30)
    finally:
        try:
            os.unlink(name)
        except OSError:
            pass
    vline = next((l for l in info.splitlines() if 'Video: h264' in l), '')
    aline = next((l for l in info.splitlines() if 'Audio: aac' in l), '')
    prof = re.search(r'h264 \(([^)]*)\)', vline)
    size = re.search(r', (\d{2,5})x(\d{2,5})', vline)
    fps = re.search(r'([\d.]+) fps', vline)
    rate = re.search(r'(\d+) Hz', aline)
    lay = re.search(r'Hz, ([^,]+),', aline)
    if not (prof and size and fps and rate and lay) or 'yuv420p10' in vline or 'yuv422' in vline:
        return None
    profile = CARD_PROFILES.get(prof.group(1).strip().lower())
    name_fps, val = min(CARD_FPS, key=lambda c: abs(c[1] - float(fps.group(1))))
    words = lay.group(1).strip()
    ch = {'mono': 1, 'stereo': 2}.get(words) or (6 if words.startswith('5.1') else None)
    m = re.match(r'(\d+) channels', words)
    if m:
        ch = int(m.group(1))
    if profile is None or abs(val - float(fps.group(1))) > 0.5 or ch not in CARD_LAYOUTS:
        return None
    return CardFormat(int(size.group(1)), int(size.group(2)), name_fps, profile, int(rate.group(1)), ch,
                      prog['program'], prog['pmt_pid'], prog['video_pid'], prog['audio_pid'])


async def probe_picture(data: bytes) -> Optional[dict]:
    """Picture size and codec of one segment, read by ffmpeg; None when unreadable."""
    if not data or not _ffmpeg_exe():
        return None
    fd, name = tempfile.mkstemp(suffix='.ts')
    try:
        with os.fdopen(fd, 'wb') as f:
            f.write(data)
        _, info = await _run_ffmpeg(['-protocol_whitelist', 'file', '-i', name], 30)
    except (VideoError, OSError, asyncio.TimeoutError):
        return None
    finally:
        try:
            os.unlink(name)
        except OSError:
            pass
    vline = next((l for l in info.splitlines() if 'Video: ' in l), '')
    codec = re.search(r'Video: (\w+)', vline)
    size = re.search(r', (\d{2,5})x(\d{2,5})', vline)
    if not (codec and size):
        return None
    return {'width': int(size.group(1)), 'height': int(size.group(2)), 'codec': codec.group(1)}


async def build_bridge_card(master: Path, fmt: CardFormat, timeout: float = 120) -> LoopVideo:
    """The reconnecting card, re-encoded to the channel's format: about four
    seconds in two segments, same program and track numbers, looping."""
    rate = dict(CARD_FPS)[fmt.fps]
    frames = round(4 * rate)
    frames += frames % 2
    half = frames // 2
    out = Path(tempfile.mkdtemp(prefix='card'))
    try:
        code, err = await _run_ffmpeg([
            '-y', '-i', str(master), '-f', 'lavfi',
            '-i', f'anullsrc=r={fmt.rate}:cl={CARD_LAYOUTS[fmt.channels]}',
            '-map', '0:v:0', '-map', '1:a:0',
            '-vf', (f'scale={fmt.width}:{fmt.height}:force_original_aspect_ratio=decrease,'
                    f'pad={fmt.width}:{fmt.height}:(ow-iw)/2:(oh-ih)/2:color=0x0a0d13,'
                    f'fps={fmt.fps},format=yuv420p,setsar=1'),
            '-frames:v', str(frames), '-t', f'{frames / rate:.4f}',
            '-c:v', 'libx264', '-preset', 'veryfast', '-profile:v', fmt.profile,
            '-g', str(half), '-keyint_min', str(half), '-sc_threshold', '0',
            '-c:a', 'aac', '-b:a', '96k', '-ac', str(fmt.channels), '-ar', str(fmt.rate),
            '-streamid', f'0:{fmt.video_pid}', '-streamid', f'1:{fmt.audio_pid}',
            '-f', 'segment', '-segment_time', f'{half / rate:.4f}', '-segment_format', 'mpegts',
            '-segment_format_options', f'mpegts_pmt_start_pid={fmt.pmt_pid}:mpegts_service_id={fmt.program}',
            '-reset_timestamps', '0', '-segment_time_delta', '0.05', str(out / 's%d.ts')], timeout)
        names = sorted((p.name for p in out.glob('s*.ts')), key=lambda n: int(n[1:-3]))
        if code != 0 or not names:
            tail = err.strip().splitlines()[-1:] or ['']
            raise VideoError(f"The reconnecting card couldn't be made: {tail[0][:200]}")
        return LoopVideo('reconnecting', [(out / n).read_bytes() for n in names], source='default',
                         name='Reconnecting')
    finally:
        shutil.rmtree(out, ignore_errors=True)


# --- Email: the HTML version of every message ---------------------------------
MAIL_FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif"
MAIL_MONO = "ui-monospace, 'SF Mono', Consolas, 'DejaVu Sans Mono', Menlo, monospace"


def mail_html(subject: str, body: str, footer_link: str = '') -> str:
    """The HTML part of an email, built from its plain text so the two always
    say the same thing. Blank lines separate paragraphs; a line indented by
    four spaces is a code, set apart in large monospace. Email-safe on purpose:
    a table layout, inline styles, no images, fonts, links to load or scripts.
    Light by default, with a dark version for mail apps that support it."""
    import html as _h
    blocks = [b for b in body.strip('\n').split('\n\n') if b.strip()]
    rows = []
    for b in blocks:
        if all(line.startswith('    ') for line in b.split('\n')):
            code = _h.escape(b.strip())
            rows.append(
                '<tr><td style="padding:4px 0 20px 0;">'
                '<table role="presentation" cellpadding="0" cellspacing="0" border="0"><tr>'
                '<td class="m-code" style="background:#eef0fe;border:1px solid #d5daff;border-radius:8px;'
                f'padding:14px 22px;font-family:{MAIL_MONO};font-size:26px;font-weight:600;'
                f'letter-spacing:0.08em;color:#2b3790;">{code}</td></tr></table></td></tr>')
        else:
            text = '<br>'.join(_h.escape(line) for line in b.split('\n'))
            rows.append('<tr><td class="m-text" style="padding:0 0 16px 0;font-size:15px;line-height:1.6;'
                        f'color:#27303f;">{text}</td></tr>')
    link = (f'<br><a href="{_h.escape(footer_link, quote=True)}" style="color:#4c5bd9;">'
            f'{_h.escape(footer_link)}</a>' if footer_link else '')
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<meta name="supported-color-schemes" content="light dark">
<title>{_h.escape(subject)}</title>
<style>
@media (prefers-color-scheme: dark) {{
  body, .m-page {{ background:#0a0d13 !important; }}
  .m-card {{ background:#11161f !important; border-color:#212a3a !important; }}
  .m-text {{ color:#e6e9ef !important; }}
  .m-code {{ background:#1c2433 !important; border-color:#2c374b !important; color:#c9d0ff !important; }}
  .m-foot {{ color:#8590a3 !important; border-color:#212a3a !important; }}
  .m-foot a {{ color:#9fa9ff !important; }}
}}
@media only screen and (max-width: 520px) {{
  .m-pad {{ padding-left:20px !important; padding-right:20px !important; }}
}}
</style>
</head>
<body style="margin:0;padding:0;background:#f3f4f8;">
<table role="presentation" class="m-page" width="100%" cellpadding="0" cellspacing="0" border="0" style="background:#f3f4f8;">
<tr><td align="center" style="padding:28px 12px;">
<table role="presentation" class="m-card" width="100%" cellpadding="0" cellspacing="0" border="0"
 style="max-width:560px;background:#ffffff;border:1px solid #e1e4ec;border-radius:12px;font-family:{MAIL_FONT};">
<tr><td style="background:#11161f;border-radius:11px 11px 0 0;padding:18px 32px;" class="m-pad">
<span style="font-size:15px;font-weight:600;color:#ffffff;">M3U Stream Manager</span>
</td></tr>
<tr><td style="height:3px;line-height:3px;font-size:0;background:#5b6cf0;">&nbsp;</td></tr>
<tr><td class="m-pad" style="padding:28px 32px 8px 32px;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" border="0">
{''.join(rows)}
</table>
</td></tr>
<tr><td class="m-pad m-foot" style="padding:16px 32px 22px 32px;border-top:1px solid #e1e4ec;font-size:12px;line-height:1.5;color:#6b7487;">
Sent by M3U Stream Manager.{link}
</td></tr>
</table>
</td></tr>
</table>
</body>
</html>"""


class SourceStatus:
    """Track the status and usage of a source"""
    def __init__(self, url: str, priority: int, config_key: str = '', name: str = ''):
        self.url = url
        self.priority = priority
        # The sourceN prefix of its options in [sources], and an optional
        # display name ([sources] sourceN_name) shown on the dashboard.
        self.config_key = config_key
        self.name = name
        self.marked_unavailable = False
        self.mark_time: Optional[datetime] = None
        self.total_watch_time = timedelta(0)
        self.active_streams: Dict[str, 'ActiveStream'] = {}
        self.recent_failures: int = 0  # Track failures for this source
        self.last_failure_time: Optional[datetime] = None
        self.early_failures: int = 0  # Failures in first 30 seconds (likely source issues)
        self.late_failures: int = 0   # Failures after 30+ seconds (likely provider issues)
        # When this source was last handed to a client. Each proxy request starts a
        # NEW provider connection (Emby spawns a fresh ffmpeg per live stream), so a
        # source that was just used may still be counted as occupied provider-side.
        self.last_assigned: Optional[datetime] = None
        # The channel checking this account before moving to it. The check takes
        # several awaits, and nothing else may take the account meanwhile.
        self.reserved_by: Optional[object] = None
    
    def mark_assigned(self):
        """Record that this source was just handed out."""
        self.last_assigned = utcnow()
    
    def cooldown_remaining(self) -> float:
        """Seconds left before this source should be reused. 0 if ready."""
        if self.last_assigned is None:
            return 0.0
        elapsed = (utcnow() - self.last_assigned).total_seconds()
        return max(0.0, FailoverTuning.source_cooldown - elapsed)
    
    def in_cooldown(self) -> bool:
        return self.cooldown_remaining() > 0
    
    def add_stream(self, stream_key: str, channel_name: str, client_ip: str) -> 'ActiveStream':
        """Add an active stream"""
        stream = ActiveStream(
            channel_name=channel_name,
            source=self,
            client_ip=client_ip
        )
        self.active_streams[stream_key] = stream
        return stream
        
    def remove_stream(self, stream_key: str,
                      until: Optional[datetime] = None) -> timedelta:
        """
        Remove stream and return the watch time charged to THIS source.

        Only the slice since the stream was last billed is counted. Under
        mid-stream rotation the same ActiveStream passes through several
        sources; charging each one the full elapsed duration is how every
        account hit the watch-time cap at once on 2026-09-19.
        """
        if stream_key in self.active_streams:
            stream = self.active_streams[stream_key]
            now = until or utcnow()
            billed_from = stream.billed_until or stream.start_time
            duration = now - billed_from
            if duration.total_seconds() < 0:
                duration = timedelta(0)
            stream.billed_until = now
            self.total_watch_time += duration
            del self.active_streams[stream_key]
            return duration
        return timedelta(0)
    
    def record_failure(self, playback_seconds: float = 0):
        """Record a stream failure on this source with context"""
        self.recent_failures += 1
        self.last_failure_time = utcnow()
        
        # Categorize the failure
        if playback_seconds < 30:
            self.early_failures += 1
            failure_type = "early"
        else:
            self.late_failures += 1
            failure_type = "late"
        
        logger.warning(f"Source {self.priority} recorded {failure_type} failure "
                      f"(playback: {playback_seconds:.0f}s, total recent: {self.recent_failures}, "
                      f"early: {self.early_failures}, late: {self.late_failures})")
    
    def has_source_problems(self) -> bool:
        """Check if this source has pattern of early failures (source-specific issues)"""
        # 2+ early failures suggests the source itself has problems
        return self.early_failures >= 2
    
    def reset_failures(self):
        """Reset failure count (called periodically)"""
        if self.last_failure_time:
            # Reset if last failure was more than 10 minutes ago
            if (utcnow() - self.last_failure_time).total_seconds() > 600:
                if self.recent_failures > 0:
                    logger.info(f"Source {self.priority} failure counts reset "
                               f"(was: {self.recent_failures} total, {self.early_failures} early)")
                self.recent_failures = 0
                self.early_failures = 0
                self.late_failures = 0
    
    def get_current_watch_time(self) -> timedelta:
        """Get total watch time including active streams"""
        total = self.total_watch_time
        now = utcnow()
        for stream in self.active_streams.values():
            # Same rule as remove_stream: only the slice this source is
            # currently serving, not the whole session.
            billed_from = stream.billed_until or stream.start_time
            slice_time = now - billed_from
            if slice_time.total_seconds() > 0:
                total += slice_time
        return total
    
    def check_watch_time_limit(self, max_hours: float = 2.5) -> bool:
        """Check if watch time exceeds limit"""
        current_total = self.get_current_watch_time()
        if current_total.total_seconds() / 3600 > max_hours:
            if not self.marked_unavailable:
                self.marked_unavailable = True
                self.mark_time = utcnow()
                logger.warning(f"Source {self.priority} marked - watch time {current_total}")
                return True
        return False
    
    def is_available(self) -> bool:
        """Check if source is available"""
        return not self.marked_unavailable and self.is_free()

    def is_free(self) -> bool:
        """No stream on it, and no channel about to move to it."""
        return len(self.active_streams) == 0 and self.reserved_by is None
    
    def reset(self):
        """Reset source for nightly restart"""
        self.marked_unavailable = False
        self.mark_time = None
        self.total_watch_time = timedelta(0)
        self.recent_failures = 0
        self.last_failure_time = None


# ---------------------------------------------------------------------------
# Sign-in, users, two-step codes and the media server key
# ---------------------------------------------------------------------------
#
# Everything is kept in auth.json next to config.ini (the /data volume), never
# in config.ini: passwords are stored only as scrypt hashes, sessions only as
# SHA-256 hashes of the cookie, recovery codes only as hashes. The file is
# written 0600 and re-read when it changes on disk, so the command-line reset
# (--reset-login) takes effect without a restart.
#
# Three kinds of route (see AuthMixin._auth_middleware):
#   open      the dashboard page itself, sign-in and setup, /health
#   media     /playlist.m3u and /stream/...: what the media server's tuner
#             calls. It cannot sign in, so it carries ?key=<media server key>
#             when the key is required.
#   signed    /seg/ and /aac/: each link is HMAC-signed by this proxy and
#             cannot be made up, so it needs nothing more.
#   anything else needs a signed-in session; only admins may change things.
# A route added later and not listed falls into "anything else": fail closed.

EMAIL_RE = re.compile(r'^[^@\s<>"(),;:]{1,64}@[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?'
                      r'(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)+$')


def valid_email(addr: str) -> bool:
    return bool(addr) and len(addr) <= 254 and bool(EMAIL_RE.match(addr))


def mask_email(addr: str) -> str:
    """k***@example.com: enough to tell addresses apart in the log, not to read them."""
    local, _, domain = str(addr or '').partition('@')
    return f"{local[:1]}***@{domain}" if domain else '***'


PASSWORD_MIN, PASSWORD_MAX = 10, 256
USERNAME_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{2,31}$')
ROLES = ('admin', 'viewer')
SESSION_COOKIE = 'm3u_session'
SESSION_SHORT_HOURS = 12
SESSION_LONG_DAYS = 30
TOTP_STEP, TOTP_DIGITS, TOTP_ISSUER = 30, 6, 'M3U Stream Manager'
RECOVERY_CODES = 10
_RECOVERY_ALPHABET = 'abcdefghjkmnpqrstuvwxyz23456789'
_SCRYPT = (1 << 14, 8, 1)          # n, r, p: about 16 MB and 50 ms per check


def hash_password(password: str) -> str:
    n, r, p = _SCRYPT
    salt = secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode('utf-8'), salt=salt, n=n, r=r, p=p, dklen=32)
    return f"scrypt${n}${r}${p}${base64.b64encode(salt).decode()}${base64.b64encode(dk).decode()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algo, n, r, p, salt, dk = stored.split('$')
        if algo != 'scrypt':
            return False
        want = base64.b64decode(dk)
        got = hashlib.scrypt(password.encode('utf-8'), salt=base64.b64decode(salt),
                             n=int(n), r=int(r), p=int(p), dklen=len(want))
        return hmac.compare_digest(got, want)
    except Exception:
        return False


# Checked against when the name is unknown, so a wrong name takes as long as
# a wrong password and the timing does not tell which names exist.
_DUMMY_HASH = hash_password(secrets.token_hex(8))


def password_problem(password) -> Optional[str]:
    if not isinstance(password, str) or len(password) < PASSWORD_MIN:
        return f'Use at least {PASSWORD_MIN} characters'
    if len(password) > PASSWORD_MAX:
        return f'{PASSWORD_MAX} characters at most'
    if password.strip() != password:
        return 'Must not start or end with a space'
    return None


def new_totp_secret() -> str:
    return base64.b32encode(secrets.token_bytes(20)).decode('ascii').rstrip('=')


def totp_code(secret_b32: str, counter: int, digits: int = TOTP_DIGITS) -> str:
    """RFC 6238 (HMAC-SHA1, 30 s steps), the kind every authenticator app reads."""
    key = base64.b32decode(secret_b32 + '=' * (-len(secret_b32) % 8), casefold=True)
    mac = hmac.new(key, struct.pack('>Q', counter), hashlib.sha1).digest()
    o = mac[-1] & 0x0F
    value = (struct.unpack('>I', mac[o:o + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return f"{value:0{digits}d}"


def totp_match(secret_b32: str, code, last_counter: int = 0,
               now: Optional[float] = None) -> Optional[int]:
    """
    The time step a code belongs to, allowing one step of clock drift either
    way, or None. A step at or before last_counter is refused, so a code that
    was seen once (over a shoulder, in a proxy log) cannot be used again.
    """
    code = re.sub(r'\s', '', str(code or ''))
    if not re.fullmatch(rf'\d{{{TOTP_DIGITS}}}', code) or not secret_b32:
        return None
    current = int((time.time() if now is None else now) // TOTP_STEP)
    found = None
    for step in (current - 1, current, current + 1):
        if step > last_counter and hmac.compare_digest(totp_code(secret_b32, step), code):
            found = step
    return found


def totp_uri(secret_b32: str, name: str) -> str:
    label = urllib.parse.quote(f"{TOTP_ISSUER}:{name}")
    return (f"otpauth://totp/{label}?secret={secret_b32}"
            f"&issuer={urllib.parse.quote(TOTP_ISSUER)}&algorithm=SHA1&digits={TOTP_DIGITS}&period={TOTP_STEP}")


def _recovery_norm(code) -> str:
    return re.sub(r'[\s-]', '', str(code or '')).lower()


def new_recovery_codes() -> Tuple[List[str], List[str]]:
    """(codes to show once, hashes to keep)."""
    codes = []
    for _ in range(RECOVERY_CODES):
        raw = ''.join(secrets.choice(_RECOVERY_ALPHABET) for _ in range(12))
        codes.append(f"{raw[:4]}-{raw[4:8]}-{raw[8:]}")
    return codes, [hashlib.sha256(_recovery_norm(c).encode()).hexdigest() for c in codes]


def parse_cidrs(value: str) -> List[ipaddress._BaseNetwork]:
    nets = []
    for part in re.split(r'[\s,]+', value or ''):
        if part:
            nets.append(ipaddress.ip_network(part, strict=False))
    return nets


_FRAME_ORIGIN_RE = re.compile(r'(?i)(https?)://(\[[0-9a-f:.]+\]|[a-z0-9](?:[a-z0-9-]*[a-z0-9])?'
                              r'(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*)(?::(\d{1,5}))?/?')
FRAME_ORIGINS_MAX = 5


def parse_frame_origins(value: str) -> List[str]:
    """
    Pages allowed to show the dashboard inside themselves (security.frame_from),
    as scheme://host[:port]. Each one goes into the Content-Security-Policy
    header, so anything but a plain address is refused: no paths, wildcards,
    quotes, semicolons or keywords.
    """
    out: List[str] = []
    for part in re.split(r'[\s,]+', value or ''):
        if not part:
            continue
        mt = _FRAME_ORIGIN_RE.fullmatch(part)
        if not mt:
            raise ValueError(f'{part!r} is not an address such as http://192.168.1.10:8080')
        scheme, host, port = mt.group(1).lower(), mt.group(2).lower(), mt.group(3)
        if host.startswith('['):
            ipaddress.IPv6Address(host[1:-1])      # ValueError if it is not one
        if port is not None and not 0 < int(port) <= 65535:
            raise ValueError(f'{part!r} has a port outside 1 to 65535')
        origin = f'{scheme}://{host}' + (f':{int(port)}' if port else '')
        if origin not in out:
            out.append(origin)
    if len(out) > FRAME_ORIGINS_MAX:
        raise ValueError(f'{FRAME_ORIGINS_MAX} addresses at most')
    return out


class AuthStore:
    """auth.json: users, sessions and the media server key."""

    def __init__(self, path: str = 'auth.json'):
        self.path = path
        self.data = self._empty()
        self._mtime = None
        # The file is there but can't be read, and there is no good copy: nobody
        # can sign in, first-time setup stays shut and nothing is written.
        self.broken = False
        self._read_ok = False
        self.load()

    @staticmethod
    def _empty() -> dict:
        return {'version': 1, 'users': [], 'sessions': {}, 'stream_key': ''}

    def load(self):
        try:
            mtime = os.stat(self.path).st_mtime_ns
        except FileNotFoundError:
            self.data, self._mtime, self.broken = self._empty(), None, False
            return
        try:
            data = self._read(self.path)
        except Exception as e:
            self._load_failed(e, mtime)
            return
        self.data, self._mtime = data, mtime
        self._read_ok, self.broken = True, False

    @staticmethod
    def _read(path: str) -> dict:
        with open(path, encoding='utf-8') as f:
            data = json.load(f)
        if not isinstance(data, dict) or not isinstance(data.get('users'), list):
            raise ValueError('not an auth file')
        data.setdefault('sessions', {})
        data.setdefault('stream_key', '')
        return data

    def _load_failed(self, e: Exception, mtime: int):
        """A damaged file must not become "no users": that would reopen first-time
        setup, and the next save would replace every account with nothing."""
        name = os.path.basename(self.path)
        self._mtime = mtime
        if self._read_ok:
            logger.error(f"[AUTH] could not read {name}: {_err(e)} - keeping the accounts already loaded")
            return
        if isinstance(e, OSError):
            # Not damaged, only out of reach (permissions, a share that is away).
            self.broken, self._mtime = True, None
            logger.error(f"[AUTH] could not open {name}: {_err(e)} - nobody can sign in until it can be read")
            return
        kept = f"{self.path}.damaged-{int(time.time())}"
        try:
            shutil.copy2(self.path, kept)
        except OSError:
            kept = ''
        note = f" The damaged file is kept as {os.path.basename(kept)}." if kept else ''
        try:
            self.data = self._read(self.path + '.bak')
        except Exception:
            self.broken = True
            logger.error(f"[AUTH] {name} is damaged ({_err(e)}) and there is no good copy of it, so nobody can sign in."
                         f"{note} Put back {name} from a backup, or delete it and restart to set up sign-in again.")
            return
        self._read_ok, self.broken = True, False
        logger.error(f"[AUTH] {name} is damaged ({_err(e)}) - using the last good copy, {name}.bak "
                     f"({len(self.users)} user{'s' if len(self.users) != 1 else ''}).{note}")
        self.save()

    def maybe_reload(self):
        try:
            mtime = os.stat(self.path).st_mtime_ns
        except FileNotFoundError:
            mtime = None
        if mtime != self._mtime:
            self.load()
            if self.broken:
                return
            logger.info(f"[AUTH] {os.path.basename(self.path)} changed on disk - reloaded "
                        f"({len(self.users)} user{'s' if len(self.users) != 1 else ''})")

    def save(self):
        if self.broken:
            return          # never write over accounts that could not be read
        now = time.time()
        self.data['sessions'] = {h: s for h, s in self.data['sessions'].items() if s.get('expires', 0) > now}
        text = json.dumps(self.data, indent=1)
        self._write(self.path, text)
        self._mtime = os.stat(self.path).st_mtime_ns
        self._read_ok = True
        # The same again as a spare, for the day a power cut damages the first.
        try:
            self._write(self.path + '.bak', text)
        except OSError as e:
            logger.warning(f"[AUTH] could not save {os.path.basename(self.path)}.bak: {_err(e)}")

    @staticmethod
    def _write(path: str, text: str):
        tmp = path + '.tmp'
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass

    # users
    @property
    def users(self) -> List[dict]:
        return self.data['users']

    def user(self, name) -> Optional[dict]:
        name = str(name or '').lower()
        return next((u for u in self.users if u['name'].lower() == name), None)

    def user_by_email(self, addr: str, verified_only: bool = True) -> Optional[dict]:
        addr = str(addr or '').strip().lower()
        if not addr:
            return None
        return next((u for u in self.users if (u.get('email') or '').lower() == addr
                     and (u.get('email_verified') or not verified_only)), None)

    def admins_enabled(self) -> List[dict]:
        return [u for u in self.users if u.get('role') == 'admin' and u.get('enabled')]

    def add_user(self, name: str, password_hash: str, role: str) -> dict:
        u = {'name': name, 'role': role, 'enabled': True, 'pw': password_hash,
             'totp': '', 'totp_last': 0, 'totp_pending': '', 'recovery': [],
             'created': time.time(), 'last_login': None,
             # onboarding: the first-sign-in steps still to finish. pw_temp: the
             # password was set by someone else and must be replaced first.
             'onboarding': True, 'pw_temp': False, 'email': '', 'email_verified': False}
        self.users.append(u)
        return u

    # sessions
    def new_session(self, user: dict, remember: bool) -> Tuple[str, dict]:
        token = secrets.token_urlsafe(32)
        now = time.time()
        life = SESSION_LONG_DAYS * 86400 if remember else SESSION_SHORT_HOURS * 3600
        s = {'user': user['name'].lower(), 'created': now, 'seen': now,
             'expires': now + life, 'remember': bool(remember)}
        self.data['sessions'][self.token_hash(token)] = s
        return token, s

    @staticmethod
    def token_hash(token: str) -> str:
        return hashlib.sha256(token.encode('utf-8')).hexdigest()

    def end_sessions(self, name: str, keep: Optional[str] = None) -> int:
        name = name.lower()
        gone = [h for h, s in self.data['sessions'].items() if s.get('user') == name and h != keep]
        for h in gone:
            del self.data['sessions'][h]
        return len(gone)

    def session_count(self, name: str) -> int:
        now, name = time.time(), name.lower()
        return sum(1 for s in self.data['sessions'].values()
                   if s.get('user') == name and s.get('expires', 0) > now)

    def stream_key(self) -> str:
        if not self.data.get('stream_key'):
            self.data['stream_key'] = secrets.token_urlsafe(24)
            self.save()
        return self.data['stream_key']


def _strip_port(hop: str) -> str:
    """'1.2.3.4:5678' -> '1.2.3.4', '[2001:db8::1]:80' -> '2001:db8::1'."""
    if hop.startswith('['):
        return hop[1:].split(']', 1)[0]
    if hop.count(':') == 1:
        return hop.split(':', 1)[0]
    return hop


class LoginThrottle:
    """5 failures within 15 minutes locks that name, or that address, for 15 minutes."""
    LIMIT, WINDOW, LOCK = 5, 900, 900

    def __init__(self):
        self.fails: Dict[str, deque] = defaultdict(deque)
        self.locked: Dict[str, float] = {}
        self.inflight: Dict[str, int] = defaultdict(int)

    def begin(self, *keys, now: Optional[float] = None) -> bool:
        """Reserve a try before the slow password check, so a burst of parallel
        requests can't get more than LIMIT guesses in before the lock lands."""
        now = time.time() if now is None else now
        for k in keys:
            recent = sum(1 for t in self.fails.get(k, ()) if t >= now - self.WINDOW)
            if recent + self.inflight[k] >= self.LIMIT:
                return False
        for k in keys:
            self.inflight[k] += 1
        return True

    def end(self, *keys):
        for k in keys:
            self.inflight[k] -= 1
            if self.inflight[k] <= 0:
                self.inflight.pop(k, None)

    def _prune(self, now: float):
        # Forget keys whose window or lock has passed, so made-up names
        # cannot pile up in memory.
        for k in [k for k, q in self.fails.items() if not q or q[-1] < now - self.WINDOW]:
            self.fails.pop(k, None)
        for k in [k for k, t in self.locked.items() if t <= now]:
            self.locked.pop(k, None)

    def wait(self, *keys, now: Optional[float] = None) -> float:
        now = time.time() if now is None else now
        return max([self.locked.get(k, 0) - now for k in keys] + [0])

    def fail(self, *keys, now: Optional[float] = None) -> List[str]:
        """Record a failure; returns the keys that just became locked."""
        now = time.time() if now is None else now
        self._prune(now)
        newly = []
        for k in keys:
            q = self.fails[k]
            q.append(now)
            while q and q[0] < now - self.WINDOW:
                q.popleft()
            if len(q) >= self.LIMIT and self.locked.get(k, 0) <= now:
                self.locked[k] = now + self.LOCK
                q.clear()
                newly.append(k)
        return newly

    def clear(self, *keys):
        for k in keys:
            self.fails.pop(k, None)
            self.locked.pop(k, None)


SECURITY_DEFAULTS = {'login': 1, 'require_2fa': 0, 'host_reset': 1, 'stream_key': 0, 'public_mode': 0,
                     'confirm_admin': 0, 'seg_expire': 0, 'seg_minutes': 60,
                     'public_url': '', 'trusted_proxies': '', 'frame_from': ''}


class AuthMixin:
    """Sign-in, users and the media server key, mixed into the proxy."""

    AUTH_FILE = 'auth.json'
    SETUP_FILE = 'setup_code.txt'
    RESET_FILE = 'password_reset.txt'
    RESET_MINUTES = 15
    OPEN_PATHS = {'/', '/health', '/api/auth/state', '/api/auth/login', '/api/auth/setup',
                  '/api/auth/forgot', '/api/auth/forgot/confirm'}
    EMAIL_SELF = {'/api/auth/email/confirm', '/api/auth/email/resend', '/api/auth/email/unlink'}
    MEDIA_EXACT = {'/playlist.m3u'}
    MEDIA_PREFIXES = ('/stream/',)
    SIGNED_PREFIXES = ('/seg/', '/aac/', '/placeholder/')
    # What a viewer may do besides the self-service /api/auth/ routes.
    VIEWER_ALLOWED = {('GET', '/status'), ('GET', '/api/logo'), ('GET', '/api/reports'), ('POST', '/api/reports'),
                      ('GET', '/api/changelog'), ('GET', '/api/recent')}
    SELF_SERVICE = {'/api/auth/state', '/api/auth/logout', '/api/auth/password',
                    '/api/auth/2fa/start', '/api/auth/2fa/confirm', '/api/auth/2fa/disable',
                    '/api/auth/2fa/recovery', '/api/auth/signout-others', '/api/auth/onboard/done',
                    '/api/auth/theme', '/api/auth/email/confirm', '/api/auth/email/resend', '/api/auth/email/unlink'}
    ENROLL_ONLY = {'/api/auth/state', '/api/auth/logout', '/api/auth/2fa/start', '/api/auth/2fa/confirm'}
    # While the first-sign-in steps are unfinished nothing else answers.
    ONBOARD_ONLY = ENROLL_ONLY | {'/api/auth/password', '/api/auth/onboard/done',
                                  '/api/auth/email/confirm', '/api/auth/email/resend'}

    # ---- set-up ------------------------------------------------------
    def _init_security(self):
        c = self.config
        self.sec_login = c.getint('security', 'login', fallback=SECURITY_DEFAULTS['login'])
        self.sec_require_2fa = c.getint('security', 'require_2fa', fallback=0)
        if self.sec_require_2fa not in (0, 1, 2):
            self.sec_require_2fa = 0
        self.sec_host_reset = c.getint('security', 'host_reset', fallback=SECURITY_DEFAULTS['host_reset'])
        self.sec_stream_key = c.getint('security', 'stream_key', fallback=0)
        self.sec_public_mode = c.getint('security', 'public_mode', fallback=0)
        self.sec_public_url = c.get('security', 'public_url', fallback='').strip().rstrip('/')
        self.sec_trusted_proxies = c.get('security', 'trusted_proxies', fallback='').strip()
        self.sec_confirm_admin = c.getint('security', 'confirm_admin', fallback=0)
        self.sec_seg_expire = c.getint('security', 'seg_expire', fallback=0)
        try:
            self.sec_seg_minutes = min(1440, max(5, c.getint('security', 'seg_minutes', fallback=60)))
        except ValueError:
            self.sec_seg_minutes = 60
        try:
            self._trusted_nets = parse_cidrs(self.sec_trusted_proxies)
        except ValueError:
            logger.error("[AUTH] [security] trusted_proxies is not a list of addresses - ignoring it")
            self._trusted_nets = []
        self.sec_frame_from = c.get('security', 'frame_from', fallback='').strip()
        try:
            self._frame_origins = parse_frame_origins(self.sec_frame_from)
        except ValueError as e:
            logger.error(f"[AUTH] [security] frame_from: {log_safe(str(e))} - ignoring it, so the dashboard "
                         f"is not shown inside other pages")
            self._frame_origins = []
        self.auth = AuthStore(self.AUTH_FILE)
        self.login_throttle = LoginThrottle()
        self.reset_throttle = LoginThrottle()     # how often reset codes may be asked for
        self._init_mail()
        self._init_notify()
        self._key_warned: Dict[str, float] = {}
        self._security_announce()

    # ---- email (optional) ----------------------------------------------
    MAIL_KEYS = ('enabled', 'smtp_host', 'smtp_port', 'security', 'username', 'password', 'from_address')

    def _init_mail(self):
        c = self.config
        self.mail_enabled = c.getint('email', 'enabled', fallback=0)
        self.mail_smtp_host = c.get('email', 'smtp_host', fallback='').strip()
        self.mail_smtp_port = c.getint('email', 'smtp_port', fallback=587)
        self.mail_security = c.get('email', 'security', fallback='starttls').strip() or 'starttls'
        self.mail_username = c.get('email', 'username', fallback='').strip()
        self.mail_password = c.get('email', 'password', fallback='').strip()
        self.mail_from_address = c.get('email', 'from_address', fallback='').strip()
        self._mail_tasks: Set[asyncio.Task] = set()
        if self.mail_enabled:
            logger.info("[EMAIL] Email: " + (f"on, through {self.mail_smtp_host}:{self.mail_smtp_port}"
                                             if self.mail_ready else "turned on but not filled in - nothing is sent"))

    # ---- notifications ---------------------------------------------------
    NOTIFY_REPEAT_SECONDS = 1800      # the same thing is not sent again within this
    NOTIFY_TEST_GAP = 10              # Send test, at most once per destination per this
    NOTIFY_HELD_MAX = 100
    NOTIFY_PRIORITY = {'provider_down': 'high', 'account_refused': 'high', 'channel_down': 'high',
                       'account_expiring': 'default', 'test_finished': 'low'}

    def _init_notify(self):
        c = self.config
        for s in NOTIFY_SETTINGS:
            if s.kind == 'bool' or s.kind == 'int':
                try:
                    value = c.getint('notify', s.option, fallback=s.default)
                except ValueError:
                    value = s.default
                if s.kind == 'int':
                    value = min(max(value, s.min), s.max)
            else:
                value = c.get('notify', s.option, fallback=s.default or '').strip()
                if value:
                    try:
                        value = coerce_setting(s, value)
                    except ValueError as e:
                        logger.warning(f"[NOTIFY] {s.label} in config.ini ignored: {e}")
                        value = ''
            setattr(self, f'notify_{s.option}', value)
        self._notify_sent: Dict[str, float] = {}
        self._notify_held: List[Tuple[str, str, str, List[str]]] = self._load_held()
        self._notify_dropped: Dict[str, int] = {}
        self._notify_tested: Dict[str, float] = {}
        self._notify_tasks: Set[asyncio.Task] = set()
        self._notify_flagged: Set[int] = set()
        self._notify_down_sent: Set[str] = set()

    def _notify_ready(self, dest: str) -> bool:
        return bool(self.notify_email_to if dest == 'email' else getattr(self, f'notify_{dest}_url', ''))

    @staticmethod
    def _local_now() -> datetime:
        return local_now()

    def _in_quiet_hours(self, wall: datetime) -> bool:
        start, end = self.notify_quiet_start, self.notify_quiet_end
        if not start or not end or start == end:
            return False
        now = wall.strftime('%H:%M')
        return start <= now < end if start < end else (now >= start or now < end)

    def notify(self, event: str, title: str, message: str, key: Optional[str] = None):
        """Tell every destination switched on for this event. Never waits: each
        send runs on its own, and a failed one is only logged."""
        dests = [d for d, _ in NOTIFY_DESTS
                 if getattr(self, f'notify_{event}_{d}', 0) and self._notify_ready(d)]
        if not dests:
            return
        now = time.monotonic()
        k = f"{event}:{key or title}"
        if now - self._notify_sent.get(k, -1e12) < self.NOTIFY_REPEAT_SECONDS:
            return
        if len(self._notify_sent) > 500:
            self._notify_sent = {a: t for a, t in self._notify_sent.items()
                                 if now - t < self.NOTIFY_REPEAT_SECONDS}
        self._notify_sent[k] = now
        if self._in_quiet_hours(self._local_now()):
            if len(self._notify_held) < self.NOTIFY_HELD_MAX:
                self._notify_held.append((event, title, message, dests))
                self._save_held()
            else:
                for d in dests:
                    self._notify_dropped[d] = self._notify_dropped.get(d, 0) + 1
            return
        for d in dests:
            self._notify_later(d, event, title, message)

    HELD_FILE = 'notify_held.json'

    def _load_held(self) -> List[Tuple[str, str, str, List[str]]]:
        """What quiet hours were holding when the app last stopped."""
        try:
            with open(self.HELD_FILE, encoding='utf-8') as f:
                data = json.load(f)
        except (OSError, ValueError):
            return []
        dests = {d for d, _ in NOTIFY_DESTS}
        return [(str(h[0]), str(h[1]), str(h[2]), [d for d in h[3] if d in dests])
                for h in (data if isinstance(data, list) else [])
                if isinstance(h, list) and len(h) == 4 and isinstance(h[3], list)][:self.NOTIFY_HELD_MAX]

    def _save_held(self):
        try:
            if not self._notify_held:
                if os.path.exists(self.HELD_FILE):
                    os.remove(self.HELD_FILE)
                return
            tmp = self.HELD_FILE + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(self._notify_held, f)
            os.replace(tmp, self.HELD_FILE)
        except OSError as e:
            logger.warning(f"Could not save {self.HELD_FILE}: {_err(e)}")

    def _flush_held_notifications(self):
        """Once quiet hours end, one summary per destination of what was held."""
        if not self._notify_held or self._in_quiet_hours(self._local_now()):
            return
        held, self._notify_held = self._notify_held, []
        self._save_held()
        dropped_by, self._notify_dropped = self._notify_dropped, {}
        for d, _ in NOTIFY_DESTS:
            dropped = dropped_by.get(d, 0)
            # The grid as it is now: a box unticked during quiet hours is respected.
            items = [(e, t, m) for e, t, m, dests in held
                     if d in dests and self._notify_ready(d) and getattr(self, f'notify_{e}_{d}', 0)]
            if not items:
                continue
            title = (f"While quiet hours were on: {items[0][1]}" if len(items) == 1 and not dropped
                     else f"While quiet hours were on: {len(items) + dropped} things happened")
            text = '\n'.join(f"- {t}: {m}" for _, t, m in items)
            if dropped:
                text += f'\n- And {dropped} more, not listed.'
            self._notify_later(d, 'quiet_summary', title, text)

    def _notify_later(self, dest: str, event: str, title: str, message: str):
        try:
            t = asyncio.get_running_loop().create_task(self._notify_deliver(dest, event, title, message))
        except RuntimeError:
            return
        self._notify_tasks.add(t)
        t.add_done_callback(self._notify_tasks.discard)

    # The internet being out is when "the provider is down" is sent, so one that
    # can't go out is tried again after these many seconds.
    NOTIFY_RETRY_SECONDS = (30, 120, 600, 1800)
    _NOTIFY_TRY_AGAIN = re.compile(r'no answer|could not (?:connect|reach)|HTTP (?:429|5\d\d)|Timeout|Disconnected|ClientOSError')

    async def _notify_deliver(self, dest: str, event: str, title: str, message: str):
        at = self._local_now()
        why = await self._notify_send(dest, event, title, message)
        for wait in self.NOTIFY_RETRY_SECONDS:
            if not why or not self._NOTIFY_TRY_AGAIN.search(why):
                return
            await asyncio.sleep(wait)
            why = await self._notify_send(dest, event, title,
                                          f"{message}\n(From {at:%H:%M}. It could not be sent sooner.)")

    async def _notify_send(self, dest: str, event: str, title: str, message: str) -> Optional[str]:
        """Send one notification. Returns None when it went, otherwise why not,
        in words that never include the address."""
        label = dict(NOTIFY_DESTS)[dest]
        title = _CONTROL_RE.sub(' ', title).strip() or 'M3U Stream Manager'
        if dest == 'email':
            why = await self.send_mail(self.notify_email_to, title, message)
            if why == 'email is not set up':
                logger.warning(f"[NOTIFY] Email: could not send '{title}' (fill in the Email settings first)")
            return why
        url = getattr(self, f'notify_{dest}_url', '')
        if not url:
            return 'not set up'
        if dest == 'discord':
            text = f"**{title}**\n{message}"
            if len(text) > 2000:
                text = text[:1999] + '\u2026'
            kw = {'json': {'content': text, 'username': 'M3U Stream Manager', 'allowed_mentions': {'parse': []}}}
        elif dest == 'ntfy':
            head = title if title.isascii() else \
                '=?UTF-8?B?' + base64.b64encode(title.encode('utf-8')).decode('ascii') + '?='
            kw = {'data': message.encode('utf-8'),
                  'headers': {'Title': head, 'Priority': self.NOTIFY_PRIORITY.get(event, 'default'),
                              'Tags': 'tv'}}
        else:
            kw = {'json': {'event': event, 'title': title, 'message': message,
                           'at': utcnow().isoformat(timespec='seconds')}}
        why = None
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                async with session.post(url, allow_redirects=False, **kw) as resp:
                    if resp.status >= 300:
                        why = f"HTTP {resp.status}"
        except asyncio.TimeoutError:
            why = 'no answer within 10 s'
        except aiohttp.ClientConnectorError:
            why = 'could not connect'
        except Exception as e:      # never the text: it can carry the address
            why = type(e).__name__
        if why:
            logger.warning(f"[NOTIFY] {label}: could not send '{title}' ({why})")
        else:
            logger.info(f"[NOTIFY] {label}: sent '{title}'")
        return why

    def _check_notify_states(self):
        """Changes the background loop notices: an account newly flagged, a
        channel down at the provider longer than the set time."""
        names = self._account_names()
        for i, src in enumerate(self.sources, 1):
            flagged = src.has_source_problems()
            if flagged and src.priority not in self._notify_flagged:
                self._notify_flagged.add(src.priority)
                name = names.get(self._acct_id(src)) or f"Account {i}"
                self.notify('account_refused', f"{name} is flagged",
                            f"The provider refused {name} {src.early_failures} times soon after a tune-in. "
                            f"It is tried last until it settles.", key=f"flag:{src.priority}")
            elif not flagged:
                self._notify_flagged.discard(src.priority)
        limit = timedelta(minutes=self.notify_channel_down_minutes)
        now = utcnow()
        for channel, (marked, _) in list(self.provider_down_channels.items()):
            if channel not in self._notify_down_sent and now - marked >= limit:
                self._notify_down_sent.add(channel)
                mins = int((now - marked).total_seconds() // 60)
                self.notify('channel_down', f"{channel} is down",
                            f"{channel} has been down at the provider for {mins} min, on every account tried.",
                            key=f"down:{channel}")
        self._notify_down_sent &= set(self.provider_down_channels)

    async def handle_notify_test(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            body = None
        dest = body.get('dest') if isinstance(body, dict) else None
        if dest not in dict(NOTIFY_DESTS):
            return web.json_response({'error': 'Unknown destination'}, status=400)
        if not self._notify_ready(dest):
            return web.json_response({'error': 'Save an address for it first.'}, status=409)
        now = time.monotonic()
        if now - self._notify_tested.get(dest, -1e12) < self.NOTIFY_TEST_GAP:
            return web.json_response({'error': 'Sent a moment ago. Try again in a few seconds.'}, status=429)
        self._notify_tested[dest] = now
        why = await self._notify_send(dest, 'test', 'Test from M3U Stream Manager',
                                      'If you can read this, notifications reach here.')
        if why:
            return web.json_response({'error': f"Could not send: {why}"}, status=502)
        return web.json_response({'ok': True})

    async def handle_notify_clear(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            body = None
        dest = body.get('dest') if isinstance(body, dict) else None
        if dest not in dict(NOTIFY_DESTS):
            return web.json_response({'error': 'Unknown destination'}, status=400)
        option = 'email_to' if dest == 'email' else f"{dest}_url"
        async with self._settings_lock:
            def check(parsed):
                if parsed.has_option('notify', option):
                    raise ValueError(f"[notify] {option} still present")
            if self.config.has_option('notify', option):
                try:
                    self._write_config(lambda text: ini_remove(text, 'notify', [option]), check)
                except (OSError, configparser.Error, ValueError) as e:
                    logger.error(f"Notification address not removed: {_err(e)}")
                    return web.json_response(
                        {'error': f'Could not save {os.path.basename(self.config_file)}: {_err(e)}'}, status=500)
                self.config.remove_option('notify', option)
            setattr(self, f'notify_{option}', '')
        who = (request.get('user') or {}).get('name') or 'the dashboard'
        logger.info(f"[NOTIFY] {dict(NOTIFY_DESTS)[dest]} removed by {who}")
        return web.json_response({'ok': True, 'settings': self._settings_payload()})

    @property
    def mail_ready(self) -> bool:
        return bool(self.mail_enabled and self.mail_smtp_host and (self.mail_from_address or self.mail_username))

    def _warn_mail_domain(self):
        """Mail sent From one domain through an account on another fails the
        receiver's sender checks (SPF, DKIM, DMARC) and usually lands in spam."""
        login, sender = self.mail_username, self.mail_from_address
        if not (login and sender and '@' in login and '@' in sender):
            return
        a, b = login.rpartition('@')[2].lower(), sender.rpartition('@')[2].lower()
        if a == b or getattr(self, '_mail_domain_warned', None) == (a, b):
            return
        self._mail_domain_warned = (a, b)
        logger.warning(f"[EMAIL] the From address is on {b} but mail is sent through an account on {a}: "
                       f"receiving servers may put it in spam. Use an address on {a} as From, or "
                       f"leave From empty to use the sign-in address.")

    def _send_mail_sync(self, to: str, subject: str, body: str):
        sender = self.mail_from_address or self.mail_username
        msg = EmailMessage()
        msg['Subject'] = subject
        msg['From'] = formataddr(('M3U Stream Manager', sender))
        msg['To'] = to
        msg['Date'] = formatdate(localtime=True)
        msg['Message-ID'] = make_msgid(domain=sender.partition('@')[2] or None)
        # An automatic message (RFC 3834): out-of-office replies stay away.
        msg['Auto-Submitted'] = 'auto-generated'
        footer = '\n\n-- \nM3U Stream Manager' + (f"\n{self.sec_public_url}" if self.sec_public_url else '')
        # Text plus an HTML version of the same words. Mail that is text and
        # HTML together reads better and is trusted more than bare text.
        msg.set_content(body + footer)
        msg.add_alternative(mail_html(subject, body, self.sec_public_url or ''), subtype='html')
        ctx = ssl.create_default_context()
        if self.mail_security == 'ssl':
            server = smtplib.SMTP_SSL(self.mail_smtp_host, self.mail_smtp_port, timeout=20, context=ctx)
        else:
            server = smtplib.SMTP(self.mail_smtp_host, self.mail_smtp_port, timeout=20)
        with server:
            if self.mail_security != 'ssl':
                server.ehlo()
                server.starttls(context=ctx)
                server.ehlo()
            if self.mail_username:
                server.login(self.mail_username, self.mail_password)
            server.send_message(msg)

    @staticmethod
    def _mail_error(e: Exception) -> str:
        if isinstance(e, smtplib.SMTPAuthenticationError):
            text = (e.smtp_error or b'').decode('utf-8', 'replace').splitlines()[0][:120] if e.smtp_error else ''
            return (f"the email server refused the username or app password ({e.smtp_code}"
                    + (f" {text}" if text else '') + ')')
        if isinstance(e, smtplib.SMTPRecipientsRefused):
            return 'the email server would not send to that address'
        if isinstance(e, ssl.SSLError):
            return f"the secure connection failed ({_err(e)}); check the port and Encryption"
        if isinstance(e, (TimeoutError, OSError)) and not isinstance(e, smtplib.SMTPException):
            return f"could not reach the email server ({_err(e)})"
        return _err(e)

    async def send_mail(self, to: str, subject: str, body: str) -> Optional[str]:
        """Send one email. Returns None when sent, otherwise why not (never the password)."""
        if not self.mail_ready:
            return 'email is not set up'
        self._warn_mail_domain()
        try:
            await asyncio.get_running_loop().run_in_executor(None, self._send_mail_sync, to, subject, body)
        except Exception as e:
            why = self._mail_error(e)
            logger.warning(f"[EMAIL] could not send '{subject}' to {mask_email(to)}: {why}")
            return why
        logger.info(f"[EMAIL] sent '{subject}' to {mask_email(to)}")
        return None

    def _mail_later(self, to: str, subject: str, body: str):
        """Send without waiting, so how long sending takes tells a visitor nothing."""
        if not self.mail_ready or not to:
            return
        t = asyncio.ensure_future(self.send_mail(to, subject, body))
        self._mail_tasks.add(t)
        t.add_done_callback(self._mail_tasks.discard)

    def _notify(self, user: dict, subject: str, what: str, address: Optional[str] = None):
        """A security notice to the account's confirmed address (or a given old one)."""
        to = address or (user.get('email') if user.get('email_verified') else '')
        if to:
            self._mail_later(to, subject, f"Hello {user['name']},\n\n{what}\n\nIf this wasn't you or someone you "
                                          f"trust, ask an admin to check your account straight away.")

    @property
    def _users_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if getattr(self, '_users_lock_loop', None) is not loop:
            self._users_lock_obj, self._users_lock_loop = asyncio.Lock(), loop
        return self._users_lock_obj

    @property
    def login_required(self) -> bool:
        return bool(self.sec_login or self.sec_public_mode)

    @property
    def stream_key_required(self) -> bool:
        return bool(self.sec_stream_key or self.sec_public_mode)

    def _security_announce(self):
        if self.login_required:
            logger.info(f"[AUTH] Dashboard sign-in: required ({len(self.auth.users)} "
                        f"user{'s' if len(self.auth.users) != 1 else ''})"
                        + ({1: ", two-step codes required for everyone",
                            2: ", two-step codes required for admins"}.get(self.sec_require_2fa, '')))
            self._ensure_setup_code()
        else:
            logger.warning("[AUTH] Dashboard sign-in is OFF: anyone who can reach this port can change settings")
        logger.info("[AUTH] Media server key: " + ("required on /playlist.m3u and /stream/" if self.stream_key_required
                                                    else "not required (local network use)"))
        if self.sec_public_mode:
            logger.info("[AUTH] Public-facing mode: ON" + (f", reached at {self.sec_public_url}" if self.sec_public_url else
                                                           " - set the public URL in Settings"))
            if not self._trusted_nets:
                logger.warning("[AUTH] Public-facing mode is on but no reverse proxy address is listed in Settings "
                               "(Reverse proxy addresses). Until it is, every visitor looks like the proxy: one "
                               "person's wrong passwords lock out everyone, and the log can't show real addresses.")
            if self.sec_public_url.startswith('http://'):
                logger.warning("[AUTH] The public URL is plain http: passwords and the media server key "
                               "would cross the internet unencrypted. Put HTTPS in front of it.")

    def _ensure_setup_code(self) -> Optional[str]:
        """While nobody can sign in, a one-time code in the data folder unlocks first-time setup."""
        if self.auth.broken:
            return None
        if self.auth.users:
            self._remove_setup_code()
            return None
        try:
            with open(self.SETUP_FILE, encoding='utf-8') as f:
                code = f.read().strip()
            if code:
                return code
        except FileNotFoundError:
            pass
        raw = ''.join(secrets.choice(_RECOVERY_ALPHABET) for _ in range(12))
        code = f"{raw[:4]}-{raw[4:8]}-{raw[8:]}"
        fd = os.open(self.SETUP_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(code + '\n')
        logger.warning(f"[AUTH] No dashboard users yet. Open the dashboard and enter the setup code from "
                       f"{self.SETUP_FILE} in the app's data folder (on Unraid: appdata/m3u-stream-manager)")
        return code

    def _remove_setup_code(self):
        try:
            os.remove(self.SETUP_FILE)
        except FileNotFoundError:
            pass

    def _apply_security_setting(self, option: str, value):
        if option == 'require_2fa':
            value = int(value) if str(value) in ('0', '1', '2') else 0
        setattr(self, f'sec_{option}', value)
        if option == 'trusted_proxies':
            self._trusted_nets = parse_cidrs(value)
        if option == 'frame_from':
            self._frame_origins = parse_frame_origins(value)
        if option in ('login', 'public_mode') and self.login_required:
            self._ensure_setup_code()

    # ---- who is asking -----------------------------------------------
    def _peer_trusted(self, request: web.Request) -> bool:
        peer = self.get_client_ip(request)
        try:
            ip = ipaddress.ip_address(peer)
        except ValueError:
            return False
        return any(ip in n for n in self._trusted_nets)

    def _client_ip(self, request: web.Request) -> str:
        """The real client: behind a trusted reverse proxy, the last address it added."""
        peer = self.get_client_ip(request)
        if not self._peer_trusted(request):
            return peer
        # Some proxies add a header line of their own after the visitor's: read them all.
        lines = (request.headers.getall('X-Forwarded-For', []) if hasattr(request.headers, 'getall')
                 else [request.headers.get('X-Forwarded-For', '')])
        hops = [h.strip() for h in ','.join(lines).split(',') if h.strip()]
        for hop in reversed(hops):
            try:
                # Without a zone (fe80::1%...): that part is free text.
                ip = ipaddress.ip_address(_strip_port(hop).split('%')[0])
            except ValueError:
                break
            if not any(ip in n for n in self._trusted_nets):
                return str(ip)
        return peer

    def _via_https_public_url(self, request: web.Request) -> bool:
        """Behind a reverse proxy that isn't listed as trusted, X-Forwarded-Proto is
        ignored; a request for the https public URL's own host is still https."""
        url = self.sec_public_url or ''
        if not (self.sec_public_mode and url.lower().startswith('https://')):
            return False
        want = url.split('://', 1)[1].split('/', 1)[0].lower()
        return bool(want) and request.host.lower() == want

    def _is_https(self, request: web.Request) -> bool:
        if request.secure:
            return True
        return (self._peer_trusted(request) and
                request.headers.get('X-Forwarded-Proto', '').split(',')[0].strip().lower() == 'https')

    def _public_base(self, request: web.Request) -> Optional[str]:
        """The public URL, when this request came in through it."""
        if not self.sec_public_url:
            return None
        host = request.host or ''
        if self._peer_trusted(request) and request.headers.get('X-Forwarded-Host'):
            host = request.headers['X-Forwarded-Host'].split(',')[0].strip()
        pu = urllib.parse.urlsplit(self.sec_public_url)
        if host.lower() in {pu.netloc.lower(), (pu.hostname or '').lower()}:
            return self.sec_public_url
        return None

    def _session(self, request: web.Request) -> Tuple[Optional[str], Optional[dict], Optional[dict]]:
        token = request.cookies.get(SESSION_COOKIE)
        if not token:
            return None, None, None
        h = AuthStore.token_hash(token)
        s = self.auth.data['sessions'].get(h)
        now = time.time()
        if not s or s.get('expires', 0) <= now:
            return None, None, None
        u = self.auth.user(s.get('user'))
        if not u or not u.get('enabled'):
            return None, None, None
        if now - s.get('seen', 0) > 600:     # keep "last seen" roughly current without a write per request
            s['seen'] = now
            self.auth.save()
        return h, u, s

    def _two_step_required(self, user: dict) -> bool:
        """Required for this person for good (not the one-off 'set it up again')."""
        level = self.sec_require_2fa
        return bool(level == 1 or (level == 2 and user.get('role') == 'admin') or user.get('require_two_step'))

    def _two_step_reason(self, user: dict) -> str:
        if self.sec_require_2fa == 1:
            return 'Two-step sign-in is required for everyone here'
        if self.sec_require_2fa == 2 and user.get('role') == 'admin':
            return 'Two-step sign-in is required for admins here'
        return 'An admin requires two-step sign-in for your account'

    def _needs_enroll(self, user: dict) -> bool:
        return bool((self._two_step_required(user) or user.get('must_enroll')) and not user.get('totp'))

    # ---- the guard ---------------------------------------------------
    def _route_kind(self, path: str) -> str:
        if path in self.OPEN_PATHS:
            return 'open'
        if path in self.MEDIA_EXACT or path.startswith(self.MEDIA_PREFIXES):
            return 'media'
        if path.startswith(self.SIGNED_PREFIXES):
            return 'signed'
        return 'session'

    BODY_WAIT_SECONDS = 15

    def _auth_middleware(self):
        @web.middleware
        async def guard(request: web.Request, handler):
            path, method = request.path, request.method
            if method == 'POST':
                refused = self._reject_cross_site(request)
                if refused:
                    return refused
            kind = self._route_kind(path)
            if method == 'POST' and (path == '/api/auth/setup' or path.startswith('/api/users/')):
                # One account change at a time, so the checks made before the
                # (slow) password check still hold when the change is made. The
                # body is read first: a sender that stalls must not hold the lock.
                try:
                    await asyncio.wait_for(request.read(), self.BODY_WAIT_SECONDS)
                except asyncio.TimeoutError:
                    return web.json_response({'error': 'The request took too long to arrive'}, status=408)
                async with self._users_lock:
                    return await self._guarded(request, handler, path, method, kind)
            return await self._guarded(request, handler, path, method, kind)
        return guard

    async def _guarded(self, request, handler, path, method, kind):
        if True:
            if kind in ('open', 'signed'):
                return await handler(request)
            if kind == 'media':
                if self.stream_key_required and not self._stream_key_ok(request):
                    self._warn_bad_key(request)
                    return web.Response(status=401, text='Media server key missing or wrong\n')
                return await handler(request)
            if not self.login_required:
                request['user'] = None
                if path.startswith(('/api/auth/', '/api/users')):
                    return web.json_response({'error': 'Sign-in is turned off in Settings'}, status=409)
                return await handler(request)
            self.auth.maybe_reload()
            _, user, _ = self._session(request)
            if not user:
                return web.json_response({'error': 'Sign in first', 'signin': True}, status=401)
            request['user'] = user
            if user.get('onboarding'):
                if path not in self.ONBOARD_ONLY:
                    return web.json_response({'error': 'Finish setting up your account first', 'onboard': True},
                                             status=403)
            elif self._needs_enroll(user) and path not in self.ENROLL_ONLY:
                return web.json_response({'error': 'Set up two-step sign-in first', 'enroll': True}, status=403)
            if user.get('role') != 'admin' and path not in self.SELF_SERVICE \
                    and (method, path) not in self.VIEWER_ALLOWED:
                return web.json_response({'error': 'Only an admin can do that'}, status=403)
            return await handler(request)

    # The dashboard's own scripts are allowed by hash (see handle_dashboard); this
    # default, with no inline script allowed, is what any other page at / gets.
    DASHBOARD_CSP = ("default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
                     "img-src 'self' data:; font-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; "
                     "form-action 'self'; frame-ancestors 'none'")

    def _frame_csp(self, csp: str) -> str:
        """Name the pages from Show inside other pages, if any, in place of frame-ancestors 'none'."""
        origins = getattr(self, '_frame_origins', None)
        if not origins:
            return csp
        return csp.replace("frame-ancestors 'none'", "frame-ancestors 'self' " + ' '.join(origins))

    async def _security_headers(self, request: web.Request, response: web.StreamResponse):
        h = response.headers
        h.setdefault('X-Content-Type-Options', 'nosniff')
        h.setdefault('Referrer-Policy', 'no-referrer')
        if request.path == '/':
            h.setdefault('Content-Security-Policy', self._frame_csp(self.DASHBOARD_CSP))
            if not getattr(self, '_frame_origins', None):
                h.setdefault('X-Frame-Options', 'DENY')
        if request.path == '/' or request.path in ('/status', '/playlist.m3u', '/logs') \
                or request.path.startswith('/api/'):
            h.setdefault('Cache-Control', 'no-store')

    def _stream_key_ok(self, request: web.Request) -> bool:
        given = request.query.get('key', '')
        return bool(given) and hmac.compare_digest(given.encode(), self.auth.stream_key().encode())

    def _warn_bad_key(self, request: web.Request):
        ip = self._client_ip(request)
        now = time.time()
        if now - self._key_warned.get(ip, 0) > 300:
            if len(self._key_warned) > 1000:
                # Scanners in public mode: keep only the last five minutes.
                self._key_warned = {k: t for k, t in self._key_warned.items() if now - t <= 300}
            self._key_warned[ip] = now
            had = 'a wrong' if request.query.get('key') else 'no'
            logger.warning(f"[AUTH] refused a playlist request from {ip} with {had} media server key "
                           f"(the tuner URL needs ?key=..., see Settings, Your account)")

    def _key_suffix(self) -> str:
        return f"?key={self.auth.stream_key()}" if self.stream_key_required else ''

    # ---- responses ---------------------------------------------------
    def _set_session_cookie(self, request, resp: web.Response, token: str, remember: bool):
        resp.set_cookie(SESSION_COOKIE, token, path='/', httponly=True, samesite='Lax',
                        secure=self._is_https(request) or self._via_https_public_url(request),
                        max_age=SESSION_LONG_DAYS * 86400 if remember else None)

    def _user_view(self, u: dict) -> dict:
        return {'name': u['name'], 'role': u['role'], 'enabled': bool(u.get('enabled')),
                'require_two_step': bool(u.get('require_two_step')),
                'two_step_required': self._two_step_required(u),
                'two_step': bool(u.get('totp')), 'recovery_left': len(u.get('recovery') or []),
                'created': u.get('created'), 'last_login': u.get('last_login'),
                'onboarding': bool(u.get('onboarding')), 'pw_temp': bool(u.get('pw_temp')),
                'must_enroll': bool(u.get('must_enroll')), 'email': u.get('email') or '',
                'email_verified': bool(u.get('email_verified')), 'email_pending': bool(u.get('email_code')),
                'theme': theme_of(u)}

    async def _json_body(self, request) -> dict:
        try:
            body = await request.json()
        except Exception:
            return {}
        return body if isinstance(body, dict) else {}

    async def _check_password(self, password, stored) -> bool:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, verify_password, str(password or ''), stored or _DUMMY_HASH)

    async def _hash(self, password: str) -> str:
        return await asyncio.get_running_loop().run_in_executor(None, hash_password, password)

    # ---- open routes -------------------------------------------------
    async def handle_health(self, request: web.Request) -> web.Response:
        return web.json_response({'ok': True})

    CHANGELOG_MAX = 300_000

    async def handle_changelog(self, request: web.Request) -> web.Response:
        """The update history that shipped with this build (CHANGELOG.md beside
        the app: /app/CHANGELOG.md in the image)."""
        here = os.path.dirname(os.path.abspath(__file__))
        for path in (os.path.join(here, 'CHANGELOG.md'), 'CHANGELOG.md'):
            try:
                with open(path, encoding='utf-8') as f:
                    text = f.read(self.CHANGELOG_MAX)
                break
            except OSError:
                continue
        else:
            return web.json_response({'version': APP_VERSION, 'text': '',
                                      'error': 'This build has no CHANGELOG.md'}, status=404)
        return web.json_response({'version': APP_VERSION, 'text': text})

    async def handle_auth_state(self, request: web.Request) -> web.Response:
        self.auth.maybe_reload()
        state = {'login_required': self.login_required, 'setup_needed': self.login_required and not self.auth.users and not self.auth.broken,
                 'signed_in': False, 'user': None, 'enroll': False, 'require_2fa': self.sec_require_2fa == 1,
                 'two_step_policy': self.sec_require_2fa,
                 'public_mode': bool(self.sec_public_mode), 'host_reset': bool(self.sec_host_reset),
                 'email': self.mail_ready}
        if self.login_required:
            _, user, s = self._session(request)
            if user:
                state.update(signed_in=True, user=self._user_view(user), enroll=self._needs_enroll(user),
                             onboard=bool(user.get('onboarding')), stream_key=bool(self.stream_key_required))
        if state['signed_in'] or not self.login_required:
            state['version'] = APP_VERSION      # not shown to visitors who haven't signed in
        return web.json_response(state, headers={'Cache-Control': 'no-store'})

    def _auth_broken(self) -> Optional[web.Response]:
        if not self.auth.broken:
            return None
        return web.json_response({'error': f"The accounts file ({self.AUTH_FILE}) can't be read, so nobody can sign in. "
                                           f"The app's log says what to do."}, status=503)

    async def handle_auth_setup(self, request: web.Request) -> web.Response:
        self.auth.maybe_reload()
        if self.auth.broken:
            return self._auth_broken()
        if self.auth.users:
            return web.json_response({'error': 'Setup is already done. Sign in instead.'}, status=409)
        ip = self._client_ip(request)
        # Per address only: the code is 12 random characters, and a shared key
        # would let anyone on the network keep a new install's setup locked.
        wait = self.login_throttle.wait(f'ip:{ip}')
        if wait:
            return web.json_response({'error': f'Too many tries. Wait {int(wait // 60) + 1} min.'}, status=429)
        body = await self._json_body(request)
        expected = self._ensure_setup_code() or ''
        given = _recovery_norm(body.get('code'))
        if not given or not hmac.compare_digest(given.encode(), _recovery_norm(expected).encode()):
            self.login_throttle.fail(f'ip:{ip}')
            logger.warning(f"[AUTH] wrong setup code from {ip}")
            return web.json_response({'error': 'That setup code is not right', 'field': 'code'}, status=403)
        name, password = str(body.get('name') or '').strip(), body.get('password')
        if not USERNAME_RE.match(name):
            return web.json_response({'error': 'Names are 3 to 32 letters, digits, dots, dashes or underscores',
                                      'field': 'name'}, status=400)
        problem = password_problem(password)
        if problem:
            return web.json_response({'error': problem, 'field': 'password'}, status=400)
        user = self.auth.add_user(name, await self._hash(password), 'admin')
        user['last_login'] = time.time()
        token, _ = self.auth.new_session(user, bool(body.get('remember')))
        self.auth.save()
        self._remove_setup_code()
        logger.info(f"[AUTH] first admin '{name}' created from {ip}; setup code used up")
        resp = web.json_response({'ok': True, 'user': self._user_view(user), 'onboard': True})
        self._set_session_cookie(request, resp, token, bool(body.get('remember')))
        return resp

    # ---- email association ---------------------------------------------
    EMAIL_CODE_HOURS = 24

    def _email_problem(self, addr: str, for_user: Optional[dict] = None) -> Optional[str]:
        if not valid_email(addr):
            return 'That is not an email address'
        other = self.auth.user_by_email(addr, verified_only=False)
        if other and other is not for_user:
            return 'Another account already uses that address'
        if not self.mail_ready:
            return 'Set up email in Settings first, so the address can be confirmed'
        return None

    async def _start_email_confirm(self, u: dict, by: str) -> Optional[str]:
        """Email a code that proves the person can read this address. Returns a send error, if any."""
        raw = ''.join(secrets.choice(_RECOVERY_ALPHABET) for _ in range(8))
        code = f"{raw[:4]}-{raw[4:]}"
        u['email_code'] = {'hash': hashlib.sha256(_recovery_norm(code).encode()).hexdigest(),
                           'expires': time.time() + self.EMAIL_CODE_HOURS * 3600, 'tries': 0}
        self.auth.save()
        return await self.send_mail(u['email'], 'Confirm your email for M3U Stream Manager',
            f"Hello {u['name']},\n\n" + (by if by.endswith('.') else f"{by} linked this email address to the "
            f"account '{u['name']}' on M3U Stream Manager.") + "\n\nTo confirm it, sign in and enter this code when asked, or under Your account, Email:\n\n"
            f"    {code}\n\nIt works for {self.EMAIL_CODE_HOURS} hours. Once it is confirmed you can sign in with this "
            f"address, and password reset codes and notices about your sign-in come here.\n\nIf you don't know "
            f"what this is, ignore it: nothing changes unless the code is entered.")

    def _set_email(self, u: dict, addr: str, by: dict):
        old = u.get('email') if u.get('email_verified') else ''
        u.update(email=addr, email_verified=False)
        u.pop('email_code', None)
        u.pop('reset_mail', None)
        if old and old.lower() != (addr or '').lower():
            self._notify(u, 'The email address on your account changed',
                         f"{by['name']} " + (f"replaced this address on the account '{u['name']}' with another one."
                                             if addr else f"removed this address from the account '{u['name']}'.")
                         + " Sign-in and reset emails no longer come here.", address=old)

    async def handle_email_confirm(self, request: web.Request) -> web.Response:
        user = request['user']
        body = await self._json_body(request)
        r = user.get('email_code') or {}
        given = hashlib.sha256(_recovery_norm(body.get('code')).encode()).hexdigest()
        if not r or time.time() >= r.get('expires', 0) or r.get('tries', 0) >= 5:
            user.pop('email_code', None)
            self.auth.save()
            return web.json_response({'error': 'That code has expired. Send a new one.', 'field': 'code',
                                      'expired': True}, status=409)
        if not hmac.compare_digest(given, r.get('hash', '')):
            r['tries'] = r.get('tries', 0) + 1
            self.auth.save()
            return web.json_response({'error': 'That code is not right', 'field': 'code'}, status=400)
        user.pop('email_code', None)
        user['email_verified'] = True
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' confirmed their email address {mask_email(user['email'])}")
        return web.json_response({'ok': True, 'user': self._user_view(user)})

    async def handle_email_resend(self, request: web.Request) -> web.Response:
        user = request['user']
        if not user.get('email') or user.get('email_verified'):
            return web.json_response({'error': 'There is no address waiting to be confirmed'}, status=409)
        if not self.mail_ready:
            return web.json_response({'error': 'Email is turned off. Ask an admin.'}, status=409)
        key = f"mail:{user['name'].lower()}"
        wait = self.reset_throttle.wait(key)
        if wait:
            return web.json_response({'error': f'Wait {int(wait // 60) + 1} min before asking again.'}, status=429)
        self.reset_throttle.fail(key)
        why = await self._start_email_confirm(user, f"Here is a new code to confirm this address for '{user['name']}' on M3U Stream Manager.")
        if why:
            return web.json_response({'error': f'Could not send it: {why}'}, status=502)
        return web.json_response({'ok': True})

    async def handle_email_unlink(self, request: web.Request) -> web.Response:
        user = request['user']
        body = await self._json_body(request)
        refused = await self._confirm_password(request, body)
        if refused:
            return refused
        if not user.get('email'):
            return web.json_response({'ok': True, 'user': self._user_view(user)})
        old = user['email']
        self._set_email(user, '', user)
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' removed their email address {mask_email(old)}")
        return web.json_response({'ok': True, 'user': self._user_view(user)})

    async def handle_email_test(self, request: web.Request) -> web.Response:
        body = await self._json_body(request)
        to = str(body.get('to') or '').strip()
        if not valid_email(to):
            return web.json_response({'error': 'Enter the address to send it to', 'field': 'to'}, status=400)
        if not self.mail_ready:
            return web.json_response({'error': 'Turn on Use email and fill in the server details in Settings first'},
                                     status=409)
        why = await self.send_mail(to, 'Test email from M3U Stream Manager',
                                   f"This is a test from {(request.get('user') or {}).get('name') or 'the dashboard'}. If you can read it, email "
                                   f"works: sign-in emails and reset codes will reach people.")
        if why:
            return web.json_response({'error': f'Not sent: {why}'}, status=502)
        return web.json_response({'ok': True})

    # ---- forgotten password: a one-time code only the server's owner can read
    def _write_reset_file(self, name: str, code: str, until: float):
        text = (f"Password reset code for '{name}': {code}\n"
                f"Type it on the sign-in page before {datetime.fromtimestamp(until).strftime('%H:%M')}. It works once.\n"
                f"If you did not ask for it, ignore it: it stops working by itself.\n")
        tmp = self.RESET_FILE + '.tmp'
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            f.write(text)
        os.replace(tmp, self.RESET_FILE)

    def _remove_reset_file(self):
        try:
            os.remove(self.RESET_FILE)
        except FileNotFoundError:
            pass

    def _drop_reset_codes(self, user: dict):
        """A code asked for earlier must not get past a new password or a closed account."""
        if user.pop('reset', None):
            self._remove_reset_file()
        user.pop('reset_mail', None)

    async def handle_forgot(self, request: web.Request) -> web.Response:
        if not self.login_required:
            return web.json_response({'error': 'Sign-in is turned off in Settings'}, status=409)
        if not self.sec_host_reset and not self.mail_ready:
            return web.json_response({'error': 'Resetting from the sign-in page is turned off here. Ask an admin to '
                                               'reset your password.'}, status=403)
        self.auth.maybe_reload()
        body = await self._json_body(request)
        name = str(body.get('name') or '').strip()[:254]
        if '@' in name:
            found = self.auth.user_by_email(name)
            name = found['name'] if found else name
        ip = self._client_ip(request)
        keys = (f'ip:{ip}', f'user:{name.lower()}')
        wait = self.reset_throttle.wait(*keys)
        if wait:
            return web.json_response({'error': f'Too many reset codes asked for. Wait {int(wait // 60) + 1} min.'},
                                     status=429)
        self.reset_throttle.fail(*keys)          # every request counts: 5 per 15 minutes
        user = self.auth.user(name)
        if user and user.get('enabled'):
            def new_code():
                raw = ''.join(secrets.choice(_RECOVERY_ALPHABET) for _ in range(12))
                code = f"{raw[:4]}-{raw[4:8]}-{raw[8:]}"
                return code, {'hash': hashlib.sha256(_recovery_norm(code).encode()).hexdigest(),
                              'expires': until, 'tries': 0}
            until = time.time() + self.RESET_MINUTES * 60
            if self.sec_host_reset:
                code, user['reset'] = new_code()
                self._write_reset_file(user['name'], code, until)
                logger.warning(f"[AUTH] password reset code for '{user['name']}' written to {self.RESET_FILE} in the "
                               f"data folder (asked for from {ip}); it works once, for {self.RESET_MINUTES} min")
            if self.mail_ready and user.get('email_verified'):
                mcode, user['reset_mail'] = new_code()
                self._mail_later(user['email'], 'Your M3U Stream Manager reset code',
                    f"Hello {user['name']},\n\nSomeone asked to reset the password for '{user['name']}' from "
                    f"{ip}. If it was you, type this code on the sign-in page within {self.RESET_MINUTES} minutes:"
                    f"\n\n    {mcode}\n\n" + ("Two-step sign-in stays on: you will also be asked for a code "
                                               "from your authenticator app, or a recovery code.\n\n"
                                               if user.get('totp') else '')
                    + "If it wasn't you, ignore this email. Your password stays the same.")
                logger.warning(f"[AUTH] password reset code for '{user['name']}' emailed to "
                               f"{mask_email(user['email'])} (asked for from {ip})")
            self.auth.save()
        elif user:
            logger.warning(f"[AUTH] reset code asked for '{user['name']}' from {ip}, but the account is turned off")
        # Same answer whether or not the name exists, or has an email address.
        return web.json_response({'ok': True, 'file': self.RESET_FILE if self.sec_host_reset else None,
                                  'email': self.mail_ready, 'minutes': self.RESET_MINUTES})

    async def handle_forgot_confirm(self, request: web.Request) -> web.Response:
        if not self.login_required or not (self.sec_host_reset or self.mail_ready):
            return web.json_response({'error': 'Resetting from the sign-in page is turned off here'}, status=403)
        self.auth.maybe_reload()
        body = await self._json_body(request)
        name = str(body.get('name') or '').strip()[:254]
        if '@' in name:
            found = self.auth.user_by_email(name)
            name = found['name'] if found else name
        ip = self._client_ip(request)
        keys = (f'user:{name.lower()}', f'ip:{ip}')
        wait = self.login_throttle.wait(*keys)
        if wait:
            return web.json_response({'error': f'Too many tries. Try again in {int(wait // 60) + 1} min.'}, status=429)
        user = self.auth.user(name)
        given = hashlib.sha256(_recovery_norm(body.get('code')).encode()).hexdigest()
        now = time.time()
        channels = []
        if user and user.get('enabled'):
            if self.sec_host_reset and user.get('reset'):
                channels.append(('reset', 'server'))
            if self.mail_ready and user.get('email_verified') and user.get('reset_mail'):
                channels.append(('reset_mail', 'email'))
        via = None
        for field_name, label in channels:
            r = user[field_name]
            if now < r.get('expires', 0) and r.get('tries', 0) < 5 and hmac.compare_digest(given, r.get('hash', '')):
                via = (field_name, label)
                break
        if not via:
            for field_name, _ in channels:
                r = user[field_name]
                r['tries'] = r.get('tries', 0) + 1
                if r['tries'] >= 5 or now >= r.get('expires', 0):
                    user.pop(field_name, None)
                    if field_name == 'reset':
                        self._remove_reset_file()
            if channels:
                self.auth.save()
            self._login_failed(keys, ip, user, 'wrong password reset code')
            return web.json_response({'error': 'That code is not right, or it has expired. Ask for a new one.',
                                      'field': 'code'}, status=401)
        field_name, label = via
        had_two_step = bool(user.get('totp'))
        how = ''
        if label == 'email' and had_two_step:
            # An emailed code alone must not get past two-step sign-in.
            otp = str(body.get('otp') or '').strip()
            if not otp:
                return web.json_response({'need_code': True})
            step = totp_match(user['totp'], otp, user.get('totp_last', 0))
            if step is not None:
                user['totp_last'] = step
            else:
                h = hashlib.sha256(_recovery_norm(otp).encode()).hexdigest()
                if h in (user.get('recovery') or []):
                    user['recovery'].remove(h)
                    how = f" and a recovery code ({len(user['recovery'])} left)"
                else:
                    self._login_failed(keys, ip, user, 'wrong two-step code during a reset')
                    self.auth.save()
                    return web.json_response({'error': 'That two-step code is not right', 'need_code': True,
                                              'field': 'otp'}, status=401)
        user.pop('reset', None)
        user.pop('reset_mail', None)
        self._remove_reset_file()
        user.update(pw=await self._hash(secrets.token_urlsafe(24)), pw_temp=True, onboarding=True, last_login=now)
        if label == 'server':
            user.update(totp='', totp_pending='', totp_last=0, recovery=[],
                        must_enroll=bool(had_two_step or user.get('must_enroll')))
        self.auth.end_sessions(user['name'])
        token, made = self.auth.new_session(user, False)
        made['by_code'] = True          # nobody knows the password it replaces
        self.auth.save()
        self.login_throttle.clear(*keys)
        if label == 'server':
            logger.warning(f"[AUTH] '{user['name']}' reset their password with the code from the server, from {ip}; "
                           f"other sign-ins ended" + ("; two-step sign-in must be set up again" if had_two_step else ''))
        else:
            logger.warning(f"[AUTH] '{user['name']}' reset their password with the emailed code{how}, from {ip}; "
                           f"other sign-ins ended")
        self._notify(user, 'Your M3U Stream Manager password was reset',
                     f"The password for '{user['name']}' was reset from {ip} with a code "
                     + ('from the server' if label == 'server' else 'sent to this address')
                     + (", and two-step sign-in was reset with it" if label == 'server' and had_two_step else '') + '.')
        resp = web.json_response({'ok': True, 'user': self._user_view(user), 'onboard': True})
        self._set_session_cookie(request, resp, token, False)
        return resp

    async def handle_auth_login(self, request: web.Request) -> web.Response:
        self.auth.maybe_reload()
        if self.auth.broken:
            return self._auth_broken()
        body = await self._json_body(request)
        name = str(body.get('name') or '').strip()[:254]
        ip = self._client_ip(request)
        # A confirmed email address works as a second sign-in name.
        user = self.auth.user(name) or (self.auth.user_by_email(name) if '@' in name else None)
        keys = (f"user:{(user['name'] if user else name).lower()}", f'ip:{ip}')
        wait = self.login_throttle.wait(*keys)
        if wait:
            return web.json_response({'error': f'Too many failed sign-ins. Try again in {int(wait // 60) + 1} min.'},
                                     status=429)
        if not self.login_throttle.begin(*keys):
            return web.json_response({'error': 'Too many sign-in attempts at once. Wait a moment and try again.'},
                                     status=429)
        try:
            return await self._login_checked(request, body, user, keys, ip)
        finally:
            self.login_throttle.end(*keys)

    async def _login_checked(self, request, body, user, keys, ip) -> web.Response:
        checked = user['pw'] if user else None
        ok = await self._check_password(body.get('password'), checked)
        if ok and user:
            # The check takes a moment, and the password may have been changed
            # meanwhile: what was right then no longer signs anyone in.
            user = self.auth.user(user['name'])
            ok = bool(user) and user['pw'] == checked
        if not ok or not user:
            self._login_failed(keys, ip, user, 'wrong password' if user else None)
            return web.json_response({'error': 'Wrong name or password'}, status=401)
        if not user.get('enabled'):
            logger.warning(f"[AUTH] '{user['name']}' tried to sign in from {ip} but the account is turned off")
            return web.json_response({'error': 'This account is turned off. Ask an admin.'}, status=403)
        how = ''
        if user.get('totp'):
            code = str(body.get('code') or '').strip()
            if not code:
                return web.json_response({'need_code': True})
            step = totp_match(user['totp'], code, user.get('totp_last', 0))
            if step is not None:
                user['totp_last'] = step
                how = ' with a two-step code'
            else:
                h = hashlib.sha256(_recovery_norm(code).encode()).hexdigest()
                if h in (user.get('recovery') or []):
                    user['recovery'].remove(h)
                    how = f" with a recovery code ({len(user['recovery'])} left)"
                else:
                    self._login_failed(keys, ip, user, 'wrong two-step code')
                    self.auth.save()
                    return web.json_response({'error': 'That code is not right', 'need_code': True}, status=401)
        self.login_throttle.clear(*keys)
        user['last_login'] = time.time()
        remember = bool(body.get('remember'))
        token, _ = self.auth.new_session(user, remember)
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' signed in from {ip}{how}")
        resp = web.json_response({'ok': True, 'user': self._user_view(user), 'enroll': self._needs_enroll(user),
                                  'onboard': bool(user.get('onboarding'))})
        self._set_session_cookie(request, resp, token, remember)
        return resp

    def _login_failed(self, keys, ip, user, why):
        who = f"'{user['name']}'" if user else 'an unknown name'
        logger.warning(f"[AUTH] failed sign-in for {who} from {ip}" + (f" ({why})" if why else ''))
        for k in self.login_throttle.fail(*keys):
            what = f"the name '{user['name']}'" if k.startswith('user:') and user else \
                   ('an unknown name' if k.startswith('user:') else f'address {ip}')
            logger.warning(f"[AUTH] sign-in locked for {self.login_throttle.LOCK // 60} min for {what} "
                           f"after {self.login_throttle.LIMIT} failures")

    # ---- self-service ------------------------------------------------
    async def handle_auth_logout(self, request: web.Request) -> web.Response:
        h, user, _ = self._session(request)
        if h:
            self.auth.data['sessions'].pop(h, None)
            self.auth.save()
        resp = web.json_response({'ok': True})
        resp.del_cookie(SESSION_COOKIE, path='/')
        return resp

    async def _reconfirm(self, request, body, always: bool = False) -> Optional[web.Response]:
        """With "Ask again before admin changes" on: the acting admin's password,
        plus their two-step code when they use two-step. None means go ahead.
        always=True asks for the password even with the setting off (making
        someone an admin); the two-step code is still only asked with it on."""
        me = request.get('user')
        if not me or not (self.sec_confirm_admin or always):
            return None
        code_needed = bool(me.get('totp')) and bool(self.sec_confirm_admin)

        def ask(error, field, status=403):
            return web.json_response({'error': error, 'field': field, 'confirm_needed': True,
                                      'code_needed': code_needed}, status=status)

        pw = body.get('confirm')
        if not pw:
            return ask('Enter your password to make this change', 'confirm')
        ip = self._client_ip(request)
        keys = (f"user:{me['name'].lower()}", f'ip:{ip}')
        wait = self.login_throttle.wait(*keys)
        if wait:
            return ask(f'Too many wrong tries. Wait {int(wait // 60) + 1} min.', 'confirm', 429)
        if not self.login_throttle.begin(*keys):
            return ask('Too many tries at once', 'confirm', 429)
        try:
            if not await self._check_password(pw, me['pw']):
                self._login_failed(keys, ip, me, 'wrong password confirming an admin change')
                return ask('Your password is not right', 'confirm')
            if code_needed:
                code = str(body.get('confirm_code') or '').strip()
                if not code:
                    return ask('Enter your two-step code too', 'confirm_code')
                step = totp_match(me['totp'], code, me.get('totp_last', 0))
                if step is not None:
                    me['totp_last'] = step
                else:
                    h = hashlib.sha256(_recovery_norm(code).encode()).hexdigest()
                    if h not in (me.get('recovery') or []):
                        self._login_failed(keys, ip, me, 'wrong two-step code confirming an admin change')
                        return ask('That two-step code is not right', 'confirm_code')
                    me['recovery'].remove(h)
                    logger.info(f"[AUTH] '{me['name']}' used a recovery code to confirm an admin change "
                                f"({len(me['recovery'])} left)")
                self.auth.save()
        finally:
            self.login_throttle.end(*keys)
        self.login_throttle.clear(*keys)            # a right answer clears earlier typos, as sign-in does
        return None

    async def _confirm_password(self, request, body, clear: bool = True) -> Optional[web.Response]:
        """The current password, under the same lockout as signing in: a stolen
        session cookie must not be a way to guess it. clear=False when a two-step
        code is still to be checked: only both together clear the wrong tries."""
        user = request['user']
        ip = self._client_ip(request)
        keys = (f"user:{user['name'].lower()}", f'ip:{ip}')
        wait = self.login_throttle.wait(*keys)
        if wait:
            return web.json_response({'error': f'Too many wrong tries. Wait {int(wait // 60) + 1} min.',
                                      'field': 'password'}, status=429)
        if not self.login_throttle.begin(*keys):
            return web.json_response({'error': 'Too many tries at once', 'field': 'password'}, status=429)
        try:
            if not await self._check_password(body.get('password'), user['pw']):
                self._login_failed(keys, ip, user, 'wrong password while signed in')
                return web.json_response({'error': 'Your current password is not right', 'field': 'password'},
                                         status=403)
        finally:
            self.login_throttle.end(*keys)
        if clear:
            self.login_throttle.clear(*keys)    # as sign-in does
        return None

    async def handle_auth_password(self, request: web.Request) -> web.Response:
        body = await self._json_body(request)
        user = request['user']
        _, _, s = self._session(request)
        # Replacing a temporary password right after signing in with it needs
        # no retyping; any other change proves the current password.
        fresh_temp = user.get('pw_temp') and s and (s.get('by_code') or time.time() - s.get('created', 0) < 600)
        if not fresh_temp:
            refused = await self._confirm_password(request, body)
            if refused:
                return refused
        problem = password_problem(body.get('new_password'))
        if problem:
            return web.json_response({'error': problem, 'field': 'new_password'}, status=400)
        if user.get('pw_temp') and await self._check_password(body['new_password'], user['pw']):
            return web.json_response({'error': 'Pick a password of your own, not the temporary one',
                                      'field': 'new_password'}, status=400)
        was_temp = bool(user.get('pw_temp'))
        user['pw'] = await self._hash(body['new_password'])
        user['pw_temp'] = False
        self._drop_reset_codes(user)
        if not was_temp:
            self._notify(user, 'Your M3U Stream Manager password changed',
                         f"The password for '{user['name']}' was changed from {self._client_ip(request)}.")
        h, _, _ = self._session(request)
        ended = self.auth.end_sessions(user['name'], keep=h)
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' changed their password" + (f"; {ended} other sign-in{'s' if ended != 1 else ''} ended" if ended else ''))
        return web.json_response({'ok': True, 'ended': ended})

    async def handle_onboard_done(self, request: web.Request) -> web.Response:
        user = request['user']
        if not user.get('onboarding'):
            return web.json_response({'ok': True, 'user': self._user_view(user)})
        if user.get('pw_temp'):
            return web.json_response({'error': 'Choose your own password first', 'step': 'password'}, status=409)
        if self._needs_enroll(user):
            return web.json_response({'error': 'Two-step sign-in is required here', 'step': 'twostep'}, status=409)
        user['onboarding'] = False
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' finished account setup (two-step sign-in "
                    f"{'on' if user.get('totp') else 'skipped for now'})")
        return web.json_response({'ok': True, 'user': self._user_view(user)})

    async def handle_auth_theme(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            body = None
        mode = body.get('mode') if isinstance(body, dict) else None
        accent = body.get('accent') if isinstance(body, dict) else None
        if not isinstance(mode, str) or mode not in THEME_MODES \
                or not isinstance(accent, str) or accent not in THEME_ACCENTS:
            return web.json_response({'error': 'Pick a theme and an accent from the list'}, status=400)
        user = request['user']
        user['theme'] = {'mode': mode, 'accent': accent}
        self.auth.save()
        return web.json_response({'ok': True, 'theme': theme_of(user)})

    async def handle_auth_signout_others(self, request: web.Request) -> web.Response:
        h, user, _ = self._session(request)
        ended = self.auth.end_sessions(user['name'], keep=h)
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' signed out {ended} other sign-in{'s' if ended != 1 else ''}")
        return web.json_response({'ok': True, 'ended': ended})

    async def handle_2fa_start(self, request: web.Request) -> web.Response:
        user = request['user']
        body = await self._json_body(request)
        _, _, s = self._session(request)
        fresh = s and time.time() - s.get('created', 0) < 600
        if not fresh:
            refused = await self._confirm_password(request, body)
            if refused:
                return refused
        if user.get('totp'):
            return web.json_response({'error': 'Two-step sign-in is already on'}, status=409)
        user['totp_pending'] = new_totp_secret()
        self.auth.save()
        return web.json_response({'secret': user['totp_pending'], 'uri': totp_uri(user['totp_pending'], user['name'])},
                                 headers={'Cache-Control': 'no-store'})

    async def handle_2fa_confirm(self, request: web.Request) -> web.Response:
        user = request['user']
        body = await self._json_body(request)
        pending = user.get('totp_pending')
        if not pending:
            return web.json_response({'error': 'Start again: no setup in progress'}, status=409)
        step = totp_match(pending, body.get('code'))
        if step is None:
            return web.json_response({'error': 'That code is not right. Check the time on your phone.', 'field': 'code'},
                                     status=400)
        codes, hashes = new_recovery_codes()
        user.update(totp=pending, totp_pending='', totp_last=step, recovery=hashes, must_enroll=False)
        # Anywhere else signed in got there with the password alone.
        h, _, _ = self._session(request)
        ended = self.auth.end_sessions(user['name'], keep=h)
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' turned on two-step sign-in"
                    + (f"; {ended} other sign-in{'s' if ended != 1 else ''} ended" if ended else ''))
        return web.json_response({'ok': True, 'recovery_codes': codes, 'ended': ended}, headers={'Cache-Control': 'no-store'})

    async def _confirm_code(self, user, body) -> bool:
        step = totp_match(user.get('totp'), body.get('code'), user.get('totp_last', 0))
        if step is None:
            return False
        user['totp_last'] = step
        return True

    async def handle_2fa_disable(self, request: web.Request) -> web.Response:
        user = request['user']
        if self._two_step_required(user):
            return web.json_response({'error': self._two_step_reason(user)}, status=409)
        body = await self._json_body(request)
        refused = await self._confirm_password(request, body, clear=False)
        if refused:
            return refused
        ip = self._client_ip(request)
        keys = (f"user:{user['name'].lower()}", f'ip:{ip}')
        if not await self._confirm_code(user, body):
            self._login_failed(keys, ip, user, 'wrong two-step code turning two-step off')
            return web.json_response({'error': 'That code is not right', 'field': 'code'}, status=400)
        self.login_throttle.clear(*keys)
        user.update(totp='', totp_pending='', totp_last=0, recovery=[])
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' turned off two-step sign-in")
        self._notify(user, 'Two-step sign-in was turned off',
                     f"Two-step sign-in for '{user['name']}' was turned off from {self._client_ip(request)}.")
        return web.json_response({'ok': True})

    async def handle_2fa_recovery(self, request: web.Request) -> web.Response:
        user = request['user']
        body = await self._json_body(request)
        refused = await self._confirm_password(request, body)
        if refused:
            return refused
        if not user.get('totp'):
            return web.json_response({'error': 'Two-step sign-in is off'}, status=409)
        codes, hashes = new_recovery_codes()
        user['recovery'] = hashes
        self.auth.save()
        logger.info(f"[AUTH] '{user['name']}' made new recovery codes; the old ones no longer work")
        return web.json_response({'ok': True, 'recovery_codes': codes}, headers={'Cache-Control': 'no-store'})

    # ---- admin: users and the key ------------------------------------
    async def handle_users_get(self, request: web.Request) -> web.Response:
        self.auth.maybe_reload()
        users = []
        for u in self.auth.users:
            v = self._user_view(u)
            v['signed_in'] = self.auth.session_count(u['name'])
            users.append(v)
        return web.json_response({'users': users, 'me': request['user']['name']},
                                 headers={'Cache-Control': 'no-store'})

    def _would_orphan(self, target: dict, role=None, enabled=None, removing=False) -> bool:
        """True if the change leaves no enabled admin."""
        left = [u for u in self.auth.admins_enabled() if u is not target]
        if not removing and (role or target['role']) == 'admin' and \
                (target.get('enabled') if enabled is None else enabled):
            left.append(target)
        return not left

    async def handle_users_add(self, request: web.Request) -> web.Response:
        body = await self._json_body(request)
        name, role = str(body.get('name') or '').strip(), body.get('role') or 'viewer'
        if not USERNAME_RE.match(name):
            return web.json_response({'error': 'Names are 3 to 32 letters, digits, dots, dashes or underscores',
                                      'field': 'name'}, status=400)
        if self.auth.user(name):
            return web.json_response({'error': 'That name is taken', 'field': 'name'}, status=409)
        if role not in ROLES:
            return web.json_response({'error': 'Role must be admin or viewer'}, status=400)
        problem = password_problem(body.get('password'))
        if problem:
            return web.json_response({'error': problem, 'field': 'password'}, status=400)
        addr = str(body.get('email') or '').strip()
        if addr:
            problem = self._email_problem(addr)
            if problem:
                return web.json_response({'error': problem, 'field': 'email'}, status=400)
        if role == 'admin':
            # A new admin can change everything: the acting admin's password, always.
            refused = await self._reconfirm(request, body, always=True)
            if refused:
                return refused
        u = self.auth.add_user(name, await self._hash(body['password']), role)
        u['pw_temp'] = True          # they choose their own at first sign-in
        self.auth.save()
        logger.info(f"[AUTH] '{request['user']['name']}' added {role} '{name}'"
                    + (f" with the email address {mask_email(addr)}" if addr else ''))
        extra = {}
        if addr:
            u['email'] = addr
            why = await self._start_email_confirm(u, request['user']['name'])
            if why:
                extra['mail_error'] = why
        return web.json_response({'ok': True, 'user': self._user_view(u), **extra})

    async def handle_users_update(self, request: web.Request) -> web.Response:
        body = await self._json_body(request)
        me = request['user']
        u = self.auth.user(body.get('name'))
        if not u:
            return web.json_response({'error': 'No such user'}, status=404)
        role, enabled = body.get('role'), body.get('enabled')
        require2 = body.get('require_two_step')
        if require2 is not None and not isinstance(require2, bool):
            return web.json_response({'error': 'require_two_step must be true or false'}, status=400)
        if role is not None and role not in ROLES:
            return web.json_response({'error': 'Role must be admin or viewer'}, status=400)
        if enabled is not None and not isinstance(enabled, bool):
            return web.json_response({'error': 'enabled must be true or false'}, status=400)
        if self._would_orphan(u, role=role, enabled=enabled):
            return web.json_response({'error': 'There must always be at least one admin who can sign in'}, status=409)
        is_me = u is me
        if body.get('force_enroll') and is_me:
            return web.json_response({'error': 'Change your own two-step sign-in under Your account'}, status=400)
        reconfirmed = False
        if (role is not None and role != u['role']) or \
                (enabled is not None and enabled != bool(u.get('enabled'))) or \
                (require2 is not None and require2 != bool(u.get('require_two_step'))):
            # Making someone an admin needs the acting admin's password, always.
            promote = role == 'admin' and u['role'] != 'admin'
            refused = await self._reconfirm(request, body, always=promote)
            if refused:
                return refused
            reconfirmed = bool(self.sec_confirm_admin) or promote
        # Anything that touches someone's way in needs the acting admin's own password again.
        if not reconfirmed and (any(body.get(k) not in (None, False)
                                    for k in ('password', 'temp_password', 'reset_two_step', 'force_enroll'))
                                or 'email' in body):
            ip = self._client_ip(request)
            keys = (f"user:{me['name'].lower()}", f'ip:{ip}')
            # A blank box is a missing answer, not a wrong one: no strike.
            if not body.get('confirm'):
                return web.json_response({'error': 'Enter your password', 'field': 'confirm'}, status=403)
            wait = self.login_throttle.wait(*keys)
            if wait:
                return web.json_response({'error': f'Too many wrong tries. Wait {int(wait // 60) + 1} min.',
                                          'field': 'confirm'}, status=429)
            # Reserve the try first, so parallel guesses can't outrun the limit.
            if not self.login_throttle.begin(*keys):
                return web.json_response({'error': 'Too many tries at once', 'field': 'confirm'}, status=429)
            try:
                right = await self._check_password(body.get('confirm'), me['pw'])
                if not right:
                    self._login_failed(keys, ip, me, 'wrong password while changing another account')
            finally:
                self.login_throttle.end(*keys)
            if not right:
                return web.json_response({'error': 'Your password is not right', 'field': 'confirm'}, status=403)
            self.login_throttle.clear(*keys)        # as sign-in does
        new_email = None
        if 'email' in body:
            addr = str(body.get('email') or '').strip()
            if addr.lower() != (u.get('email') or '').lower() or (addr and not u.get('email_verified')):
                problem = self._email_problem(addr, for_user=u) if addr else None
                if problem:
                    return web.json_response({'error': problem, 'field': 'email'}, status=400)
                new_email = addr
        notes, extra = [], {}
        if body.get('temp_password'):
            temp = '-'.join(''.join(secrets.choice(_RECOVERY_ALPHABET) for _ in range(4)) for _ in range(4))
            u['pw'] = await self._hash(temp)
            if not is_me:
                u.update(pw_temp=True, onboarding=True)
            self.auth.end_sessions(u['name'])
            notes.append('made a temporary password' + ('' if is_me else ' (they choose their own at next sign-in)'))
            extra['temp_password'] = temp
        elif body.get('password') is not None:
            problem = password_problem(body.get('password'))
            if problem:
                return web.json_response({'error': problem, 'field': 'password'}, status=400)
            u['pw'] = await self._hash(body['password'])
            if u is not me:
                u.update(pw_temp=True, onboarding=True)
            self.auth.end_sessions(u['name'])
            notes.append('set a new password' + (' (they choose their own at next sign-in)' if u is not me else ''))
        if role is not None and role != u['role']:
            u['role'] = role
            notes.append(f'made them {role}')
        if enabled is not None and enabled != bool(u.get('enabled')):
            u['enabled'] = enabled
            if not enabled:
                self.auth.end_sessions(u['name'])
            notes.append('turned the account ' + ('on' if enabled else 'off'))
        if require2 is not None and require2 != bool(u.get('require_two_step')):
            u['require_two_step'] = require2
            notes.append(('now requires two-step sign-in' + ('' if u.get('totp') else ' (set up at next sign-in)'))
                         if require2 else 'no longer requires two-step sign-in')
        if new_email is not None:
            self._set_email(u, new_email, me)
            if new_email:
                notes.append(f'linked the email address {mask_email(new_email)} (waiting for them to confirm it)')
                why = await self._start_email_confirm(u, me['name'])
                if why:
                    extra['mail_error'] = why
            else:
                notes.append('removed their email address')
        if body.get('force_enroll'):
            u.update(totp='', totp_pending='', totp_last=0, recovery=[], must_enroll=True, onboarding=True)
            self.auth.end_sessions(u['name'])
            notes.append('made them set up two-step sign-in again')
        elif body.get('reset_two_step'):
            u.update(totp='', totp_pending='', totp_last=0, recovery=[], must_enroll=False)
            self.auth.end_sessions(u['name'])
            notes.append('turned off their two-step sign-in')
        if not notes:
            return web.json_response({'ok': True, 'user': self._user_view(u)})
        self._drop_reset_codes(u)
        self.auth.save()
        logger.info(f"[AUTH] '{me['name']}' changed '{u['name']}': {', '.join(notes)}")
        told = [n for n in notes if 'password' in n or 'two-step' in n]
        if told and not is_me:
            self._notify(u, 'An admin changed your M3U Stream Manager sign-in',
                         f"{me['name']} {' and '.join(n.split(' (')[0] for n in told)} for '{u['name']}'.")
        return web.json_response({'ok': True, 'user': self._user_view(u), **extra},
                                 headers={'Cache-Control': 'no-store'})

    async def handle_users_remove(self, request: web.Request) -> web.Response:
        body = await self._json_body(request)
        u = self.auth.user(body.get('name'))
        if not u:
            return web.json_response({'error': 'No such user'}, status=404)
        if self._would_orphan(u, removing=True):
            return web.json_response({'error': 'There must always be at least one admin who can sign in'}, status=409)
        if u['role'] == 'admin':
            refused = await self._reconfirm(request, body)
            if refused:
                return refused
        self.auth.users.remove(u)
        self.auth.end_sessions(u['name'])
        self.auth.save()
        logger.info(f"[AUTH] '{request['user']['name']}' removed '{u['name']}'")
        return web.json_response({'ok': True})

    def _tuner_url(self, request) -> str:
        base = self._public_base(request) or self.get_proxy_base_url(request)
        return f"{base}/playlist.m3u?key={self.auth.stream_key()}"

    async def handle_stream_key_get(self, request: web.Request) -> web.Response:
        return web.json_response({'required': self.stream_key_required, 'forced': bool(self.sec_public_mode),
                                  'key': self.auth.stream_key(), 'tuner_url': self._tuner_url(request),
                                  'local_url': f"{self.get_proxy_base_url(request)}/playlist.m3u"},
                                 headers={'Cache-Control': 'no-store'})

    async def handle_stream_key_new(self, request: web.Request) -> web.Response:
        self.auth.data['stream_key'] = secrets.token_urlsafe(24)
        self.auth.save()
        who = f"'{request['user']['name']}'" if request.get('user') else 'The dashboard'
        logger.warning(f"[AUTH] {who} made a new media server key"
                       + ("; the media server's tuner URL must be updated" if self.stream_key_required else ''))
        return await self.handle_stream_key_get(request)

    def _add_auth_routes(self, app: web.Application):
        r = app.router
        r.add_get('/health', self.handle_health)
        r.add_get('/api/changelog', self.handle_changelog)
        r.add_get('/api/auth/state', self.handle_auth_state)
        r.add_post('/api/auth/setup', self.handle_auth_setup)
        r.add_post('/api/auth/login', self.handle_auth_login)
        r.add_post('/api/auth/forgot', self.handle_forgot)
        r.add_post('/api/auth/forgot/confirm', self.handle_forgot_confirm)
        r.add_post('/api/auth/logout', self.handle_auth_logout)
        r.add_post('/api/auth/password', self.handle_auth_password)
        r.add_post('/api/auth/signout-others', self.handle_auth_signout_others)
        r.add_post('/api/auth/onboard/done', self.handle_onboard_done)
        r.add_post('/api/auth/theme', self.handle_auth_theme)
        r.add_post('/api/auth/email/confirm', self.handle_email_confirm)
        r.add_post('/api/auth/email/resend', self.handle_email_resend)
        r.add_post('/api/auth/email/unlink', self.handle_email_unlink)
        r.add_post('/api/email/test', self.handle_email_test)
        r.add_post('/api/auth/2fa/start', self.handle_2fa_start)
        r.add_post('/api/auth/2fa/confirm', self.handle_2fa_confirm)
        r.add_post('/api/auth/2fa/disable', self.handle_2fa_disable)
        r.add_post('/api/auth/2fa/recovery', self.handle_2fa_recovery)
        r.add_get('/api/users', self.handle_users_get)
        r.add_post('/api/users/add', self.handle_users_add)
        r.add_post('/api/users/update', self.handle_users_update)
        r.add_post('/api/users/remove', self.handle_users_remove)
        r.add_get('/api/security/stream-key', self.handle_stream_key_get)
        r.add_post('/api/security/stream-key/new', self.handle_stream_key_new)


def _match_owner(path: str):
    """Run as root (docker exec), hand the file back to whoever owns the data
    folder, so the app, which runs as an ordinary user, can still read it."""
    if not hasattr(os, 'geteuid') or os.geteuid() != 0:
        return
    try:
        st = os.stat(os.path.dirname(os.path.abspath(path)) or '.')
        if st.st_uid != 0:
            os.chown(path, st.st_uid, st.st_gid)
    except OSError:
        pass


def reset_login_cli(name: str, auth_file: str = AuthMixin.AUTH_FILE) -> int:
    """
    docker exec -it m3u-stream-manager python /app/m3u_stream_manager.py --reset-login NAME

    Sets a new random password, turns the account on, makes it an admin and
    turns off its two-step sign-in. The password is printed here only, never
    logged. With no users at all, creates NAME as the first admin.
    """
    store = AuthStore(auth_file)
    if store.broken:
        print(f"{auth_file} can't be read and there is no good copy of it. Put it back from a backup, or delete it "
              f"and restart the app to set up sign-in again. Nothing was changed.")
        return 3
    password = '-'.join(''.join(secrets.choice(_RECOVERY_ALPHABET) for _ in range(4)) for _ in range(4))
    u = store.user(name)
    if not u:
        if not USERNAME_RE.match(name):
            print('Names are 3 to 32 letters, digits, dots, dashes or underscores')
            return 2
        u = store.add_user(name, hash_password(password), 'admin')
        u['pw_temp'] = True
        what = 'created'
    else:
        had_two_step = bool(u.get('totp'))
        u.update(pw=hash_password(password), enabled=True, role='admin', totp='', totp_pending='', totp_last=0,
                 recovery=[], onboarding=True, pw_temp=True, must_enroll=bool(had_two_step or u.get('must_enroll')))
        u.pop('reset', None)
        u.pop('reset_mail', None)
        store.end_sessions(u['name'])
        what = 'reset'
    store.save()
    _match_owner(auth_file)
    _match_owner(auth_file + '.bak')
    print(f"Sign-in for '{u['name']}' {what}. Temporary password: {password}")
    print("Sign in with it. You will be asked to choose your own password"
          + (", then to set up two-step sign-in again." if u.get('must_enroll') else
             " and, if you like, to set up two-step sign-in."))
    return 0


class M3UHLSRedirectProxy(AuthMixin):
    def __init__(self, config_file: str = 'config.ini'):
        self.config_file = os.path.abspath(config_file)
        self.config = configparser.ConfigParser()
        self.config.read(config_file)
        self._settings_lock = asyncio.Lock()

        # Account watch-time cap and the daily reset that clears it. Nothing
        # restarts the app nightly, so without a reset every account would
        # eventually sit over the cap for good.
        self.watch_cap_hours = self.config.getfloat('accounts', 'watch_cap_hours', fallback=2.5)
        reset_at = self.config.get('accounts', 'daily_reset', fallback='04:45').strip()
        try:
            self.daily_reset = coerce_setting(_SETTINGS_BY_KEY['accounts.daily_reset'], reset_at)
        except ValueError:
            logger.warning(f"[accounts] daily_reset {reset_at!r} is not HH:MM; using 04:45")
            self.daily_reset = '04:45'
        self.next_daily_reset = next_daily_time(utcnow(), self.daily_reset)

        # Log rotation limits ([logging]); applied to the handler right away.
        self.log_max_mb = self.config.getint('logging', 'max_mb', fallback=LOG_DEFAULT_MAX_MB)
        self.log_backups = self.config.getint('logging', 'backups', fallback=LOG_DEFAULT_BACKUPS)
        self._apply_log_rotation()

        # Server settings
        self.host = self.config.get('server', 'host', fallback='0.0.0.0')
        self.port = self.config.getint('server', 'port', fallback=8080)
        self.cache_expiry = self.config.getint('server', 'cache_expiry', fallback=300)
        
        # Emby settings
        self.emby_url = self.config.get('emby', 'url', fallback='')
        self.emby_api_key = self.config.get('emby', 'api_key', fallback='')

        # Sign-in, users and the media server key ([security], auth.json)
        self._init_security()
        
        # Failure-detection tuning (optional [failover] section)
        FailoverTuning.load(self.config)
        # What the provider's status codes mean (optional [provider] section)
        self._load_provider_responses()
        
        # Load sources
        self.sources: List[SourceStatus] = []
        self._load_sources()

        # What the provider has been sending, for the Provider responses helper.
        self.code_stats = ProviderCodeStats('provider_codes.json')
        self._step_errors: Dict[str, float] = {}           # background step -> last time its failure was logged
        self._cache_lock: Optional[asyncio.Lock] = None    # one channel list refresh at a time
        self._short_lineup: Optional[int] = None           # size of a much shorter lineup seen once

        # Problem marks and built troubleshooting exports (see handle_support_build).
        self._reports: List[dict] = self._load_reports()
        # Who was watching what, for the problem suggestions (see handle_report_suggest).
        self.viewing = ViewingHistory(self.VIEWING_FILE)
        self.play_stats = PlayStats(self.PLAY_FILE)
        self.channel_test: Optional[dict] = None       # the running or last Test a channel
        self._channel_test_task: Optional[asyncio.Task] = None
        self._suggest_cache: Dict[int, tuple] = {}
        self._exports: 'OrderedDict[str, tuple]' = OrderedDict()
        self._export_busy = False
        self._boot_time = utcnow()
        
        # Round-robin index
        self.round_robin_index = 0
        
        # Channel cache: source_priority -> {channel_name -> stream_url}
        self.channel_cache: Dict[int, Dict[str, str]] = {}
        self.channel_list: OrderedDict = OrderedDict()
        self.cache_time: Optional[datetime] = None
        
        # Active streams: stream_key -> ActiveStream
        self.active_streams: Dict[str, ActiveStream] = {}
        
        # Stream to source mapping: stream_key -> source_priority
        self.stream_source_map: Dict[str, int] = {}
        
        # When each stream_key got its current source. Used to expire the mapping
        # so a later request rotates to a fresh account instead of reusing one.
        self.stream_assign_time: Dict[str, datetime] = {}
        
        # channel_name -> ChannelServe. Only used when serve_playlist is on.
        self.channel_serves: Dict[str, ChannelServe] = {}
        # edge URL -> (verdict, checked_at). verdict None means its segments
        # were served; an int is the HTTP status the edge refused them with.
        self._segment_verdicts: Dict[str, Tuple[Optional[int], datetime]] = {}
        # Why the last playlist fetch of a URL got no HTTP answer (status 0).
        self._fetch_errors: Dict[str, str] = {}
        self._edge_hosts: 'OrderedDict[str, None]' = OrderedDict()   # servers the provider sent us on to
        # channel -> (relabel its audio?, when decided). See FailoverTuning.audio_fix.
        self._audio_fix: Dict[str, Tuple[bool, datetime]] = {}
        self._audio_fix_key = os.urandom(16)
        self._next_gen = 1                       # feed generations (smooth_timestamps)
        self.bridge_cards: 'OrderedDict[str, Optional[LoopVideo]]' = OrderedDict()   # reconnecting cards by format
        self._bridge_builds: Dict[str, asyncio.Task] = {}
        self._background: Set[asyncio.Task] = set()           # see _spawn
        self.card_formats: Dict[str, 'CardFormat'] = {}      # every channel format seen, by key
        self._card_gen = 0                                    # bumped when the card video changes
        self._audio_fix_warned = 0.0
        # channel -> what its audio turned out to be: 'fixed', 'main' or 'lc'
        self._audio_kind: Dict[str, str] = {}
        
        # Recent portal (resolve) refusals: list of (when, source_priority).
        # Used to spot an IP-level refusal, where rotating cannot help.
        self.portal_failures: List[Tuple[datetime, int]] = []
        # Refusals at the EDGE (the portal resolved fine, the playlist was
        # refused). Kept apart from portal_failures so the portal success that
        # comes first does not wipe them.
        self.edge_refusals: List[Tuple[datetime, int, str]] = []
        # Hangs are tracked apart from refusals: see transport_backoff_window.
        self.transport_failures: List[Tuple[datetime, int]] = []
        self.portal_backoff_until: Optional[datetime] = None
        # What started the current pause: 'refused' (several accounts turned
        # down at once), 'transport' (several hung) or '' (none, or a rate limit).
        self.portal_backoff_kind = ''
        # True when the current backoff came from an HTTP 888. Those use a
        # half-open window (one trial request per interval); an ordinary
        # refusal or hang backoff still just expires.
        self.portal_rate_limited = False
        self.rate_limited_since: Optional[datetime] = None
        # channel_name -> (consecutive placeholder responses, when last one was).
        self.serve_failures: Dict[str, Tuple[int, datetime]] = {}
        # channel_name -> when Emby last reported someone playing it. Used to
        # keep the zombie killer off channels that have a real viewer.
        self.emby_channels_seen: Dict[str, datetime] = {}
        # Channels an admin ended with End now while their media server session
        # sat paused: not rediscovered until the session resumes, goes away, or
        # the channel is tuned again.
        self.ended_channels: Dict[str, datetime] = {}
        # One paused viewer an admin ended while others kept watching the channel:
        # end id -> when. Forgotten once that session resumes or goes away.
        self.ended_viewers: Dict[str, datetime] = {}
        # Each media server session's last reported way of playing, so a paused
        # session (Emby drops its conversion details) keeps its reading.
        self._play_info: Dict[str, dict] = {}
        # Each account's end date and connection limit as the provider reports
        # them (account_info.json), read once a day.
        self.account_info: Dict[str, dict] = self._load_account_info()
        self._account_info_next = time.time() + 60
        self._account_info_task: Optional[asyncio.Task] = None
        self._account_info_forced = 0.0
        self._expiry_warned: Dict[str, str] = {}
        # Channel logos fetched for the dashboard: url -> (bytes, type), and
        # url -> time of a failed fetch so a dead logo is not asked for again
        # on every 2-second refresh.
        self._logos: 'OrderedDict[str, Tuple[bytes, str]]' = OrderedDict()
        self._logo_failed: Dict[str, float] = {}
        self._logo_pending: Dict[str, asyncio.Future] = {}
        
        # channel_name -> (last cleanup time, consecutive resurrection count).
        # Detects an orphaned ffmpeg that keeps recreating a stream nobody is
        # watching.
        self.recent_cleanups: Dict[str, Tuple[datetime, int]] = {}
        
        # Failed sources per channel: channel_name -> set of source priorities to skip
        # This prevents retrying a source that just failed for this channel
        self.failed_sources: Dict[str, Set[int]] = {}
        # Channels whose first tune-in waited out a refusal burst on the
        # reconnecting card: when, and which accounts had just refused.
        self._burst_waits: Dict[str, Tuple[float, Set[int], Optional[datetime]]] = {}
        
        # Pending retries: stream_key -> (channel_name, client_ip, retry_count)
        # Streams that need to be retried with a different source
        self.pending_retries: Dict[str, tuple] = {}
        
        # Channel-level failure tracking: channel_name -> (failure_count, last_failure_time, never_started_count)
        # Detects when a channel itself is having problems (not source-specific)
        self.channel_failures: Dict[str, Tuple[int, datetime, int]] = {}
        
        # Provider-down channels: channel_name -> (marked_time, last_test_time)
        # Channels confirmed to be down at the provider level
        self.provider_down_channels: Dict[str, Tuple[datetime, datetime]] = {}
        
        # Emby session cache: stream_key -> session_info
        # Used to match our streams with actual Emby sessions
        self.emby_sessions: Dict[str, dict] = {}
        self.emby_sessions_time: Optional[datetime] = None      # its last good answer
        # Channels the media server is recording. A recording is nobody's session,
        # so without this it looked like a stream left behind and was ended.
        self.emby_recordings: Set[str] = set()
        self._recordings_at = -1e9
        self._emby_since: Optional[datetime] = None             # answering without a break since
        
        # Outage videos: the defaults ship next to the app, custom ones live
        # in the data folder (videos/custom/<kind>/).
        self.placeholder_dir = Path('placeholder')     # where the old clip was
        self.videos_dir = Path('videos')
        self.default_videos_dir = Path(__file__).resolve().parent / 'videos'
        self.loop_videos: Dict[str, LoopVideo] = {}
        self._loop_gens: Dict[Tuple[str, int], LoopVideo] = {}
        # Video versions start from the clock, so an address from before a
        # restart never names a different video.
        self._video_gen = int(time.time())
        self.video_jobs: Dict[str, dict] = {}
        self.loop_viewers: Dict[str, LoopViewer] = {}
        self.channel_ok_at: Dict[str, float] = {}
        self._loop_tests: Dict[str, float] = {}
        self._last_good_channel = ''
        # Provider outage: set once checks confirm every account is failing.
        self.outage_since: Optional[datetime] = None
        self._outage_alerted = False      # the provider-down alert went out for this outage
        self.outage_suspected = False
        self._outage_next_check = 0.0
        self._outage_failures: deque = deque()
        self._outage_bad: Set[str] = set()       # channels that failed when it was suspected
        self._outage_probe_turn = 0
        self._outage_task: Optional[asyncio.Task] = None
        self._load_videos()
        
        # Load persisted down channels
        self._load_down_channels()
        
        logger.info(f"Loaded {len(self.sources)} sources")
        logger.info(f"Watch-time cap {self.watch_cap_hours:g}h per account; "
                    + (f"daily reset at {self.daily_reset}" if self.daily_reset
                       else "daily reset disabled"))
        if self.emby_url and self.emby_api_key:
            logger.info(f"Emby integration enabled: {self.emby_url}")
            logger.info("Automatic failover: ENABLED")
        else:
            logger.warning("Emby not configured - failover detection disabled")
    
    def _load_provider_responses(self):
        """Read [provider]; a bad or conflicting value keeps the default and says so."""
        for s in SETTINGS:
            if s.section != 'provider' or not self.config.has_option('provider', s.option):
                continue
            raw = self.config.get('provider', s.option, raw=True)
            try:
                self._apply_provider_setting(s.option, coerce_setting(s, raw))
            except ValueError as e:
                logger.warning(f"[provider] {s.option} = {raw!r} ignored: {e}")
        overlap = (ProviderResponses.refused_codes & ProviderResponses.rate_limit_codes
                   | ProviderResponses.refused_codes & ProviderResponses.provider_error_codes
                   | ProviderResponses.rate_limit_codes & ProviderResponses.provider_error_codes)
        if overlap:
            logger.warning(f"[provider] codes {format_codes(overlap)} are in more than one list; "
                           f"rate limited wins, then provider-side error, then account refused")
        P = ProviderResponses
        logger.info(f"Provider codes: account refused {format_codes(P.refused_codes) or '-'}; "
                    f"rate limited {format_codes(P.rate_limit_codes) or '-'}; "
                    f"provider-side error {format_codes(P.provider_error_codes) or '-'}; "
                    f"anything else = {P.MEANINGS[P.other_codes]}")

    @staticmethod
    def _apply_provider_setting(option: str, value: str):
        if option == 'refused_codes':
            ProviderResponses.refused_codes = parse_codes(value)
        elif option == 'rate_limit_codes':
            ProviderResponses.rate_limit_codes = parse_codes(value)
        elif option == 'provider_error_codes':
            ProviderResponses.provider_error_codes = parse_codes(value)
        elif option == 'other_codes':
            ProviderResponses.other_codes = value
        elif option == 'provider_error_text':
            ProviderResponses.provider_error_text = parse_phrases(value)

    def _load_sources(self):
        """Load sources from config"""
        sources_dict = {}
        for key in (self.config['sources'] if self.config.has_section('sources') else ()):
            if key.endswith('_url'):
                source_name = key[:-4]
                url = self.config['sources'][key]
                priority_key = f"{source_name}_priority"
                priority = self.config.getint('sources', priority_key, fallback=999)
                sources_dict[source_name] = (url, priority)
        
        for name, (url, priority) in sorted(sources_dict.items(), key=lambda x: x[1][1]):
            label = self.config.get('sources', f"{name}_name", fallback='', raw=True).strip()
            self.sources.append(SourceStatus(url, priority, config_key=name, name=label))
    
    def _get_stream_key(self, client_ip: str, channel_name: str) -> str:
        """Generate consistent stream key from client IP and channel name"""
        return f"{client_ip}:{channel_name}"
    
    async def test_channel_health(self, channel_name: str) -> Optional[bool]:
        """
        Test if a channel is available at the provider level.
        Returns True if channel appears to be working, False if down, and None
        when every account is carrying a stream: most accounts allow one
        connection, so a check there could cut off whoever is watching.
        """
        # Rotate which account does the probing. Always using source 1 meant a
        # channel refused on that one account could never test healthy again,
        # however well the other eleven were serving it.
        if not self.sources:
            return False
        for _ in range(len(self.sources)):
            self.health_check_index = (getattr(self, 'health_check_index', -1) + 1) % len(self.sources)
            source = self.sources[self.health_check_index]
            if not self._source_in_use(source):
                break
        else:
            logger.debug(f"Health check: '{channel_name}' - every account is in use, not checked")
            return None
        
        try:
            # Fetch fresh URL from M3U
            provider_url = await self.fetch_fresh_channel_url(channel_name, source)
            if not provider_url:
                logger.debug(f"Health check: '{channel_name}' - no URL found")
                return False
            
            # Try to fetch the HLS playlist (just check if provider responds)
            timeout = aiohttp.ClientTimeout(total=10, connect=5)
            headers = {'User-Agent': 'VLC/3.0.21 LibVLC/3.0.21'}
            
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(provider_url, headers=headers) as response:
                    if response.status == 200:
                        content = await response.text()
                        # Check if it looks like a valid HLS playlist
                        if '#EXTM3U' in content and ('#EXTINF' in content or '#EXT-X-STREAM-INF' in content):
                            # The provider just answered us. Whatever we were
                            # backing off from is over, and when every channel
                            # is down this is the only request that goes out,
                            # so it has to be able to clear the flag.
                            self._record_portal_success()
                            # A good playlist is not a working channel if the
                            # edge refuses its segments (2026-10-29). Restoring
                            # on the playlist alone would hand viewers the same
                            # dead stream and mark it down again a minute later.
                            if FailoverTuning.segment_probe:
                                refused = await self._probe_segments(
                                    str(response.url), content)
                                if refused:
                                    logger.info(f"Health check: '{channel_name}' - playlist "
                                               f"OK but segments refused (HTTP {refused})")
                                    return False
                            logger.info(f"Health check: '{channel_name}' - WORKING")
                            self._note_channel_ok(channel_name)
                            return True
                    logger.debug(f"Health check: '{channel_name}' - HTTP {response.status}")
                    return False
                        
        except asyncio.TimeoutError:
            logger.debug(f"Health check: '{channel_name}' - timeout")
            return False
        except Exception as e:
            logger.debug(f"Health check: '{channel_name}' - error: {_err(e)}")
            return False
    
    def mark_channel_down(self, channel_name: str):
        """Mark a channel as down at the provider level"""
        now = utcnow()
        self.provider_down_channels[channel_name] = (now, now)
        self._save_down_channels()
        logger.warning(f"[PROVIDER-DOWN] '{channel_name}' marked as down at provider level")
    
    def clear_channel_down(self, channel_name: str):
        """Clear a channel's down status"""
        if channel_name in self.provider_down_channels:
            del self.provider_down_channels[channel_name]
            self._save_down_channels()
            logger.info(f"[PROVIDER-RESTORED] '{channel_name}' is back online")
    
    def is_channel_down(self, channel_name: str) -> bool:
        """Check if a channel is marked as down"""
        return channel_name in self.provider_down_channels
    
    def _save_down_channels(self):
        """Save down channels to JSON file for persistence"""
        try:
            data = {}
            for channel_name, (marked_time, last_test) in self.provider_down_channels.items():
                data[channel_name] = {
                    'marked_time': _saved(marked_time),
                    'last_test': _saved(last_test),
                    'marked_time_utc': _saved_utc(marked_time),
                    'last_test_utc': _saved_utc(last_test)
                }
            
            with open('down_channels.json', 'w') as f:
                json.dump(data, f, indent=2)
            
            logger.debug(f"Saved {len(data)} down channels to down_channels.json")
        except Exception as e:
            logger.error(f"Failed to save down channels: {_err(e)}")
    
    def _load_down_channels(self):
        """Load down channels from JSON file on startup"""
        try:
            if not os.path.exists('down_channels.json'):
                logger.info("No down_channels.json found - starting fresh")
                return
            
            # Check if file is empty
            if os.path.getsize('down_channels.json') == 0:
                logger.info("down_channels.json is empty - starting fresh")
                return
            
            with open('down_channels.json', 'r') as f:
                data = json.load(f)
            
            if not data:
                logger.info("down_channels.json has no entries - starting fresh")
                return
            
            for channel_name, times in data.items():
                marked_time = _saved_at(times, 'marked_time')
                last_test = _saved_at(times, 'last_test')
                self.provider_down_channels[channel_name] = (marked_time, last_test)
            
            if self.provider_down_channels:
                logger.info(f"Loaded {len(self.provider_down_channels)} down channels from down_channels.json")
                for channel in self.provider_down_channels:
                    logger.info(f"  - '{channel}' (still marked as down)")
        except json.JSONDecodeError as e:
            logger.warning(f"down_channels.json is corrupted, starting fresh: {_err(e)}")
            # Delete the corrupted file
            try:
                os.remove('down_channels.json')
            except:
                pass
        except Exception as e:
            logger.error(f"Failed to load down channels: {_err(e)}")
    
    DOWN_MARK_MAX_DAYS = 7

    async def retest_down_channels(self):
        """
        Retest channels marked down, so they come back on their own.

        Runs often (down_retest_seconds) because a viewer sitting on a channel
        that just dropped wants it back in seconds, not minutes. Two things
        keep that from becoming its own burst: only down_retest_batch channels
        are tested per pass, least-recently-tested first, and nothing is tested
        at all while the portal is backing off - during a rate limit the last
        thing to do is add probe traffic.
        """
        if not self.provider_down_channels:
            return
        now = utcnow()
        # A channel the provider renamed or dropped never passes a retest, and a
        # week-old mark is stale: drop both instead of fetching for them forever.
        gone = [c for c, (marked, _) in self.provider_down_channels.items()
                if (self.channel_list and c not in self.channel_list)
                or now - marked > timedelta(days=self.DOWN_MARK_MAX_DAYS)]
        for channel in gone:
            del self.provider_down_channels[channel]
            self.serve_failures.pop(channel, None)
        if gone:
            self._save_down_channels()
            logger.info(f"Dropped {len(gone)} down mark(s) for channels gone from the lineup "
                        f"or marked over {self.DOWN_MARK_MAX_DAYS} days ago: {', '.join(gone)}")
        if not self.provider_down_channels:
            return
        if self._in_portal_backoff():
            return
        
        # Channels someone is watching the outage video on come first, then
        # least recently tested, so a long down-list still cycles evenly.
        watched = {v.channel for v in self.loop_viewers.values()}
        due = sorted(self.provider_down_channels.items(),
                     key=lambda kv: (kv[0] not in watched, kv[1][1]))
        batch = due[:max(1, FailoverTuning.down_retest_batch)]
        
        restored = []
        for channel_name, (marked_time, _) in batch:
            self.provider_down_channels[channel_name] = (marked_time, now)
            if await self.test_channel_health(channel_name):
                restored.append(channel_name)
        
        for channel in restored:
            self.clear_channel_down(channel)
            self.serve_failures.pop(channel, None)
        if restored:
            logger.info(f"Restored {len(restored)} channel(s): {', '.join(restored)}")
        elif self.provider_down_channels:
            self._save_down_channels()
    
    def get_source_by_priority(self, priority: int) -> Optional[SourceStatus]:
        """Get source by priority number"""
        for source in self.sources:
            if source.priority == priority:
                return source
        return None
    
    def _get_next_available_source(self, exclude_priorities: Set[int] = None) -> Optional[SourceStatus]:
        """Get next available source using round-robin, optionally excluding certain sources"""
        if exclude_priorities is None:
            exclude_priorities = set()
        
        if not self.sources:
            return None
        
        # First pass: round-robin among available, non-excluded, rested sources.
        # The cooldown matters because every proxy request spawns a new provider
        # connection; handing back a source that was used moments ago stacks a
        # second connection on one account.
        for _ in range(len(self.sources)):
            source = self.sources[self.round_robin_index]
            self.round_robin_index = (self.round_robin_index + 1) % len(self.sources)
            if (source.is_available() and source.priority not in exclude_priorities
                    and not source.in_cooldown()):
                source.mark_assigned()
                return source
        
        # Second pass: same, but ignore the cooldown. Only reached when every
        # source has been used recently - better to serve a stream than to fail.
        for _ in range(len(self.sources)):
            source = self.sources[self.round_robin_index]
            self.round_robin_index = (self.round_robin_index + 1) % len(self.sources)
            if source.is_available() and source.priority not in exclude_priorities:
                logger.warning(f"All sources in cooldown - reusing source {source.priority} "
                              f"after only {FailoverTuning.source_cooldown - source.cooldown_remaining():.0f}s rest")
                source.mark_assigned()
                return source
        
        # Third pass: any unmarked, non-excluded source with no streams
        for source in self.sources:
            if source.is_available():
                if source.priority not in exclude_priorities:
                    source.mark_assigned()
                    return source
        
        # Fourth pass: least-used marked source (excluding failed ones)
        marked = [s for s in self.sources 
                  if s.marked_unavailable and s.is_free()
                  and s.priority not in exclude_priorities]
        if marked:
            source = min(marked, key=lambda s: s.total_watch_time.total_seconds())
            source.mark_assigned()
            return source
        
        # Last resort: any available source even if previously failed
        for source in self.sources:
            if source.is_available():
                source.mark_assigned()
                return source
        
        return None
    
    def _mapping_is_fresh(self, stream_key: str) -> bool:
        """
        Should this stream keep its existing source assignment?

        Each request the proxy receives corresponds to Emby starting a NEW live
        stream (its ffmpeg reloads the playlist straight from the provider edge
        node and never comes back here). So a request arriving well after the
        last one means the previous ingest died, and reusing its account just
        concentrates load on one login. Evidence: eight consecutive ingests on
        source 1 over twenty minutes while eleven accounts sat idle.
        """
        if stream_key not in self.stream_source_map:
            return False
        assigned_at = self.stream_assign_time.get(stream_key)
        if assigned_at is None:
            return False
        return (utcnow() - assigned_at).total_seconds() < FailoverTuning.source_map_ttl
    
    async def fetch_m3u_content(self, url: str) -> Optional[str]:
        """Fetch M3U file content from URL or local file"""
        try:
            # Check if this is a local file path
            # Windows paths: C:\..., D:\..., \\server\share, etc.
            # Unix paths: /path/to/file
            is_local_file = False
            
            if url.startswith('/'):
                # Unix absolute path
                is_local_file = True
            elif len(url) >= 2 and url[1] == ':':
                # Windows drive letter (C:\, D:\, Z:\, etc.)
                is_local_file = True
            elif url.startswith('\\\\'):
                # Windows UNC path (\\server\share)
                is_local_file = True
            elif not url.startswith('http://') and not url.startswith('https://'):
                # Relative path or other local file
                is_local_file = True
            
            if is_local_file:
                # Read local file
                try:
                    with open(url, 'r', encoding='utf-8', errors='replace') as f:
                        content = f.read()
                    logger.debug(f"Read {len(content)} bytes from local file: {url}")
                    return content
                except FileNotFoundError:
                    logger.error(f"Local file not found: {url}")
                    return None
                except PermissionError:
                    logger.error(f"Permission denied reading file: {url}")
                    return None
                except Exception as e:
                    logger.error(f"Error reading local file {url}: {_err(e)}")
                    return None
            else:
                # Fetch from HTTP/HTTPS URL
                timeout = aiohttp.ClientTimeout(total=15)
                headers = {'User-Agent': 'VLC/3.0.21 LibVLC/3.0.21'}
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(url, headers=headers) as response:
                        if response.status == 200:
                            return await response.text(errors='replace')
                        else:
                            logger.error(f"HTTP {response.status} fetching M3U from {source_log_label(url)}")
                            return None
        except Exception as e:
            logger.error(f"Error fetching M3U: {_err(e)}")
        return None
    
    def _extract_attribute(self, line: str, attr_name: str) -> Optional[str]:
        """Extract an attribute value from an EXTINF line"""
        search = f'{attr_name}="'
        if search in line:
            start = line.find(search) + len(search)
            end = line.find('"', start)
            if end > start:
                return line[start:end].strip()
        return None
    
    def parse_m3u_channels(self, content: str) -> Dict[str, str]:
        """Parse M3U content - returns channel_name -> stream_url mapping"""
        channels = {}
        lines = content.strip().split('\n')
        current_name = None
        
        for line in lines:
            line = line.strip()
            if line.startswith('#EXTINF:'):
                current_name = self._extract_attribute(line, 'tvg-name')
            elif line and not line.startswith('#') and current_name:
                channels[current_name] = line
                current_name = None
        
        return channels
    
    def parse_m3u_channels_full(self, content: str) -> Dict[str, dict]:
        """Parse M3U content with full metadata - returns channel_name -> {url, group, tvg_id, tvg_logo, extinf}"""
        channels = {}
        lines = content.strip().split('\n')
        current_extinf = None
        
        for line in lines:
            line = line.strip()
            if line.startswith('#EXTINF:'):
                current_extinf = line
            elif line and not line.startswith('#') and current_extinf:
                tvg_name = self._extract_attribute(current_extinf, 'tvg-name')
                if tvg_name:
                    channels[tvg_name] = {
                        'url': line,
                        'group': self._extract_attribute(current_extinf, 'group-title'),
                        'tvg_id': self._extract_attribute(current_extinf, 'tvg-id'),
                        'tvg_logo': self._extract_attribute(current_extinf, 'tvg-logo'),
                        'extinf': current_extinf  # Store full line for any other attributes
                    }
                current_extinf = None
        
        return channels
    
    async def refresh_channel_cache(self):
        """Refresh channel cache from all sources.

        One refresh at a time: a second caller waits and then finds the list
        fresh. The new lists are built aside and swapped in at the end, so a
        playlist request mid-refresh never sees a half-empty lineup, and a
        refresh where every source fails keeps the last good lists."""
        if self._cache_lock is None:
            self._cache_lock = asyncio.Lock()
        async with self._cache_lock:
            await self._refresh_channel_cache_locked()

    async def _refresh_channel_cache_locked(self):
        now = utcnow()
        if self.cache_time and (now - self.cache_time).total_seconds() < self.cache_expiry:
            return
        
        logger.info("Refreshing channel cache...")
        new_cache: Dict[int, Dict[str, str]] = {}
        new_list: Dict[str, dict] = {}
        
        for i, source in enumerate(self.sources):
            # Spread these out. Twelve full-catalogue fetches inside half a
            # second is the biggest burst this proxy makes, and it lands right
            # before the refusals seen on 2026-09-23.
            if i and FailoverTuning.cache_refresh_stagger > 0:
                await asyncio.sleep(FailoverTuning.cache_refresh_stagger)
            content = await self.fetch_m3u_content(source.url)
            if content:
                # Store simple URL mapping for stream lookups
                channels = self.parse_m3u_channels(content)
                new_cache[source.priority] = channels
                
                # Store full metadata from first source for playlist generation
                if not new_list:
                    new_list.update(self.parse_m3u_channels_full(content))
                
                logger.info(f"Cached {len(channels)} channels from source {source.priority}")
            elif source.priority in self.channel_cache:
                # This source failed: its last good mapping is better than none.
                new_cache[source.priority] = self.channel_cache[source.priority]
        
        # From the end of this refresh, not its start: one where every source
        # timed out can itself take over a minute.
        retry_soon = utcnow() - timedelta(seconds=max(0, self.cache_expiry - 60))
        if not new_list:
            # Every source failed. Keep what there was and try again in a minute.
            self.cache_time = retry_soon
            logger.warning(f"Channel list refresh failed for every source; keeping the last "
                           f"{len(self.channel_list)} channels and trying again in a minute")
            return
        if len(new_list) < len(self.channel_list) / 2 and not (
                self._short_lineup is not None
                and abs(self._short_lineup - len(new_list)) <= max(5, len(new_list) // 20)):
            # A cut-off answer would make most channels refuse to play. Take a
            # much shorter lineup only when the next refresh agrees (within 5%:
            # a real lineup still moves by a few channels between refreshes).
            self._short_lineup = len(new_list)
            self.cache_time = retry_soon
            logger.warning(f"Channel list came back with {len(new_list)} channels, down from "
                           f"{len(self.channel_list)}; keeping the old list and checking again in a minute")
            return
        self._short_lineup = None
        # In place: other code holds references to these dicts.
        self.channel_cache.clear()
        self.channel_cache.update(new_cache)
        self.channel_list.clear()
        self.channel_list.update(new_list)
        self.cache_time = now
        logger.info(f"Channel cache updated: {len(self.channel_list)} channels")
    
    async def fetch_fresh_channel_url(self, channel_name: str, source: SourceStatus) -> Optional[str]:
        """Fetch a fresh URL for the channel from specific source"""
        content = await self.fetch_m3u_content(source.url)
        channels = self.parse_m3u_channels(content) if content else {}
        if channels:
            self.channel_cache[source.priority] = channels
            return channels.get(channel_name)
        # The list could not be read just now. The link from the last good one
        # usually still works, so the channel need not fail with it.
        return self.channel_cache.get(source.priority, {}).get(channel_name)
    
    # ------------------------------------------------------------------
    # Proxy-served playlists
    #
    # Instead of 302-ing Emby at the provider and going blind, the proxy
    # fetches the media playlist itself and hands it back. ffmpeg then reloads
    # from US every ~10s, which means a provider 403 lands here where we can
    # retry it, re-mint the token, or switch accounts - all underneath a running
    # ffmpeg that never notices. Segment URLs are rewritten absolute so the
    # media itself still flows provider -> Emby directly; nothing big passes
    # through this process.
    # ------------------------------------------------------------------
    
    PROVIDER_UA = 'VLC/3.0.21 LibVLC/3.0.21'
    
    ENDLIST_PLAYLIST = ('#EXTM3U\n'
                        '#EXT-X-VERSION:3\n'
                        '#EXT-X-TARGETDURATION:1\n'
                        '#EXT-X-MEDIA-SEQUENCE:0\n'
                        '#EXT-X-ENDLIST\n')
    
    def _record_portal_failure(self, priority: int, transport: bool = False,
                               rate_limited: bool = False, status: Optional[int] = None):
        """
        Note a portal refusal and decide whether the provider is refusing our
        IP rather than one account.

        The tell is several DIFFERENT accounts refused within seconds, including
        rested ones. When that happens rotating is useless and each rotation
        costs two more portal requests, so we stop touching the portal for a
        while and serve the last good playlist instead.
        """
        now = utcnow()
        if rate_limited:
            # The provider has told us directly that we are asking too often.
            # No point confirming it on other accounts - that is more requests.
            first = not self.portal_rate_limited
            if first:
                self.rate_limited_since = now
            self.portal_rate_limited = True
            self.portal_backoff_kind = ''
            self.portal_backoff_until = now + timedelta(
                seconds=FailoverTuning.rate_limit_probe_interval)
            if first:
                code = f"HTTP {status}" if status else "a rate-limit response"
                logger.warning(f"[BACKOFF] source {priority} returned {code} (too many "
                              f"requests) - the provider is rate limiting our IP, not "
                              f"refusing an account. Pausing portal requests and trying "
                              f"one every {FailoverTuning.rate_limit_probe_interval}s "
                              f"until it lets up.")
            else:
                logger.info(f"[BACKOFF] still rate limited (source {priority}) - waiting "
                           f"another {FailoverTuning.rate_limit_probe_interval}s")
            return
        if transport:
            # A hang: timeout, DNS failure, connection reset. Never
            # account-specific, and each one costs a full playlist_timeout, so
            # these need a wider window than refusals to be seen together.
            self.transport_failures.append((now, priority))
            cutoff = now - timedelta(seconds=FailoverTuning.transport_backoff_window)
            self.transport_failures = [(t, p) for t, p in self.transport_failures if t >= cutoff]
            threshold = FailoverTuning.transport_backoff_sources
            distinct = {p for _, p in self.transport_failures}
            window = FailoverTuning.transport_backoff_window
            kind = "could not be reached (timeout/DNS/reset)"
        else:
            self.portal_failures.append((now, priority))
            cutoff = now - timedelta(seconds=FailoverTuning.portal_backoff_window)
            self.portal_failures = [(t, p) for t, p in self.portal_failures if t >= cutoff]
            threshold = FailoverTuning.portal_backoff_sources
            distinct = {p for _, p in self.portal_failures}
            window = FailoverTuning.portal_backoff_window
            kind = "refused"
        
        if self._in_portal_backoff():
            return
        if len(distinct) >= threshold:
            self.portal_backoff_until = now + timedelta(
                seconds=FailoverTuning.portal_backoff_seconds)
            self.portal_backoff_kind = 'transport' if transport else 'refused'
            logger.warning(f"[BACKOFF] {len(distinct)} different sources {kind} within "
                          f"{window}s (sources: {sorted(distinct)}) - upstream problem, "
                          f"not an account problem. Pausing portal requests for "
                          f"{FailoverTuning.portal_backoff_seconds}s and serving last "
                          f"good playlists.")
    
    def _record_edge_refusal(self, priority: int, channel: str = '', status: int = 0):
        """An account resolved at the portal but its playlist was refused. Several
        different accounts doing that within the backoff window, on more than
        one channel, is the provider refusing our IP, so back off just as for
        portal refusals. One channel refused on every account is that channel
        being down, and pausing the provider would take every other viewer's
        new channel with it. "Not found" answers (404, 410) are a channel
        that is offline, never our IP, and do not count."""
        if status in (404, 410):
            return
        now = utcnow()
        self.edge_refusals.append((now, priority, channel))
        cutoff = now - timedelta(seconds=FailoverTuning.portal_backoff_window)
        self.edge_refusals = [r for r in self.edge_refusals if r[0] >= cutoff]
        distinct = {r[1] for r in self.edge_refusals}
        channels = {r[2] for r in self.edge_refusals}
        if (self._in_portal_backoff() or len(distinct) < FailoverTuning.portal_backoff_sources
                or len(channels) < 2):
            return
        self.portal_backoff_until = now + timedelta(seconds=FailoverTuning.portal_backoff_seconds)
        self.portal_backoff_kind = 'refused'
        logger.warning(f"[BACKOFF] {len(distinct)} different sources refused at the edge within "
                      f"{FailoverTuning.portal_backoff_window}s (sources: {sorted(distinct)}) - "
                      f"upstream problem, not an account problem. Pausing provider requests for "
                      f"{FailoverTuning.portal_backoff_seconds}s and serving last good playlists.")

    def _in_portal_backoff(self) -> bool:
        """
        True if portal requests are paused right now.

        For a rate limit this is half-open: once the interval has passed, the
        NEXT caller is let through as a single trial and the window closes
        again behind it. A viewer retrying a channel therefore becomes the
        trial, and a success clears the backoff immediately.
        """
        if self.portal_backoff_until is None:
            return False
        now = utcnow()
        if self.portal_rate_limited and self.rate_limited_since is not None:
            held = (now - self.rate_limited_since).total_seconds()
            if held >= FailoverTuning.rate_limit_max_seconds:
                logger.warning(f"[BACKOFF] rate limit backoff has lasted {held:.0f}s - "
                              f"giving up on it and resuming normal operation")
                self._clear_portal_backoff()
                return False
        if now < self.portal_backoff_until:
            return True
        if self.portal_rate_limited:
            # The window has elapsed, so a trial request is available. This
            # check is READ ONLY: the window is closed again by whoever
            # actually sends a request (see _claim_rate_limit_probe). It used
            # to be closed here, which meant the 10s retest loop - which asks
            # this question and then usually sends nothing - consumed every
            # opening, and no viewer's tune-in ever got one. That is how a
            # backoff lasted 3h40m on 2026-10-01.
            return False
        self._clear_portal_backoff()
        logger.info("[BACKOFF] portal backoff expired - resuming normal operation")
        return False
    
    def _refusal_burst_pause(self) -> bool:
        """True while requests are paused because several accounts were refused
        at once. Not for a rate limit, and not for a pause that came from hangs."""
        return (self.portal_backoff_kind == 'refused' and not self.portal_rate_limited
                and self._in_portal_backoff())

    BURST_WAIT_SECONDS = 300   # a channel waits out a refusal burst on the card once in this long

    def _burst_waited(self, channel_name: str) -> Optional[Set[int]]:
        """If this channel waited out a refusal burst in the last BURST_WAIT_SECONDS,
        the accounts that refused in it (which its next tune-in skips); else None."""
        entry = self._burst_waits.get(channel_name)
        if entry is None:
            return None
        if time.monotonic() - entry[0] > self.BURST_WAIT_SECONDS:
            del self._burst_waits[channel_name]
            return None
        return entry[1]

    def _tune_excludes(self, channel_name: str) -> Set[int]:
        """The accounts a tune-in skips: those that failed for this channel, and
        those that refused in a burst it waited out. The burst ones are only
        skipped while a free account is left outside them; otherwise the
        channel would be put on an account over its cap, or on none."""
        failed = set(self.failed_sources.get(channel_name, set()))
        both = failed | (self._burst_waited(channel_name) or set())
        if any(s.is_available() and s.priority not in both for s in self.sources):
            return both
        return failed

    def _prune_burst_waits(self):
        now = time.monotonic()
        for ch in [c for c, e in self._burst_waits.items() if now - e[0] > self.BURST_WAIT_SECONDS]:
            del self._burst_waits[ch]

    def _clear_portal_backoff(self):
        self.portal_backoff_until = None
        self.portal_backoff_kind = ''
        self.portal_rate_limited = False
        self.rate_limited_since = None
        self.portal_failures.clear()
        self.transport_failures.clear()
    
    def _claim_rate_limit_probe(self):
        """
        A real portal request is about to go out during a rate limit: close the
        window behind it so everyone else waits for the result.
        """
        if self.portal_rate_limited:
            self.portal_backoff_until = utcnow() + timedelta(
                seconds=FailoverTuning.rate_limit_probe_interval)
            logger.info("[BACKOFF] rate limited - trying one request to see if the "
                       "provider has let up")
    
    async def _kill_emby_transcode(self, channel_name: str, reason: str):
        """
        Kill Emby's transcode for anyone watching this channel.

        Called when we have just ended our ingest. Without this Emby carries on
        serving the client a playlist from a transcode whose ffmpeg has exited,
        and the viewer watches a spinner indefinitely. Killing the encoding
        makes the client notice at once; in testing the Roku restarted playback
        on its own, which is the fastest recovery available here.

        A Stop playstate command would be the polite way, but it is pushed over
        the client's websocket and the Roku reports SupportsRemoteControl=False,
        so it is ignored. This route needs nothing from the client.
        """
        if not self.emby_api_key or not FailoverTuning.kill_emby_transcode:
            return
        try:
            headers = {'X-Emby-Token': self.emby_api_key, 'Accept': 'application/json'}
            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(f"{self.emby_url}/emby/Sessions",
                                       headers=headers) as resp:
                    if resp.status != 200:
                        return
                    sessions = await resp.json()
                
                targets = []
                for sess in sessions:
                    now_playing = sess.get('NowPlayingItem') or {}
                    name = (now_playing.get('ChannelName')
                            or now_playing.get('Name') or '')
                    device_id = sess.get('DeviceId')
                    # Emby's session list carries no PlaySessionId, so the stop
                    # normally goes to the device: a device plays one thing at a
                    # time, and this one was just matched on this channel. An id
                    # is passed on when a server does give one.
                    play_session = (sess.get('PlaySessionId')
                                    or (sess.get('PlayState') or {}).get('PlaySessionId') or '')
                    if name == channel_name and device_id:
                        targets.append((device_id, play_session,
                                        sess.get('DeviceName', 'unknown')))
                
                for device_id, play_session, device in targets:
                    url = (f"{self.emby_url}/emby/Videos/ActiveEncodings"
                           f"?DeviceId={urllib.parse.quote(device_id)}"
                           f"&PlaySessionId={urllib.parse.quote(play_session)}")
                    async with session.delete(url, headers=headers) as dresp:
                        if dresp.status in (200, 204):
                            logger.info(f"[EMBY-KILL] ended Emby's transcode of "
                                       f"'{channel_name}' on {device} - {reason}")
                        else:
                            logger.warning(f"[EMBY-KILL] kill for '{channel_name}' on {device} "
                                          f"returned HTTP {dresp.status}")
        except Exception as e:
            logger.warning(f"[EMBY-KILL] could not end transcode for '{channel_name}': {_err(e)}")
    
    def _emby_viewer_recently(self, channel_name: str) -> bool:
        """
        True if Emby reported someone playing this channel in the last few
        polls. Deliberately generous: a client that is restarting drops out of
        Emby's session list for a moment, and that gap is exactly when the
        zombie killer used to fire on a channel someone was watching.
        """
        seen = self.emby_channels_seen.get(channel_name)
        if seen is None:
            return False
        return (utcnow() - seen).total_seconds() <= FailoverTuning.poll_interval * 6
    
    def _record_serve_failure(self, channel_name: str):
        """
        The placeholder just went out for this channel. Enough of those in a
        row means the channel itself is dead at the provider, not just one
        account - mark it down so new tune-ins get the message immediately
        instead of walking accounts, and let the retest loop restore it.
        """
        self._note_outage_failure(channel_name)
        if self.is_channel_down(channel_name):
            return
        count, _ = self.serve_failures.get(channel_name, (0, None))
        count += 1
        self.serve_failures[channel_name] = (count, utcnow())
        if count >= FailoverTuning.serve_down_after:
            self.serve_failures.pop(channel_name, None)
            self.mark_channel_down(channel_name)
    
    def _record_serve_success(self, channel_name: str):
        """A playlist went out fine, so the channel is not in trouble."""
        self._note_channel_ok(channel_name)
        self.serve_failures.pop(channel_name, None)
        if self.is_channel_down(channel_name):
            self.clear_channel_down(channel_name)
    
    def _record_portal_success(self):
        """A portal request went through: whatever we were backing off from is over."""
        if self.portal_rate_limited:
            logger.warning("[BACKOFF] provider answered normally - rate limit cleared")
        elif self.portal_backoff_until is not None:
            logger.info("[BACKOFF] provider answered normally - backoff cleared")
        self._clear_portal_backoff()
    
    async def _resolve_edge_url(self, channel_name: str, source: SourceStatus,
                                serve: Optional['ChannelServe'] = None,
                                note_success: bool = True) -> Optional[str]:
        """
        Follow the provider's redirect chain to the tokenised edge playlist URL.
        
        The portal URL 302s to an edge node with a minted token in the query
        string. We keep that resolved URL and reuse it; re-resolving on every
        reload would double our request rate against the provider and mint a
        fresh token every 10 seconds, which is exactly the kind of traffic that
        seems to provoke the 403s in the first place.
        """
        portal_url = await self.fetch_fresh_channel_url(channel_name, source)
        if not portal_url:
            logger.warning(f"[SERVE] no URL for '{channel_name}' on source {source.priority}")
            return None
        
        wait = FailoverTuning.playlist_timeout
        if serve is not None and serve.saw_hang:
            wait = min(wait, FailoverTuning.resolve_timeout_after_hang)
        timeout = aiohttp.ClientTimeout(total=wait)
        headers = {'User-Agent': self.PROVIDER_UA}
        # A real request is going out: if we are rate limited, this is the one
        # trial for this window, so close the window behind it.
        self._claim_rate_limit_probe()
        try:
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get(portal_url, allow_redirects=True) as resp:
                    if resp.status != 200:
                        self.code_stats.record_fail(resp.status, self._acct_id(source))
                        self._note_request(source, resp.status)
                        meaning = ProviderResponses.classify(resp.status)
                        logger.warning(f"[SERVE] resolve for '{channel_name}' on source "
                                      f"{source.priority} returned HTTP {resp.status} "
                                      f"({ProviderResponses.MEANINGS[meaning]})")
                        if meaning == 'provider_error':
                            # The provider's side broke, not this account:
                            # count it with hangs, which never blame an account.
                            self._record_portal_failure(source.priority, transport=True)
                            if serve is not None:
                                serve.saw_hang = True
                            return None
                        self._record_portal_failure(source.priority,
                                                    rate_limited=(meaning == 'rate_limit'),
                                                    status=resp.status)
                        if serve is not None:
                            serve.saw_refusal = True
                        return None
                    body = await _read_text(resp)
                    if '#EXTM3U' not in body:
                        # A 200 that is not a playlist. Almost certainly an HTML
                        # error or interstitial page; log a snippet so we can
                        # see what the provider is actually saying.
                        snippet = ' '.join(body.split())[:200]
                        self.code_stats.record_fail(200, self._acct_id(source), body)
                        self._note_request(source, 200, body)
                        meaning = ProviderResponses.classify_body(body)
                        logger.warning(f"[SERVE] resolve for '{channel_name}' on source "
                                      f"{source.priority} returned 200 but no playlist "
                                      f"({ProviderResponses.MEANINGS[meaning]}): {snippet!r}")
                        if meaning == 'provider_error':
                            self._record_portal_failure(source.priority, transport=True)
                            if serve is not None:
                                serve.saw_hang = True
                        else:
                            self._record_portal_failure(source.priority)
                        return None
                    if note_success:
                        self._record_portal_success()
                    self.play_stats.request(self._acct_id(source), 'ok')
                    # A master playlist only names the real one. Serving that one
                    # keeps the player reloading here, where a failure can be fixed.
                    return (self._pick_variant(body, str(resp.url)) if '#EXT-X-STREAM-INF' in body else None) \
                        or str(resp.url)
        except Exception as e:
            # repr, not str: an asyncio.TimeoutError stringifies to nothing,
            # which made every hang on 2026-09-23 log as a blank message.
            logger.warning(f"[SERVE] resolve error for '{channel_name}' on source "
                          f"{source.priority}: {_err(e)}")
            self._record_portal_failure(source.priority, transport=True)
            if serve is not None:
                serve.saw_hang = True
            return None
    
    async def _fetch_playlist(self, edge_url: str,
                              source: Optional[SourceStatus] = None,
                              channel: Optional[str] = None) -> Tuple[int, Optional[str]]:
        """
        Fetch a media playlist and confirm its segments are actually served.

        Returns (status, body); status 0 = transport error. A playlist whose
        segments the edge refuses comes back as that refusal status with no
        body, so every caller treats it exactly like a refused playlist.
        Pass the account to have the outcome counted for Provider responses.
        """
        host = urllib.parse.urlsplit(edge_url).hostname
        if host and host not in self._edge_hosts:     # an export must recognise it
            self._edge_hosts[host] = None
            while len(self._edge_hosts) > 100:
                self._edge_hosts.popitem(last=False)
        status, body = await self._fetch_playlist_raw(edge_url)
        if FailoverTuning.segment_probe and self._is_playlist_ok(status, body):
            refused = await self._probe_segments(edge_url, body, channel)
            if refused:
                status, body = refused, None
        if source is not None:
            if self._is_playlist_ok(status, body):
                self.code_stats.record_ok(self._acct_id(source))
                self.play_stats.request(self._acct_id(source), 'ok')
            else:
                self.code_stats.record_fail(status, self._acct_id(source),
                                            body if 200 <= status < 300 else None)
                self._note_request(source, status, body if 200 <= status < 300 else None)
        return status, body

    @staticmethod
    def _acct_id(source: SourceStatus) -> str:
        return source.config_key or f"source{source.priority}"

    def _note_request(self, source: SourceStatus, status: int, body: Optional[str] = None):
        """A failed provider request, for the account report card."""
        meaning = (ProviderResponses.classify_body(body) if 200 <= status < 300
                   else ProviderResponses.classify(status))
        self.play_stats.request(self._acct_id(source), 'refused' if meaning == 'refused' else 'failed')

    def _note_play(self, kind: str, serve, value: Optional[float] = None):
        """A start, hold, freeze or switch on a channel (a ChannelServe or a name)."""
        if isinstance(serve, str):
            channel, serve = serve, self.channel_serves.get(serve)
        else:
            channel = serve.channel_name if serve is not None else ''
        if kind in ('hold', 'freeze') and serve is not None:
            # A refusal hold usually shows the reconnecting card too, and one
            # stall loses many segments: each counts once per episode.
            attr = 'hold_noted' if kind == 'hold' else 'freeze_noted'
            now = time.monotonic()
            last = getattr(serve, attr)
            if last is not None and now - last < self.HOLD_ONCE_SECONDS:
                return
            setattr(serve, attr, now)
        source = serve.source if serve is not None else None
        self.play_stats.note(kind, self._acct_id(source) if source is not None else '', channel, value)

    HOLD_ONCE_SECONDS = 300

    def _note_segment_freeze(self, channel: str):
        """A segment the media server will ask for again: a freeze, unless a
        hold (or the reconnecting card) is already covering for the channel."""
        serve = self.channel_serves.get(channel)
        if serve is not None and (serve.refusal_hold_since is not None or getattr(serve, 'bridge', None)):
            return
        self._note_play('freeze', serve if serve is not None else channel)

    async def _probe_segments(self, edge_url: str, body: str,
                              channel: Optional[str] = None) -> Optional[int]:
        """
        Request the newest segment in a playlist. Returns the HTTP status if the
        edge refuses it, None if it is served or the answer is unclear.

        Normally only the response headers are read; leaving the body unread
        closes the connection, so this never downloads a segment. When the
        channel's audio has not been checked yet (see audio_fix), the first
        AUDIO_CHECK_BYTES are read from this same response, so the check costs
        no extra request.
        """
        now = utcnow()
        cached = self._segment_verdicts.get(edge_url)
        if cached is not None:
            verdict, when = cached
            age = (now - when).total_seconds()
            if verdict is None and age < FailoverTuning.segment_probe_recheck_seconds:
                return None
            if verdict is not None and age < 30:
                return verdict

        segment = None
        for line in reversed(body.splitlines()):
            stripped = line.strip()
            if stripped and not stripped.startswith('#'):
                segment = stripped
                break
        if not segment or segment.split('?')[0].endswith('.m3u8'):
            # A master playlist, or nothing to check: not ours to judge.
            return None
        segment_url = urllib.parse.urljoin(edge_url, segment)

        timeout = aiohttp.ClientTimeout(total=FailoverTuning.playlist_timeout)
        headers = {'User-Agent': self.PROVIDER_UA}
        try:
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get(segment_url, allow_redirects=True) as resp:
                    status = resp.status
                    reason = ''
                    resp_headers = getattr(resp, 'headers', None)
                    if resp_headers:
                        reason = resp_headers.get('X-Panel-Reason', '') or ''
                    if status == 200 and channel and self._audio_check_due(channel):
                        await self._audio_check_from(channel, resp)
        except Exception as e:
            # A slow or unreachable edge says nothing about authorisation, and
            # hangs already have their own handling. Never block a working
            # playlist on an unanswered probe.
            logger.debug(f"[SEGMENT] probe error: {_err(e)}")
            return None

        if 200 <= status < 300:
            verdict = None
        elif ProviderResponses.classify(status) == 'provider_error':
            # The edge's own servers failed; that says nothing about whether
            # this account may have the segments. Do not block the playlist.
            logger.info(f"[SEGMENT] segment probe got HTTP {status} (provider-side error) "
                        f"- not treating the account as refused")
            verdict = None
            self._segment_verdicts[edge_url] = (verdict, now - timedelta(
                seconds=max(0, FailoverTuning.segment_probe_recheck_seconds - 30)))
            return None
        else:
            verdict = status
            host = urllib.parse.urlsplit(segment_url).hostname or '?'
            account = next((part for part in urllib.parse.urlsplit(segment_url).path.split('/')
                            if len(part) == 8 and part.isalnum() and part.isupper()), None)
            who = f"account {account}" if account else "this account"
            why = f" {reason}" if reason else ""
            logger.warning(f"[SEGMENT] playlist was served but the edge ({host}) refused "
                          f"its segments with HTTP {status}{why} - treating {who} "
                          f"as refused")

        self._segment_verdicts[edge_url] = (verdict, now)
        if len(self._segment_verdicts) > 500:
            cutoff = now - timedelta(seconds=max(
                FailoverTuning.segment_probe_recheck_seconds, 60))
            self._segment_verdicts = {k: v for k, v in self._segment_verdicts.items()
                                      if v[1] >= cutoff}
        return verdict

    async def _fetch_playlist_raw(self, edge_url: str) -> Tuple[int, Optional[str]]:
        """Fetch a media playlist. Returns (status, body). status 0 = transport error."""
        timeout = aiohttp.ClientTimeout(total=FailoverTuning.playlist_timeout)
        headers = {'User-Agent': self.PROVIDER_UA}
        try:
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                async with session.get(edge_url, allow_redirects=True) as resp:
                    body = await _read_text(resp)
                    return resp.status, body
        except Exception as e:
            logger.debug(f"[SERVE] fetch error: {_err(e)}")
            if len(self._fetch_errors) > 200:
                self._fetch_errors.clear()
            self._fetch_errors[edge_url] = self._no_answer_reason(e)
            return 0, None

    @staticmethod
    def _no_answer_reason(e: BaseException) -> str:
        """Why a request got no HTTP answer, in words; never the raw error text,
        which can carry the provider's host and port."""
        if isinstance(e, BodyTooLarge):
            return f"the reply was over {PLAYLIST_MAX_BYTES // (1024 * 1024)} MB, too large to be a playlist"
        if isinstance(e, asyncio.TimeoutError):
            return f"timed out after {FailoverTuning.playlist_timeout:g}s"
        if isinstance(e, aiohttp.ClientConnectorError):
            return "could not connect"
        if isinstance(e, aiohttp.ServerDisconnectedError):
            return "the provider closed the connection"
        if isinstance(e, aiohttp.ClientPayloadError):
            return "the reply was cut off"
        if isinstance(e, aiohttp.ClientError):
            return f"connection error ({type(e).__name__})"
        return type(e).__name__

    def _fetch_outcome(self, status: int, edge_url: Optional[str]) -> str:
        """'HTTP 403', or for status 0 (no HTTP answer at all) what happened instead."""
        if status:
            return f"HTTP {status}"
        why = self._fetch_errors.pop(edge_url, None) if edge_url else None
        return f"no answer from the provider ({why})" if why else "no answer from the provider"
    
    def _rewrite_playlist(self, body: str, edge_url: str, fix_audio: bool = False,
                          serve: Optional[ChannelServe] = None) -> str:
        """
        Make every segment reference absolute against the edge node.
        
        The provider emits segment lines as '/hlsr/<token>/...' which only
        resolve against the edge host. Emby would otherwise resolve them against
        the proxy and 404. With fix_audio, segments point at /aac/ on this proxy
        instead (a path, so it resolves against whatever host the media server
        used for the playlist), which serves them with the audio label fixed.
        """
        out = []
        for line in body.splitlines():
            stripped = line.strip()
            if stripped.startswith('#') and 'URI="' in stripped:
                # Keys, init sections and alternate renditions name their files
                # in an attribute; they resolve against the edge like segments.
                out.append(re.sub(r'URI="([^"]*)"',
                                  lambda mm: f'URI="{urllib.parse.urljoin(edge_url, mm.group(1))}"',
                                  line))
                continue
            if not stripped or stripped.startswith('#'):
                out.append(line)
                continue
            url = urllib.parse.urljoin(edge_url, stripped)
            if url.split('?')[0].endswith('.m3u8'):
                pass
            elif serve is not None and serve.feed_gen is not None:
                url = f"/seg/{self._seg_token(url, serve.channel_name, serve.feed_gen, fix_audio)}.ts"
            elif fix_audio:
                url = f"/aac/{self._aac_token(url)}.ts"
            out.append(url)
        return '\n'.join(out) + '\n'
    
    def _aac_token(self, url: str) -> str:
        """The segment URL, signed so /aac/ only ever fetches URLs we issued."""
        if getattr(self, 'sec_seg_expire', 0):
            return self._sealed_token(url)
        raw = base64.urlsafe_b64encode(url.encode()).decode().rstrip('=')
        sig = hmac.new(self._audio_fix_key, raw.encode(), hashlib.sha256).hexdigest()[:20]
        return f"{raw}.{sig}"

    def _seg_token(self, url: str, channel: str, gen: int, fix_audio: bool) -> str:
        """A segment URL with its channel, feed generation and audio flag, signed."""
        payload = json.dumps([url, channel, gen, 1 if fix_audio else 0], separators=(',', ':'))
        return self._aac_token(payload)

    def _seg_info(self, token: str) -> Optional[Tuple[str, str, int, bool]]:
        raw = self._aac_url(token)
        if raw is None:
            return None
        try:
            url, channel, gen, fix = json.loads(raw)
            return str(url), str(channel), int(gen), bool(fix)
        except (ValueError, TypeError):
            return None

    SEALED_SIG = 32       # hex characters; plain tokens use 20

    def _seal_keystream(self, nonce: bytes, n: int) -> bytes:
        key = hmac.new(self._audio_fix_key, b'seal', hashlib.sha256).digest()
        out = b''
        i = 0
        while len(out) < n:
            out += hmac.new(key, nonce + i.to_bytes(4, 'big'), hashlib.sha256).digest()
            i += 1
        return out[:n]

    def _sealed_token(self, text: str) -> str:
        """Encrypted (HMAC-SHA256 counter mode) and signed, with the time it was
        handed out, so it can't be read and stops working after seg_minutes."""
        data = text.encode()
        nonce = os.urandom(12)
        head = nonce + int(time.time()).to_bytes(5, 'big')
        body = bytes(a ^ b for a, b in zip(data, self._seal_keystream(nonce, len(data))))
        raw = 'x' + base64.urlsafe_b64encode(head + body).decode().rstrip('=')
        sig = hmac.new(self._audio_fix_key, raw.encode(), hashlib.sha256).hexdigest()[:self.SEALED_SIG]
        return f"{raw}.{sig}"

    def _open_token(self, token: str) -> Tuple[str, Optional[str]]:
        """('ok', text), ('expired', text) or ('bad', None)."""
        raw, _, sig = token.rpartition('.')
        if raw.startswith('x') and len(sig) == self.SEALED_SIG:
            good = hmac.new(self._audio_fix_key, raw.encode(), hashlib.sha256).hexdigest()[:self.SEALED_SIG]
            if not hmac.compare_digest(sig.encode(), good.encode()):
                return 'bad', None
            try:
                blob = base64.urlsafe_b64decode(raw[1:] + '=' * (-len(raw[1:]) % 4))
            except ValueError:
                return 'bad', None
            if len(blob) < 17:
                return 'bad', None
            nonce, issued, body = blob[:12], int.from_bytes(blob[12:17], 'big'), blob[17:]
            try:
                text = bytes(a ^ b for a, b in zip(body, self._seal_keystream(nonce, len(body)))).decode()
            except UnicodeDecodeError:
                return 'bad', None
            age = time.time() - issued
            if age < -60:
                return 'bad', None
            if age > getattr(self, 'sec_seg_minutes', 60) * 60:
                return 'expired', text
            return 'ok', text
        text = self._plain_token(raw, sig)
        if text is None:
            return 'bad', None
        if getattr(self, 'sec_seg_expire', 0):
            # Handed out before links started expiring: these never would.
            return 'expired', text
        return 'ok', text

    def _token_expired(self, text: Optional[str], channel: Optional[str]) -> web.Response:
        if channel is None and text:
            try:
                channel = str(json.loads(text)[1])
            except (ValueError, TypeError, IndexError, KeyError):
                channel = None
        key = channel or ''
        warned = getattr(self, '_expired_warned', None)
        if warned is None:
            warned = self._expired_warned = {}
        if time.time() - warned.get(key, 0) > 3600:
            warned[key] = time.time()
            logger.warning(f"[SERVE] {('channel ' + repr(log_safe(channel))) if channel else 'a channel'}: "
                           f"a segment link older than {self.sec_seg_minutes} min was used and refused "
                           f"(Segment links expire is on). A player that resumes after a long pause "
                           f"fetches a new playlist and carries on.")
        return web.Response(status=410, text='Link expired')

    def _aac_url(self, token: str) -> Optional[str]:
        state, text = self._open_token(token)
        return text if state == 'ok' else None

    def _plain_token(self, raw: str, sig: str) -> Optional[str]:
        good = hmac.new(self._audio_fix_key, raw.encode(), hashlib.sha256).hexdigest()[:20]
        if not raw or not hmac.compare_digest(sig.encode(), good.encode()):
            return None
        try:
            return base64.urlsafe_b64decode(raw + '=' * (-len(raw) % 4)).decode()
        except (ValueError, UnicodeDecodeError):
            return None

    AUDIO_CHECK_BYTES = 400_000
    AUDIO_FIX_TTL = timedelta(hours=6)

    def _audio_check_due(self, channel: str) -> bool:
        if not FailoverTuning.audio_fix:
            return False
        known = self._audio_fix.get(channel)
        return known is None or utcnow() - known[1] >= self.AUDIO_FIX_TTL

    async def _audio_check_from(self, channel: str, resp) -> None:
        """Decide from the start of an already-open 200 segment response."""
        data = b''
        try:
            async for chunk in resp.content.iter_chunked(65536):
                data += chunk
                if len(data) >= self.AUDIO_CHECK_BYTES:
                    break
        except Exception as e:
            logger.debug(f"[AUDIO] check for '{channel}' failed: {_err(e)}")
            # Try again on a later reload rather than in six hours.
            self._audio_fix[channel] = (False, utcnow() - self.AUDIO_FIX_TTL + timedelta(minutes=2))
            return
        self._audio_decide(channel, data)

    async def _needs_audio_fix(self, channel: str, edge_url: str, body: str) -> bool:
        """
        Whether this channel's segments should be served with the audio label
        fixed. Decided once per channel from the start of one segment, normally
        during the segment probe, and remembered for AUDIO_FIX_TTL; any doubt
        or error means "leave it".
        """
        if not self._audio_check_due(channel):
            known = self._audio_fix.get(channel)
            return bool(FailoverTuning.audio_fix and known and known[0])
        segment = next((ln.strip() for ln in reversed(body.splitlines())
                        if ln.strip() and not ln.strip().startswith('#')), None)
        if not segment or segment.split('?')[0].endswith('.m3u8'):
            return False
        url = urllib.parse.urljoin(edge_url, segment)
        timeout = aiohttp.ClientTimeout(total=FailoverTuning.playlist_timeout)
        try:
            async with aiohttp.ClientSession(timeout=timeout,
                                             headers={'User-Agent': self.PROVIDER_UA}) as session:
                async with session.get(url, allow_redirects=True) as resp:
                    if resp.status != 200:
                        return False
                    await self._audio_check_from(channel, resp)
        except Exception as e:
            logger.debug(f"[AUDIO] check for '{channel}' failed: {_err(e)}")
            self._audio_fix[channel] = (False, utcnow() - self.AUDIO_FIX_TTL + timedelta(minutes=2))
            return False
        known = self._audio_fix.get(channel)
        return bool(known and known[0])

    def _audio_decide(self, channel: str, data: bytes) -> None:
        now = utcnow()
        report, _ = AdtsRelabel.scan(data)
        fix = AdtsRelabel.safe(report)
        if fix:
            logger.info(f"[AUDIO] '{channel}' labels its audio AAC Main but uses no Main-only "
                        f"feature ({report['frames']} frames checked) - serving it relabeled as "
                        f"AAC-LC so players can direct-play it")
        elif report['main']:
            logger.info(f"[AUDIO] '{channel}' sends AAC Main audio that really uses Main "
                        f"features - leaving it as it is")
        self._audio_fix[channel] = (fix, now)
        if fix:
            self._audio_kind[channel] = 'fixed'
        elif report['main']:
            self._audio_kind[channel] = 'main'
        elif report['lc']:
            self._audio_kind[channel] = 'lc'
        else:
            self._audio_kind.pop(channel, None)
        if len(self._audio_kind) > 2000:
            self._audio_kind = {k: v for k, v in self._audio_kind.items() if k in self._audio_fix}
        if len(self._audio_fix) > 2000:
            cutoff = now - self.AUDIO_FIX_TTL
            self._audio_fix = {k: v for k, v in self._audio_fix.items() if v[1] >= cutoff}

    @staticmethod
    def _media_info(body: str) -> Tuple[int, List[float], Set[str]]:
        """(first sequence number, segment lengths, segment addresses) of a media playlist."""
        first, durations, paths, length = 0, [], set(), 0.0
        for line in body.splitlines():
            line = line.strip()
            if line.startswith('#EXT-X-MEDIA-SEQUENCE:'):
                first = int(line.split(':', 1)[1].strip()) if line.split(':', 1)[1].strip().isdigit() else 0
            elif line.startswith('#EXTINF:'):
                try:
                    length = float(line[8:].split(',')[0])
                except ValueError:
                    length = 0.0
                length = length if 0 < length < 120 else 0.0
            elif line and not line.startswith('#'):
                durations.append(length)
                paths.add(line.split('?')[0])
        return first, durations, paths

    def _judge_pace(self, serve: ChannelServe, first: int, durations: List[float]):
        """Notice a feed that falls behind real time, and one that has caught up."""
        limit = FailoverTuning.slow_feed_percent
        if limit <= 0:
            serve.slow = serve.slow_since = None
            return
        now = time.monotonic()
        serve.pace.add(first, durations, now)
        share = serve.pace.share()
        if share is None:
            return
        name, src = serve.channel_name, serve.source.priority if serve.source else None
        if share * 100 < limit and serve.pace.behind() >= 2 * serve.pace.jump():
            if serve.slow_since is None:
                serve.slow_since = now
            if now - serve.slow_since < 10:
                return                      # one late segment is not a slow feed
            percent = int(round(share * 100))
            if serve.slow is None:
                # Slow spells come in bunches: one soon after another is the same
                # trouble, and the other account has had its try.
                same = serve.slow_before is not None and now - serve.slow_before[0] < self.SLOW_SAME_SECONDS
                before = serve.slow_before[1] if same else {'tried': False, 'sources': set()}
                serve.slow = {'since': time.time(), 'percent': percent, 'tried': before['tried'],
                              'sources': before['sources'] | {src}}
                logger.warning(f"[SLOW] '{name}' is coming in slowly from the provider on source {src}: "
                               f"{percent}% of normal speed over the last {serve.pace.WINDOW}s")
            elif src not in serve.slow['sources']:
                serve.slow['sources'].add(src)
                logger.warning(f"[SLOW] '{name}' is coming in slowly on source {src} too ({percent}%): the channel "
                               f"itself is slow at the provider, not one account")
            serve.slow['percent'] = percent
        elif share >= 0.9:
            serve.slow_since = None
            if serve.slow is not None:
                mins = (time.time() - serve.slow['since']) / 60
                logger.info(f"[SLOW] '{name}' is back to normal speed on source {src} after {mins:.0f} min")
                serve.slow_before, serve.slow = (now, serve.slow), None

    SLOW_SAME_SECONDS = 600

    def _slow_switch_due(self, serve: ChannelServe) -> bool:
        """One other account is tried per slow spell, while someone is watching."""
        return (serve.slow is not None and not serve.slow['tried'] and serve.source is not None
                and (self._viewer_present(serve) or not self._emby_judges()))

    def _slow_status(self, serve: Optional[ChannelServe]) -> Optional[dict]:
        if serve is None or serve.slow is None:
            return None
        s = serve.slow
        return {'percent': s['percent'], 'since_epoch': int(s['since'] * 1000), 'tried': s['tried'],
                'everywhere': len(s['sources']) > 1}

    @staticmethod
    def _pick_variant(body: str, base: str) -> Optional[str]:
        """The best media playlist a master playlist names, or None when it must
        be left whole (its sound is a playlist of its own)."""
        best, best_rate, rate = None, -1, None
        for line in body.splitlines():
            line = line.strip()
            if line.startswith('#EXT-X-MEDIA:') and 'TYPE=AUDIO' in line and 'URI="' in line:
                return None
            if line.startswith('#EXT-X-STREAM-INF:'):
                m = re.search(r'(?<![\w-])BANDWIDTH=(\d+)', line)
                rate = int(m.group(1)) if m else 0
            elif line and not line.startswith('#') and rate is not None:
                if rate > best_rate:
                    best, best_rate = urllib.parse.urljoin(base, line), rate
                rate = None
        return best

    async def _rewrite_for(self, serve: ChannelServe, body: str, edge_url: str) -> str:
        serve.master = '#EXT-X-STREAM-INF' in body
        if not serve.master:
            first, durations, paths = self._media_info(body)
            if (serve.up_edge == edge_url and serve.up_seq is not None and serve.bridge is None
                    and serve.last_good_body and first < serve.up_seq <= first + len(durations)
                    and paths & serve.up_paths):
                # The same playlist, one step old (its servers do not always
                # agree). Taken for a restart, it would play the window again.
                logger.debug(f"[SERVE] '{serve.channel_name}' got an older copy of its playlist "
                             f"({serve.up_seq} -> {first}) - keeping the newer one")
                serve.out_time = utcnow()
                return serve.last_good_body
            if serve.up_edge != edge_url or serve.bridge is not None:
                serve.pace.reset()
            serve.up_edge, serve.up_paths = edge_url, paths
            self._judge_pace(serve, first, durations)
        fix = await self._needs_audio_fix(serve.channel_name, edge_url, body)
        if FailoverTuning.mark_feed_restarts and FailoverTuning.smooth_timestamps:
            # Numbering first: it decides which feed generation the segment
            # URLs belong to.
            body = self._continue_sequence(serve, body)
            return self._rewrite_playlist(body, edge_url, fix_audio=fix, serve=serve)
        body = self._rewrite_playlist(body, edge_url, fix_audio=fix)
        if FailoverTuning.mark_feed_restarts:
            body = self._continue_sequence(serve, body)
        return body

    def _new_feed_gen(self, serve: ChannelServe, prev: Optional[int]) -> None:
        gen = self._next_gen
        self._next_gen += 1
        serve.feed_gen = gen
        serve.ts_gens[gen] = {'prev': prev}
        if len(serve.ts_gens) > 4:
            # The newest feed that delivered anything stays, however old: the
            # next one's clock carries on from it.
            timed = max((g for g, v in serve.ts_gens.items() if v.get('end') is not None), default=None)
            for old in sorted(serve.ts_gens)[:-4]:
                if old != timed:
                    gone = serve.ts_gens.pop(old)
                    for v in serve.ts_gens.values():
                        if v.get('prev') == old:
                            v['prev'] = gone.get('prev')

    # A gap this long between playlists means a new ingest, not a restart.
    SEQ_RESET_SECONDS = 120

    def _continue_sequence(self, serve: ChannelServe, body: str) -> str:
        """
        Keep the media sequence counting up across a provider feed restart.

        A new provider session (another account, or a fresh token on the same
        one) starts its playlist again at sequence 0 with timestamps from 0.
        Emby 4.10 treats that as "media sequence restarted" and the viewer can
        see timestamps jump backwards, or a hardware transcode die when it
        reconfigures. Numbering the new segments after the last one we handed
        out, with #EXT-X-DISCONTINUITY before the first, is how HLS says
        "the stream changed here".
        """
        lines = body.split('\n')
        seq_i = None
        up = 0
        for i, l in enumerate(lines):
            if l.startswith('#EXT-X-MEDIA-SEQUENCE:'):
                try:
                    up = int(l.split(':', 1)[1].strip())
                except ValueError:
                    return body
                seq_i = i
                break
        segs = [i for i, l in enumerate(lines) if l.strip() and not l.startswith('#')]
        if not segs or '#EXT-X-STREAM-INF' in body or '#EXTINF' not in body:
            return body      # a master playlist, or nothing to number
        now = utcnow()
        src = serve.source.priority if serve.source else None
        if (serve.out_time is None or serve.up_seq is None
                or (now - serve.out_time).total_seconds() > self.SEQ_RESET_SECONDS):
            # First playlist of an ingest: pass the provider's numbers through.
            serve.seq_offset = 0
            serve.disc_at = None
            serve.bridge = None
            self._new_feed_gen(serve, None)
        elif serve.bridge is not None or up < serve.up_seq or src != serve.up_source:
            # Restart: carry on from the number after the last segment served.
            serve.seq_offset = serve.out_next - up
            serve.disc_at = up + serve.seq_offset
            serve.disc_count += 1
            serve.restarts += 1
            self._new_feed_gen(serve, serve.feed_gen)
            if serve.bridge is not None:
                # Back from the reconnecting card: live carries on from the
                # card's clock, after a marked break, numbered after it.
                serve.ts_gens[serve.feed_gen]['exact'] = True
                shown = time.monotonic() - serve.bridge['since']
                logger.info(f"[HOLD] '{serve.channel_name}' back to the live picture after "
                            f"{shown:.0f}s of the reconnecting card")
                serve.bridge = None
            logger.info(f"[SERVE] '{serve.channel_name}' provider feed restarted "
                        f"(sequence {serve.up_seq} -> {up}"
                        f"{'' if src == serve.up_source else f', source {serve.up_source} -> {src}'}) - "
                        f"continuing at {serve.disc_at} with a discontinuity")
        if serve.feed_gen is None:
            self._new_feed_gen(serve, None)
        serve.up_seq = up
        serve.up_source = src
        serve.out_time = now
        first = up + serve.seq_offset
        serve.out_next = first + len(segs)
        if serve.seq_offset == 0 and serve.disc_at is None:
            return body
        # Number of the segment carrying the tag, if it is still in the window.
        tagged = None
        if serve.disc_at is not None and first <= serve.disc_at < serve.out_next:
            k = serve.disc_at - first
            tagged = segs[k]
            # Put the tag above the segment's #EXTINF.
            floor = segs[k - 1] if k else -1
            for j in range(segs[k] - 1, floor, -1):
                if lines[j].startswith('#EXTINF'):
                    tagged = j
                    break
        dseq = serve.disc_count - (1 if tagged is not None else 0)
        for l in lines:
            if l.startswith('#EXT-X-DISCONTINUITY-SEQUENCE:'):
                try:
                    dseq += int(l.split(':', 1)[1].strip())   # the provider's own breaks
                except ValueError:
                    pass
        out = []
        for i, l in enumerate(lines):
            if l.startswith('#EXT-X-DISCONTINUITY-SEQUENCE'):
                continue
            if i == seq_i:
                out.append(f'#EXT-X-MEDIA-SEQUENCE:{first}')
                if dseq:
                    out.append(f'#EXT-X-DISCONTINUITY-SEQUENCE:{dseq}')
                continue
            if i == tagged:
                out.append('#EXT-X-DISCONTINUITY')
            out.append(l)
        if seq_i is None:
            out.insert(1, f'#EXT-X-MEDIA-SEQUENCE:{first}')
        return '\n'.join(out)

    # A new feed whose clock is within this many seconds of where the old one
    # stopped is left alone: it already carries on.
    SMOOTH_LEAVE_SECONDS = 10

    SEGMENT_TOTAL_SECONDS = 30

    async def _fetch_segment(self, url: str, channel: Optional[str]) -> Tuple[int, Optional[bytes]]:
        """
        Download one segment from the provider: (200, bytes), (status, None)
        for any other HTTP answer, or (0, None) when none came. A download
        that stalls for segment_stall_seconds is dropped and tried once more.
        """
        stall = FailoverTuning.segment_stall_seconds
        total = max(self.SEGMENT_TOTAL_SECONDS, FailoverTuning.playlist_timeout * 3)
        attempts = 2 if stall else 1
        who = f"'{channel}'" if channel else 'a channel'
        for attempt in range(1, attempts + 1):
            timeout = aiohttp.ClientTimeout(total=total, sock_connect=stall or None,
                                            sock_read=stall or None)
            began = time.monotonic()
            try:
                async with aiohttp.ClientSession(timeout=timeout,
                                                 headers={'User-Agent': self.PROVIDER_UA}) as session:
                    async with session.get(url, allow_redirects=True) as resp:
                        if resp.status != 200:
                            return resp.status, None
                        data = await resp.read()
                if attempt > 1:
                    logger.info(f"[SERVE] {who} segment arrived on the second try "
                                f"({time.monotonic() - began:.1f}s)")
                return 200, data
            except Exception as e:
                connect_timeout = (type(e).__name__ == 'ConnectionTimeoutError'
                                   or 'Connection timeout' in str(e))
                if isinstance(e, asyncio.TimeoutError) and connect_timeout:
                    why = f"could not connect within {stall:g}s"
                elif isinstance(e, asyncio.TimeoutError):
                    if stall and time.monotonic() - began < total - 0.5:
                        why = f"stalled (nothing sent for {stall:g}s)"
                    else:
                        why = f"timed out after {total:g}s"
                else:
                    why = self._no_answer_reason(e)
                if attempt < attempts:
                    logger.info(f"[SERVE] {who} segment download {why} - trying it again")
                else:
                    logger.warning(f"[SERVE] {who} segment download {why}"
                                   f"{' again' if attempts > 1 else ''} - the media server will ask for it again")
                    if channel:
                        self._note_segment_freeze(channel)
        return 0, None

    async def handle_segment(self, request: web.Request) -> web.StreamResponse:
        """
        A segment from the provider, passed through with its timestamps moved
        to carry on from the previous feed (and the audio label fixed when the
        channel needs it).
        """
        token = request.match_info.get('token', '')
        info = self._seg_info(token)
        if not info:
            state, text = self._open_token(token)
            if state == 'expired':
                return self._token_expired(text, None)
            return web.Response(status=404)
        url, channel, gen, fix_audio = info
        if url.startswith('bridge:'):
            data = self._card_segment(channel, url)
            if data is None:
                return web.Response(status=404)
            data = await self._smooth_segment(channel, gen, data)
            return web.Response(body=data, content_type='video/mp2t',
                                headers={'Cache-Control': 'no-store'})
        status, data = await self._fetch_segment(url, channel)
        if status != 200:
            return web.Response(status=status or 502)
        loop = asyncio.get_running_loop()
        if fix_audio:
            report, fixed = await loop.run_in_executor(None, AdtsRelabel.scan, data, True)
            if fixed is data and report['main'] and time.time() - self._audio_fix_warned > 60:
                self._audio_fix_warned = time.time()
                logger.warning(f"[AUDIO] a segment could not be safely relabeled "
                               f"({report['predicts']} predicted, {report['unknown']} unreadable "
                               f"of {report['frames']} frames) - sent unchanged")
            data = fixed
        data = await self._smooth_segment(channel, gen, data)
        serve = self.channel_serves.get(channel)
        if serve is not None and not serve.start_noted:
            serve.start_noted = True
            took = time.monotonic() - serve.opened
            if took <= self.STARTUP_MAX_SECONDS:
                self._note_play('start', serve, round(took, 2))
        return web.Response(body=data, content_type='video/mp2t',
                            headers={'Cache-Control': 'no-store'})

    # A first segment later than this after press play is a resumed or
    # orphaned ingest, not a start-up time worth counting.
    STARTUP_MAX_SECONDS = 120

    async def _smooth_segment(self, channel: str, gen: int, data: bytes) -> bytes:
        serve = self.channel_serves.get(channel)
        g = serve.ts_gens.get(gen) if serve else None
        if g is None:
            return data
        if (FailoverTuning.hold_card and not g.get('bridge') and serve.card_key is None
                and not serve.card_probe):
            serve.card_probe = True
            self._spawn(self._prepare_card(serve, data))
        loop = asyncio.get_running_loop()
        first, last, step = await loop.run_in_executor(None, TsTime.scan, data)
        if first is None:
            return data
        w, half = TsTime.WRAP, TsTime.WRAP // 2
        if 'offset' not in g:
            offset = 0
            prev = serve.ts_gens.get(g['prev']) if g.get('prev') is not None else None
            exact = g.get('exact')
            while prev and prev.get('end') is None:
                # A feed that never delivered a segment (refused at once, then
                # another account): carry on from the one before it.
                exact = exact or prev.get('exact')
                prev = serve.ts_gens.get(prev['prev']) if prev.get('prev') is not None else None
            if prev and prev.get('end') is not None:
                gap = (prev['end'] - first + half) % w - half
                if exact:
                    # Into or out of the reconnecting card: always carry on
                    # exactly, however close the two clocks happen to be.
                    offset = gap % w
                elif abs(gap) > self.SMOOTH_LEAVE_SECONDS * 90000:
                    offset = gap % w
                    sign = '+' if gap > 0 else '-'
                    logger.info(f"[SERVE] '{channel}' new feed's clock starts "
                                f"{timedelta(seconds=round(abs(gap) / 90000))} "
                                f"{'behind' if gap > 0 else 'ahead of'} the old one - shifting it "
                                f"{sign}{timedelta(seconds=round(abs(gap) / 90000))} so players see no jump")
            g['offset'] = offset
        offset = g['offset']
        if offset:
            data = await loop.run_in_executor(None, TsTime.shift, data, offset)
        end = (last + offset + (step or 3003)) % w
        if g.get('end') is None or (end - g['end']) % w < half:
            g['end'] = end
        return data

    async def handle_aac_segment(self, request: web.Request) -> web.StreamResponse:
        """A segment from the provider, passed through with its audio label fixed."""
        state, url = self._open_token(request.match_info.get('token', ''))
        if state == 'expired':
            return self._token_expired(None, None)
        if state != 'ok' or not url:
            return web.Response(status=404)
        status, data = await self._fetch_segment(url, None)
        if status != 200:
            # Refusals pass through untouched: the media server reacts to
            # them exactly as it would going direct.
            return web.Response(status=status or 502)
        loop = asyncio.get_running_loop()
        report, fixed = await loop.run_in_executor(None, AdtsRelabel.scan, data, True)
        if fixed is data and report['main'] and time.time() - self._audio_fix_warned > 60:
            # This segment did use a Main-only feature (or could not be read):
            # send it unchanged rather than risk corrupting the audio.
            self._audio_fix_warned = time.time()
            logger.warning(f"[AUDIO] a segment could not be safely relabeled "
                           f"({report['predicts']} predicted, {report['unknown']} unreadable "
                           f"of {report['frames']} frames) - sent unchanged")
        return web.Response(body=fixed, content_type='video/mp2t',
                            headers={'Cache-Control': 'no-store'})

    def _is_playlist_ok(self, status: int, body: Optional[str]) -> bool:
        return status == 200 and bool(body) and '#EXTM3U' in body

    @staticmethod
    def _classify_fetch(status: int, body: Optional[str]) -> str:
        """Meaning of a failed media playlist fetch (see ProviderResponses)."""
        if 200 <= status < 300:
            return ProviderResponses.classify_body(body)
        return ProviderResponses.classify(status)
    
    def _rotate_serve_source(self, serve: ChannelServe,
                             new: Optional[SourceStatus] = None,
                             tag: str = 'ROTATE') -> Optional[SourceStatus]:
        """
        Move a channel to a different account and update the stream bookkeeping.

        Pass `new` to commit to an account already chosen and verified (the
        make-before-break path); otherwise the next rested account is picked.
        Returns None, taking nothing, for a serve that has been ended.
        """
        if serve.ended:
            return None
        old = serve.source
        if new is None:
            exclude = {old.priority} if old else set()
            new = self._get_next_available_source(exclude_priorities=exclude)
            if not new:
                new = self._get_next_available_source()
            if not new:
                return None
        
        stream_key = serve.stream_key
        if old is not None and old is not new:
            self._note_play('switch', serve)
        if old is not None and old is not new and stream_key:
            old.remove_stream(stream_key)
        
        serve.source = new
        serve.edge_url = None
        serve.attempts_on_source = 0
        serve.refusal_refreshed_at = None
        serve.rotations += 1
        serve.last_rotation = utcnow()
        serve.source_since = utcnow()
        
        if stream_key:
            self.stream_source_map[stream_key] = new.priority
            self.stream_assign_time[stream_key] = utcnow()
            if stream_key in self.active_streams:
                stream = self.active_streams[stream_key]
                stream.source = new
                new.active_streams[stream_key] = stream
        
        logger.warning(f"[{tag}] '{serve.channel_name}' switched "
                      f"{('source ' + str(old.priority)) if old else 'no source'} -> "
                      f"source {new.priority} mid-stream (rotation #{serve.rotations})")
        return new
    
    async def _get_playlist_body(self, serve: ChannelServe) -> Optional[str]:
        """
        Produce a valid playlist for this channel, rotating accounts as needed.
        
        Order of escalation on failure:
          1. retry the same resolved URL (absorbs one-off blips)
          2. re-resolve on the same account (fresh token)
          3. rotate to a rested account

        Rotation is rate limited two ways: at most rotation_max_per_request
        accounts are tried in one reload, and a channel will not rotate again
        within rotation_min_interval. When those limits bite we return None and
        the caller serves the last good playlist, which keeps ffmpeg alive and
        gives us another go on the next reload ~10s later. Sweeping every
        account on every failed reload is what turned one 403 into a 27-rotation
        storm and a wall of HTTP 888 from the provider.

        A 4xx returned to the caller is exactly the error that kills ffmpeg, so
        it must never be passed through.
        """
        rotations_here = 0
        # These describe THIS round only.
        serve.saw_refusal = False
        serve.saw_hang = False
        
        # During an IP-level refusal, stop hitting the portal. The cached edge
        # URL may still work (segment/playlist fetches on the edge node were
        # generally fine even while the portal refused), so try that; otherwise
        # bail out and let the caller serve the last good playlist.
        if self._in_portal_backoff():
            if serve.edge_url:
                status, body = await self._fetch_playlist(serve.edge_url, serve.source, serve.channel_name)
                if self._is_playlist_ok(status, body):
                    rewritten = await self._rewrite_for(serve, body, serve.edge_url)
                    serve.record_good(rewritten)
                    return rewritten
                # That fetch was this reload's one request to the provider.
                return None
            return await self._hold_probe(serve)
        
        def may_rotate() -> bool:
            if self._in_portal_backoff():
                return False
            if rotations_here >= FailoverTuning.rotation_max_per_request:
                return False
            # The minimum interval stops the proxy rotating away from accounts
            # that are merely slow, and stops a sweep across every account. It
            # must not apply when the account we are on has actively REFUSED:
            # that account is dead, and waiting out the interval just ends the
            # stream. On 2026-12-01 20:16 Discovery rotated to source 1, source
            # 1 refused 13s later, the interval blocked any further attempt,
            # and Jim's stream was ended with 7 of 9 accounts never tried. The
            # sweep is still bounded: failure_probe_accounts per reload, and
            # the portal backoff stops it after a few distinct refusals.
            if serve.last_rotation is not None and not serve.saw_refusal:
                since = (utcnow() - serve.last_rotation).total_seconds()
                if since < FailoverTuning.rotation_min_interval:
                    return False
            return True
        
        attempts = max(1, len(self.sources))
        for _ in range(attempts):
            if serve.source is None:
                if serve.ended:
                    # Ended (ENDLIST) while this reload was waiting: taking an
                    # account now would reserve it for a serve nobody owns.
                    return None
                if self._rotate_serve_source(serve) is None:
                    return None
                rotations_here += 1
            
            if not serve.edge_url:
                serve.edge_url = await self._resolve_edge_url(serve.channel_name,
                                                              serve.source, serve)
                if not serve.edge_url:
                    serve.attempts_on_source += 1
                    serve.total_failures += 1
                    # The portal just refused this account. Asking it again in
                    # the same request is a wasted portal call, and the loop
                    # used to do exactly that before moving on - two requests
                    # for one account, which is how a single tune-in produced
                    # four 888s in under a second on 2026-09-23.
                    if not may_rotate():
                        return None
                    return await self._failover_probe(serve)
            
            status, body = await self._fetch_playlist(serve.edge_url, serve.source, serve.channel_name)
            if self._is_playlist_ok(status, body):
                self.edge_refusals.clear()
                rewritten = await self._rewrite_for(serve, body, serve.edge_url)
                serve.record_good(rewritten)
                return rewritten
            
            serve.total_failures += 1
            serve.attempts_on_source += 1
            meaning = self._classify_fetch(status, body)
            if status:
                logger.info(f"[SERVE] '{serve.channel_name}' source "
                           f"{serve.source.priority if serve.source else '?'} returned "
                           f"HTTP {status} ({ProviderResponses.MEANINGS[meaning]}, "
                           f"attempt {serve.attempts_on_source})")
            else:
                logger.info(f"[SERVE] '{serve.channel_name}' source "
                           f"{serve.source.priority if serve.source else '?'} got "
                           f"{self._fetch_outcome(0, serve.edge_url)} "
                           f"(attempt {serve.attempts_on_source})")
            if meaning == 'rate_limit':
                # Asking too often, not refused: back off. No quick retries, no
                # fresh token from the portal, and nothing that counts as a
                # refusal - the last good playlist carries the viewer meanwhile.
                if serve.source is not None:
                    self._record_portal_failure(serve.source.priority, rate_limited=True,
                                                status=status)
                serve.last_failure_refused = False
                return None

            if meaning in ('hang', 'provider_error'):
                # A hang, not a refusal. Retrying the same URL just burns
                # another full timeout, and the wait is what viewers feel.
                serve.last_failure_refused = False
                serve.saw_hang = True
                if serve.source is not None:
                    self._record_portal_failure(serve.source.priority, transport=True)
            else:
                # The account answered and said no: its segment URLs are dead
                # too, so a stale playlist would only starve the ingest.
                serve.last_failure_refused = True
                serve.saw_refusal = True
                # quick retries on the same URL first
                for _ in range(FailoverTuning.playlist_fetch_retries):
                    status, body = await self._fetch_playlist(serve.edge_url, serve.source, serve.channel_name)
                    if self._is_playlist_ok(status, body):
                        self.edge_refusals.clear()
                        rewritten = await self._rewrite_for(serve, body, serve.edge_url)
                        serve.record_good(rewritten)
                        return rewritten
                    serve.total_failures += 1
                if serve.source is not None:
                    self._record_edge_refusal(serve.source.priority, serve.channel_name, status)
            
            if serve.attempts_on_source >= FailoverTuning.playlist_rotate_after:
                if not may_rotate():
                    return None
                return await self._failover_probe(serve)
            if meaning not in ('hang', 'provider_error'):
                # Refused. A fresh token restarts the feed, so if this account
                # already needed one for a refusal recently, move instead.
                now = utcnow()
                window = FailoverTuning.refusal_repeat_minutes * 60
                last = serve.refusal_refreshed_at
                if (window > 0 and last is not None
                        and (now - last).total_seconds() <= window
                        and may_rotate()):
                    logger.info(f"[SERVE] '{serve.channel_name}' source "
                               f"{serve.source.priority if serve.source else '?'} refused again "
                               f"{(now - last).total_seconds() / 60:.0f} min after a fresh token - "
                               f"moving to another account")
                    body = await self._failover_probe(serve)
                    if body is not None:
                        return body
                serve.refusal_refreshed_at = now
            # same account, fresh token
            serve.edge_url = None
        
        return None
    
    # --- The reconnecting card (hold_card) -------------------------------------
    def _spawn(self, coro) -> asyncio.Task:
        """Start background work the app keeps hold of, so shutdown can end it."""
        task = asyncio.create_task(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return task

    async def stop_background(self, timeout: float = 3):
        """
        End everything _spawn started, before the event loop closes. The loop
        cancels every task at once, its own included, and one that is just then
        starting ffmpeg never finishes: the app would hang instead of exiting.
        """
        tasks = [t for t in self._background if not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=timeout)

    async def _prepare_card(self, serve: ChannelServe, data: bytes):
        """Read a channel's format from its first segment and have a card made
        to match it, in the background, so it is ready before any hold."""
        try:
            fmt = await probe_card_format(data)
        except Exception as e:
            logger.debug(f"[CARD] '{serve.channel_name}' format not read: {_err(e)}")
            fmt = None
        if fmt is None:
            serve.card_key = ''
            logger.info(f"[CARD] '{serve.channel_name}' - no reconnecting card can match this "
                        f"channel's video; a hold keeps the last picture")
            return
        serve.card_key = fmt.key
        if fmt.key in self.bridge_cards or fmt.key in self._bridge_builds:
            return
        self.card_formats[fmt.key] = fmt
        self._start_card_build(fmt, serve.channel_name)

    def _card_master(self) -> Path:
        """What cards are made from: the uploaded card if there is one, else the
        default. The default ships a 60 fps master; an upload uses its preview."""
        folder, _ = self._video_folder(CARD_VIDEO)
        master = folder / 'master.mp4'
        return master if master.is_file() else folder / 'preview.mp4'

    def _start_card_build(self, fmt: 'CardFormat', channel_name: str):
        master = self._card_master()
        gen = self._card_gen

        async def build():
            try:
                if not master.is_file():
                    raise VideoError('The reconnecting card video is missing')
                card = await build_bridge_card(master, fmt)
                logger.info(f"[CARD] reconnecting card ready for {fmt.describe()} "
                            f"(first needed by '{channel_name}')")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                card = None
                logger.warning(f"[CARD] no reconnecting card for {fmt.describe()}: {_err(e)}")
            if gen != self._card_gen:
                return                  # the card video changed while this was made
            self.bridge_cards[fmt.key] = card
            while len(self.bridge_cards) > ProxyBridge.CACHE:
                self.bridge_cards.popitem(last=False)
            self._bridge_builds.pop(fmt.key, None)
        self._bridge_builds[fmt.key] = self._spawn(build())

    def _remake_cards(self):
        """The card video changed: make every channel format's card again from
        it. A hold showing the old card keeps it until the hold ends."""
        self._card_gen += 1
        for task in self._bridge_builds.values():
            task.cancel()
        self._bridge_builds.clear()
        keys = list(self.bridge_cards)
        self.bridge_cards.clear()
        for key in keys:
            fmt = self.card_formats.get(key)
            if fmt is not None:
                self._start_card_build(fmt, 'the new card video')
        if keys:
            logger.info(f"[CARD] remaking {len(keys)} reconnecting card(s) from the new video")

    def _bridge_card(self, serve: ChannelServe) -> Optional['LoopVideo']:
        return self.bridge_cards.get(serve.card_key) if serve.card_key else None

    def _card_segment(self, channel: str, url: str) -> Optional[bytes]:
        try:
            _, key, n = url.split(':', 2)
            n = int(n)
        except ValueError:
            return None
        serve = self.channel_serves.get(channel)
        card = None
        if serve is not None and serve.bridge is not None and serve.bridge['key'] == key:
            card = serve.bridge['card']
        if card is None:
            card = self.bridge_cards.get(key)
        if card is None or n < 0 or n > 100000:
            return None
        return card.segment(n)

    def _bridge_body(self, serve: ChannelServe) -> Optional[str]:
        """The playlist for a channel on hold: the live window, a marked break,
        then card segments added in real time. None when there is no card."""
        if not (FailoverTuning.hold_card and FailoverTuning.mark_feed_restarts
                and FailoverTuning.smooth_timestamps):
            return None
        if serve.refusal_hold_since is None or serve.ended:
            return None
        b = serve.bridge
        if b is None:
            card = self._bridge_card(serve)
            if (card is None or not serve.last_good_body or serve.out_next is None
                    or serve.feed_gen is None):
                return None
            self._new_feed_gen(serve, serve.feed_gen)
            serve.ts_gens[serve.feed_gen].update(exact=True, bridge=True)
            serve.disc_count += 1
            b = serve.bridge = {'gen': serve.feed_gen, 'first': serve.out_next, 'since': time.monotonic(),
                                'card': card, 'key': serve.card_key, 'live': serve.last_good_body,
                                'shown': 0, 'urls': {}}
            logger.info(f"[HOLD] '{serve.channel_name}' showing the reconnecting card instead "
                        f"of a frozen picture")
            self._note_play('hold', serve)
        card = b['card']
        step = card.loop_seconds / card.count
        n = max(b['shown'], int((time.monotonic() - b['since']) / step) + ProxyBridge.LEAD)
        b['shown'] = n
        serve.out_next = b['first'] + n
        serve.out_time = utcnow()
        return self._bridge_playlist(serve, b, n)

    def _bridge_playlist(self, serve: ChannelServe, b: dict, n: int) -> str:
        header: Dict[str, str] = {}
        entries: List[List[str]] = []
        pending: List[str] = []
        for line in b['live'].splitlines():
            line = line.strip()
            if not line or line == '#EXTM3U' or line.startswith('#EXT-X-ENDLIST'):
                continue
            tag = line.split(':', 1)[0]
            if tag in ('#EXT-X-VERSION', '#EXT-X-TARGETDURATION', '#EXT-X-MEDIA-SEQUENCE',
                       '#EXT-X-DISCONTINUITY-SEQUENCE', '#EXT-X-PLAYLIST-TYPE', '#EXT-X-ALLOW-CACHE',
                       '#EXT-X-INDEPENDENT-SEGMENTS'):
                header[tag] = line.split(':', 1)[1] if ':' in line else ''
                continue
            pending.append(line)
            if not line.startswith('#'):
                entries.append(pending)
                pending = []
        card = b['card']
        for i in range(n):
            url = b['urls'].get(i)
            if url is None:
                token = self._seg_token(f"bridge:{b['key']}:{i}", serve.channel_name, b['gen'], False)
                url = b['urls'][i] = f"/seg/{token}.ts"
            entries.append((['#EXT-X-DISCONTINUITY'] if i == 0 else [])
                           + [f'#EXTINF:{card.durations[i % card.count]:.3f},', url])
        for old in [k for k in b['urls'] if k < n - 2 * ProxyBridge.WINDOW]:
            del b['urls'][old]

        def num(tag, default=0):
            try:
                return int(header.get(tag, default))
            except ValueError:
                return default
        seq, dseq = num('#EXT-X-MEDIA-SEQUENCE'), num('#EXT-X-DISCONTINUITY-SEQUENCE')
        window = max(ProxyBridge.WINDOW, len(entries) - n)
        if len(entries) > window:
            gone = entries[:len(entries) - window]
            seq += len(gone)
            dseq += sum('#EXT-X-DISCONTINUITY' in e for e in gone)
            entries = entries[len(gone):]
        target = max(num('#EXT-X-TARGETDURATION', 1), int(-(-max(card.durations) // 1)))
        out = ['#EXTM3U', f"#EXT-X-VERSION:{header.get('#EXT-X-VERSION', '3')}",
               f'#EXT-X-TARGETDURATION:{target}', f'#EXT-X-MEDIA-SEQUENCE:{seq}']
        if dseq:
            out.append(f'#EXT-X-DISCONTINUITY-SEQUENCE:{dseq}')
        for e in entries:
            out.extend(e)
        return '\n'.join(out) + '\n'

    async def _hold_probe(self, serve: ChannelServe) -> Optional[str]:
        """
        A channel someone is watching is on hold and the portal is paused.
        Ask its own account for a fresh playlist now and then rather than
        waiting out the whole pause: one request per hold_probe_seconds per
        held channel. A rate limit is never probed this way; it has its own
        single trial request.
        """
        if (serve.refusal_hold_since is None or serve.source is None or serve.ended
                or self.portal_rate_limited):
            return None
        now = utcnow()
        if (serve.hold_probe_at is not None and
                (now - serve.hold_probe_at).total_seconds() < FailoverTuning.hold_probe_seconds):
            return None
        serve.hold_probe_at = now
        # An answer from the portal alone does not end the pause: the edge
        # may still be refusing. Only a playlist that loads does.
        edge = await self._resolve_edge_url(serve.channel_name, serve.source, serve,
                                            note_success=False)
        if not edge:
            return None
        status, body = await self._fetch_playlist(edge, serve.source, serve.channel_name)
        if not self._is_playlist_ok(status, body):
            return None
        # Answered: the provider is back, so the pause is over for everyone.
        self._clear_portal_backoff()
        logger.info(f"[HOLD] '{serve.channel_name}' asked source {serve.source.priority} "
                    f"during the pause and it answered - resuming early")
        self.edge_refusals.clear()
        serve.edge_url = edge
        rewritten = await self._rewrite_for(serve, body, edge)
        serve.record_good(rewritten)
        return rewritten

    async def _failover_probe(self, serve: ChannelServe) -> Optional[str]:
        """
        The serving account has failed: find one that works, right now.

        Candidates are resolved and fetched one at a time and the first that
        actually returns a playlist wins. Each refusal feeds the portal backoff
        detector, so if several distinct accounts refuse in a row this stops and
        the caller serves the last good playlist, exactly as before. What this
        avoids is committing to one untested candidate and, when it turns out
        to be bad, being stuck on it for rotation_min_interval while the
        viewer's buffer drains.
        """
        tried = {serve.source.priority} if serve.source else set()
        for _ in range(max(1, FailoverTuning.failure_probe_accounts)):
            if self._in_portal_backoff():
                return None
            cand = self._get_next_available_source(exclude_priorities=tried)
            if cand is None or cand.priority in tried:
                return None             # nothing left that was not asked already
            tried.add(cand.priority)
            cand.reserved_by = serve
            try:
                body = await self._try_candidate(serve, cand)
            finally:
                if cand.reserved_by is serve:
                    cand.reserved_by = None
            if body is not None:
                return body
        return None

    async def _try_candidate(self, serve: ChannelServe, cand: SourceStatus) -> Optional[str]:
        """Ask one account for the channel and move to it if it answers with a playlist."""
        edge = await self._resolve_edge_url(serve.channel_name, cand, serve)
        if not edge:
            return None
        status, body = await self._fetch_playlist(edge, cand, serve.channel_name)
        if not self._is_playlist_ok(status, body):
            meaning = self._classify_fetch(status, body)
            if meaning == 'rate_limit':
                # Every other account shares our IP: asking them is more of
                # what the provider just told us to stop.
                self._record_portal_failure(cand.priority, rate_limited=True, status=status)
                return None
            if meaning not in ('hang', 'provider_error'):
                self._record_edge_refusal(cand.priority, serve.channel_name, status)
            logger.info(f"[SERVE] '{serve.channel_name}' candidate source "
                       f"{cand.priority} {'returned ' if status else 'got '}"
                       f"{self._fetch_outcome(status, edge)} - trying next")
            return None
        self.edge_refusals.clear()
        if self._rotate_serve_source(serve, new=cand) is None:
            return None                 # ended while it was being checked
        serve.edge_url = edge
        rewritten = await self._rewrite_for(serve, body, edge)
        serve.record_good(rewritten)
        return rewritten
    
    async def _try_switch_source(self, serve: ChannelServe, reason: str,
                                 tag: str) -> Optional[str]:
        """
        Make-before-break account switch for a channel that is still WORKING.

        Unlike failure rotation, the current account is serving playlists
        fine, so there is no reason to let go of it on a gamble. A candidate is
        resolved and its playlist fetched first; only if that succeeds do we
        commit. A failed attempt leaves the stream exactly where it was and
        waits a few minutes before trying again.

        Returns the new rewritten playlist on success, None if nothing changed.
        """
        now = utcnow()
        if self.portal_rate_limited:
            # Don't spend the one trial request on a switch nobody is waiting
            # for - a viewer trying to start a channel should get it.
            return None
        if self._in_portal_backoff():
            return None
        if serve.next_switch_attempt and now < serve.next_switch_attempt:
            return None
        if serve.last_rotation is not None:
            if (now - serve.last_rotation).total_seconds() < FailoverTuning.rotation_min_interval:
                return None
        
        exclude = {serve.source.priority} if serve.source else set()
        candidate = self._get_next_available_source(exclude_priorities=exclude)
        if candidate is None:
            return None
        
        candidate.reserved_by = serve
        try:
            edge = await self._resolve_edge_url(serve.channel_name, candidate)
            if edge:
                status, body = await self._fetch_playlist(edge, candidate, serve.channel_name)
                if not self._is_playlist_ok(status, body) and self._classify_fetch(status, body) == 'rate_limit':
                    self._record_portal_failure(candidate.priority, rate_limited=True, status=status)
                if self._is_playlist_ok(status, body):
                    if self._rotate_serve_source(serve, new=candidate, tag=tag) is None:
                        return None             # ended while it was being checked
                    serve.edge_url = edge
                    rewritten = await self._rewrite_for(serve, body, edge)
                    serve.record_good(rewritten)
                    logger.info(f"[{tag}] '{serve.channel_name}' reason: {reason}")
                    return rewritten
        finally:
            if candidate.reserved_by is serve:
                candidate.reserved_by = None
        
        logger.info(f"[{tag}] '{serve.channel_name}' wanted to move off source "
                   f"{serve.source.priority if serve.source else '?'} ({reason}) but "
                   f"candidate source {candidate.priority} did not respond - staying put")
        serve.next_switch_attempt = now + timedelta(minutes=5)
        return None
    
    def _viewer_present(self, serve: ChannelServe) -> bool:
        """
        True if Emby confirmed someone watching this channel very recently.

        Uses Emby's own confirmation time, never proxy traffic: in serve mode
        ffmpeg reloads constantly whether or not anyone is watching. A client
        stuck on a spinner still shows in Emby's sessions, so a starving viewer
        counts as present, which is exactly the case we want to catch.
        """
        stream = self.active_streams.get(serve.stream_key) if serve.stream_key else None
        if stream is None or stream.state != StreamState.PLAYING:
            return False
        if stream.last_emby_confirm is None:
            return False
        age = (utcnow() - stream.last_emby_confirm).total_seconds()
        return age <= FailoverTuning.poll_interval * 3
    
    @staticmethod
    def _kept_alive(serve: ChannelServe):
        """The old playlist was handed out again: the player is still here, so
        what comes next continues its numbering instead of starting over."""
        if serve.out_time is not None:
            serve.out_time = utcnow()

    START_WAIT_SECONDS = 20       # a second request waits this long for a channel that is starting

    async def _serve_channel_playlist(self, channel_name: str, request: web.Request,
                                      stream_key: str = '') -> web.Response:
        """Handle one playlist request with the proxy in the path."""
        serve = self.channel_serves.get(channel_name)
        if serve is None:
            serve = ChannelServe(channel_name)
            self.channel_serves[channel_name] = serve
        
        now = utcnow()
        gap = (now - serve.last_request).total_seconds() if serve.last_request else None
        serve.last_request = now
        
        body = None
        # Emby can have several ingests on one channel, so reloads arrive
        # concurrently. Serialise them: without this, two that land together on
        # a failed account each run their own probe and rotate the channel
        # twice. A request that had to wait reuses what the other just fetched.
        contended = serve.lock.locked()
        # Wait only briefly. If another reload is stuck in a chain of upstream
        # timeouts it can hold this for a long time, and queueing every other
        # ingest behind it turns one slow tune-in into several.
        try:
            await asyncio.wait_for(serve.lock.acquire(),
                                   timeout=FailoverTuning.lock_wait_seconds)
            holding = True
        except asyncio.TimeoutError:
            holding = False
            if serve.last_good_body or serve.bridge is not None:
                logger.info(f"[SERVE] '{channel_name}' another reload is still working - "
                           f"serving the last good playlist rather than queueing")
            else:
                # Still starting: there is nothing to serve yet, so wait for
                # the request that is bringing the channel up.
                try:
                    await asyncio.wait_for(serve.lock.acquire(), timeout=self.START_WAIT_SECONDS)
                    holding = True
                except asyncio.TimeoutError:
                    pass
        try:
            if not holding:
                # The request holding the lock decides what this channel's state
                # is; this one only passes on what there is.
                body = (self._bridge_body(serve) if serve.bridge is not None else None) or serve.last_good_body
            elif (contended and serve.last_good_body
                    and serve.stale_seconds() <= FailoverTuning.request_coalesce_seconds):
                body = serve.last_good_body
            else:
                # Starvation: reloads normally arrive every ~target duration. A
                # long gap while someone is still watching can mean ffmpeg spent
                # that time stuck downloading a segment. Note an ingest running
                # behind the live edge also pulls several segments from one
                # playlist and reloads late, which is why the threshold is
                # generous. The viewer check keeps a new tune-in after a long
                # idle from being mistaken for starvation.
                if (gap is not None and serve.source is not None
                        and gap >= FailoverTuning.starvation_gap_seconds
                        and self._viewer_present(serve)):
                    logger.warning(f"[STARVE] '{channel_name}' reload gap {gap:.0f}s on source "
                                  f"{serve.source.priority} - segment data is arriving too slowly")
                    body = await self._try_switch_source(
                        serve, f"reload gap {gap:.0f}s", tag='STARVE')
                
                # The feed answers but brings too little video: see whether
                # another account does better, once.
                if body is None and self._slow_switch_due(serve):
                    waited = serve.next_switch_attempt
                    body = await self._try_switch_source(
                        serve, f"only {serve.slow['percent']}% of normal speed", tag='SLOW')
                    if serve.slow is not None and (body is not None or serve.next_switch_attempt != waited):
                        serve.slow['tried'] = True

                # Proactive: move off an account before it has been on one too long.
                if (body is None and serve.source is not None
                        and FailoverTuning.proactive_rotate_minutes > 0):
                    held = (now - serve.source_since).total_seconds()
                    if held >= FailoverTuning.proactive_rotate_minutes * 60:
                        body = await self._try_switch_source(
                            serve, f"{held / 60:.0f} min on one account", tag='REFRESH')
                
                if body is None:
                    body = await self._get_playlist_body(serve)
        finally:
            if holding:
                serve.lock.release()

        if serve.ended:
            # Ended by another request while this reload ran. If that request
            # found nothing to play and put its viewer on an outage video,
            # this one (another ingest of the same channel) gets it too.
            # Otherwise the ingest is being stopped already: say so without
            # counting a failure or touching whatever serve the channel has now.
            key = stream_key or serve.stream_key or channel_name
            mine = self.loop_viewers.get(key)
            if mine is not None:
                self._drop_stream_key(key)
                return self._loop_response(mine, request)
            other = next((v for v in self.loop_viewers.values()
                          if v.channel == channel_name
                          and time.monotonic() - v.started < 30), None)
            if other is not None:
                self._drop_stream_key(key)
                return self._start_loop(key, channel_name, other.kind, request)
            return web.Response(
                text=self.ENDLIST_PLAYLIST,
                content_type='application/vnd.apple.mpegurl',
                headers={'Cache-Control': 'no-cache, no-store, must-revalidate'})
        
        if not holding:
            if body is None:
                logger.info(f"[SERVE] '{channel_name}' is still starting - asking the player to try again")
                return web.Response(text="Still starting - try again", status=503, headers={'Retry-After': '2'})
            self._kept_alive(serve)
            return web.Response(text=body, content_type='application/vnd.apple.mpegurl',
                                headers={'Cache-Control': 'no-cache, no-store, must-revalidate'})

        # Did we get a FRESH playlist, or are we about to fall back to the last
        # good one? Serving a stale playlist is not evidence the channel is
        # healthy, and treating it as such reset the failure count so a dead
        # channel could never reach serve_down_after.
        fresh = body is not None
        
        if body is None:
            # Never hand ffmpeg a 4xx - it treats one as fatal on a playlist
            # reload and exits. A slightly stale playlist keeps it alive and
            # reloading, which gives us another chance on the next request.
            #
            # But only when the failure was a HANG. If the account was REFUSED,
            # the segment URLs inside that playlist are refused too: ffmpeg
            # reloads it contentedly, gets no data, and the viewer watches a
            # frozen progress bar until the buffer drains. Better to say so.
            # A refusal means the segments in that playlist are refused too, so
            # it is poison however fresh it is. A hang means the account never
            # answered, which tells us nothing about the segments - and those
            # often keep working - so ride it out for much longer.
            stale_limit = (FailoverTuning.playlist_stale_seconds
                           if serve.last_failure_refused
                           else FailoverTuning.playlist_stale_seconds_hang)
            usable = (serve.last_good_body
                      and not serve.last_failure_refused
                      and serve.bridge is None
                      and serve.stale_seconds() <= stale_limit)
            if usable:
                logger.warning(f"[SERVE] '{channel_name}' all sources failing - serving last "
                              f"good playlist ({serve.stale_seconds():.0f}s old)")
                body = serve.last_good_body
            else:
                serve.failed_rounds += 1
                on_hold = False
                refused = (serve.saw_refusal or serve.last_failure_refused
                           or serve.refusal_hold_since is not None)
                # A first tune-in that met a refusal burst: the channel is not at
                # fault, the provider is refusing everyone for a moment. Show the
                # reconnecting card and tune in again when the pause ends
                # (FIGHT NETWORK got the channel-down video that way on 2026-12-17).
                # Once per channel in BURST_WAIT_SECONDS: a channel that meets a
                # burst again right after is treated as failing, so a channel
                # every account refuses still reaches the channel-down video.
                burst = (not serve.last_good_body and not self.provider_down()
                         and self._refusal_burst_pause() and CARD_VIDEO in self.loop_videos
                         and (self._burst_waited(channel_name) is None
                              or self._burst_waits[channel_name][2] == self.portal_backoff_until))
                if (serve.last_good_body and refused
                        and FailoverTuning.refusal_hold_seconds > 0):
                    now_h = utcnow()
                    if serve.refusal_hold_since is None:
                        serve.refusal_hold_since = now_h
                        self._note_play('hold', serve)
                        logger.warning(f"[HOLD] '{channel_name}' refused on every account "
                                      f"tried - holding the stream for up to "
                                      f"{FailoverTuning.refusal_hold_seconds}s to see if "
                                      f"the provider lets up")
                    held = (now_h - serve.refusal_hold_since).total_seconds()
                    on_hold = held < FailoverTuning.refusal_hold_seconds
                    if not on_hold:
                        logger.warning(f"[HOLD] '{channel_name}' still refused after "
                                      f"{held:.0f}s - giving up")
                if on_hold:
                    # Do not count these toward marking the channel down: a
                    # down mark makes the gate end this very stream, which is
                    # exactly what the hold is trying to avoid. The card,
                    # when there is one, keeps the picture moving meanwhile.
                    body = self._bridge_body(serve) or serve.last_good_body
                elif not burst and not (serve.saw_hang and not serve.saw_refusal):
                    # A hang is evidence about the PORTAL, not the channel, and
                    # counting hangs marked NFL NETWORK down at 11:40 on
                    # 2026-10-04 only to restore it 48s later. Anything else -
                    # a refusal, or a round that never got to ask because we
                    # were already backing off - still counts.
                    self._record_serve_failure(channel_name)
                if on_hold:
                    pass
                elif (serve.last_good_body
                        and serve.failed_rounds <= FailoverTuning.endlist_grace_rounds):
                    # First failing reload. Ending the ingest here is harsh: a
                    # 27-second-old MSNBC ingest was killed by one bad round on
                    # 2026-10-05 17:13 and the channel was fine a minute later.
                    # Serve what we have and let the next reload (~10s) decide.
                    # The segments may well be dead, so the viewer may see a
                    # brief stall - that beats a restart from scratch.
                    logger.warning(f"[SERVE] '{channel_name}' first failing reload - serving "
                                  f"the last good playlist once more before ending it")
                    body = serve.last_good_body
                elif serve.last_good_body:
                    # This ingest is mid-flight. A redirect to the placeholder
                    # is no use to it: the placeholder is a finished VOD
                    # playlist, and an ffmpeg already running a live stream
                    # just sits on it. STARZ ENCORE SUSPENSE stalled 213s that
                    # way on 2026-09-24 00:26 before [STARVE] rescued it.
                    # ENDLIST is the thing ffmpeg does understand: it finishes
                    # and exits within seconds, Emby reports playback stopped,
                    # and the viewer's next attempt starts clean - and gets the
                    # real "unavailable" message if the channel is still down.
                    # 'refused' covers a hold that ran out, whose last round
                    # may not have asked anyone (backing off).
                    if refused:
                        why = "refused by the provider"
                    else:
                        why = (f"no answer from any account for "
                               f"{serve.stale_seconds():.0f}s")
                    logger.error(f"[SERVE] '{channel_name}' {why} - ending the ingest so "
                                f"it stops rather than freezing on a playlist that "
                                f"cannot load")
                    self._note_play('freeze', serve)
                    # Forget this channel's serve state. Two reasons: the next
                    # ingest should start on a rested account rather than the
                    # one that just refused, and the dead time until Emby
                    # restarts it (203s for CINEMAX on 2026-09-24 01:00) must
                    # not look like a starvation gap to the next request - it
                    # did, and fired a bogus [STARVE] switch. The refusing
                    # account sits out this channel's next pick.
                    refuser = serve.source
                    if refuser is None and serve.stream_key in self.active_streams:
                        refuser = self.active_streams[serve.stream_key].source
                    if refused and refuser is not None:
                        self.failed_sources.setdefault(channel_name, set()).add(
                            refuser.priority)
                    self._end_serve(channel_name)
                    self._spawn(self._kill_emby_transcode(
                        channel_name, 'refused by the provider'))
                    return web.Response(
                        text=self.ENDLIST_PLAYLIST,
                        content_type='application/vnd.apple.mpegurl',
                        headers={'Cache-Control': 'no-cache, no-store, must-revalidate'}
                    )
                if body is None and burst:
                    # Every tune-in during this same pause shares the wait; the
                    # pause it belongs to is kept so a later one does not.
                    prev = self._burst_waits.get(channel_name)
                    if prev is None or prev[2] != self.portal_backoff_until:
                        self._burst_waits[channel_name] = (time.monotonic(),
                                                           {pr for _, pr in self.portal_failures}
                                                           | {pr for _, pr, _c in self.edge_refusals},
                                                           self.portal_backoff_until)
                    logger.warning(f"[SERVE] '{channel_name}' could not start: the provider refused "
                                   f"several accounts at once - showing the reconnecting card until "
                                   f"the pause ends")
                    key = stream_key or serve.stream_key or channel_name
                    owner = serve.stream_key
                    self._end_serve(channel_name)
                    for k in {key, owner} - {None, ''}:
                        self._drop_stream_key(k)
                    return self._start_loop(key, channel_name, CARD_VIDEO, request)
                if body is None:
                    logger.error(f"[SERVE] '{channel_name}' no playlist available from "
                                f"any source")
                    # Nothing to play: give the account back and show the
                    # outage video until the channel (or provider) is back.
                    key = stream_key or serve.stream_key or channel_name
                    owner = serve.stream_key
                    self._end_serve(channel_name)
                    for k in {key, owner} - {None, ''}:
                        self._drop_stream_key(k)
                    return self._start_loop(
                        key, channel_name,
                        'provider_down' if self.provider_down() else 'channel_down', request)
        
        if fresh:
            if serve.refusal_hold_since is not None:
                held = (utcnow() - serve.refusal_hold_since).total_seconds()
                logger.info(f"[HOLD] '{channel_name}' provider answered again after "
                           f"{held:.0f}s - stream kept alive")
                serve.refusal_hold_since = None
            self._record_serve_success(channel_name)
        else:
            self._kept_alive(serve)
        return web.Response(
            text=body,
            content_type='application/vnd.apple.mpegurl',
            headers={'Cache-Control': 'no-cache, no-store, must-revalidate'}
        )
    
    def get_client_ip(self, request: web.Request) -> str:
        """Get client IP"""
        if request.transport:
            peername = request.transport.get_extra_info('peername')
            if peername:
                return peername[0]
        return "unknown"
    
    def get_proxy_base_url(self, request: web.Request) -> str:
        """Get the base URL for this proxy: the public URL when the request came in through it."""
        public = self._public_base(request)
        if public:
            return public
        request_host = request.host.split(':')[0] if request.host else 'localhost'
        proxy_host = request_host if self.host == '0.0.0.0' else self.host
        return f"http://{proxy_host}:{self.port}"
    
    async def trigger_failover(self, stream_key: str, reason: str):
        """
        Trigger failover for a stream.

        IMPORTANT: this no longer releases the old source. The client is very
        likely still pulling segments from it (we only lost Emby's *report* of
        the stream, not the stream itself). Releasing it made the account
        immediately reassignable, which put two concurrent connections on one
        provider account from one WAN IP and tripped the provider's anti-sharing
        (HTTP 999 / 60s disconnects), freezing both streams.

        The old source is now held until a replacement is actually assigned in
        handle_hls_playlist(), or until failover_hold_seconds expires in
        cleanup_stale_streams().
        """
        if stream_key not in self.active_streams:
            return
        
        stream = self.active_streams[stream_key]
        
        # Already failed over and waiting on a new source - do not fire again.
        # Without this, confirm_from_emby() flipping FAILED back to PLAYING on a
        # reappearing channel let the same stream fail over repeatedly and
        # double-count record_failure() against a source it no longer held.
        if stream.failover_pending:
            logger.debug(f"[FAILOVER] '{stream.channel_name}' already pending, ignoring: {reason}")
            return
        
        channel_name = stream.channel_name
        old_source = stream.source
        playback_time = stream.playback_duration()
        never_started = playback_time == 0
        
        # Handle discovered streams (no source) - just remove them
        if old_source is None:
            logger.info(f"[FAILOVER] Removing discovered stream '{channel_name}' - {reason}")
            del self.active_streams[stream_key]
            return
        
        # Record failure on the source with playback context
        old_source.record_failure(playback_time)
        
        # Track channel-level failures (to detect provider/channel issues)
        now = utcnow()
        if channel_name in self.channel_failures:
            count, last_time, never_started_count = self.channel_failures[channel_name]
            # Reset if last failure was more than 10 minutes ago
            if (now - last_time).total_seconds() > 600:
                count = 0
                never_started_count = 0
            new_never_started = never_started_count + (1 if never_started else 0)
            self.channel_failures[channel_name] = (count + 1, now, new_never_started)
        else:
            self.channel_failures[channel_name] = (1, now, 1 if never_started else 0)
        
        channel_fail_count, _, never_started_count = self.channel_failures[channel_name]
        
        # Check if channel is down at provider level
        # Since all sources connect to the same provider, 3 failures = provider issue
        if never_started_count >= 3:
            self.mark_channel_down(channel_name)
            # Don't bother with more retries - channel is dead at provider
            stream.state = StreamState.FAILED
            if stream_key in self.stream_source_map:
                del self.stream_source_map[stream_key]
            self.stream_assign_time.pop(stream_key, None)
            old_source.remove_stream(stream_key)
            logger.warning(f"[FAILOVER] '{channel_name}' - failed on {never_started_count} sources - "
                          f"marked as PROVIDER DOWN, not retrying")
            del self.active_streams[stream_key]
            return
        
        # Only add to failed sources if it's a truly early failure (<30s)
        # These are likely source-specific issues (bad token, blocked, etc.)
        # Failures after 30s are more likely provider-wide issues that affect all sources
        if playback_time < 30:
            if channel_name not in self.failed_sources:
                self.failed_sources[channel_name] = set()
            self.failed_sources[channel_name].add(old_source.priority)
            logger.info(f"Source {old_source.priority} added to failed list for '{channel_name}' "
                       f"(early failure at {playback_time:.0f}s)")
        else:
            logger.info(f"Not excluding source {old_source.priority} - failure at {playback_time:.0f}s "
                       f"is likely provider-wide")
        
        # Detect channel-level issues
        # - 2+ "never started" failures = almost certainly channel is down
        # - 3+ any failures = likely channel/provider issue
        if never_started_count >= 2:
            logger.warning(f"[CHANNEL-DOWN] '{channel_name}' never started on {never_started_count} different sources - "
                          f"channel is likely down or unavailable from provider")
        elif channel_fail_count >= 3:
            logger.warning(f"[CHANNEL-ISSUE] '{channel_name}' has failed {channel_fail_count} times recently - "
                          f"may be a provider/channel issue, not source-specific")
        if never_started_count >= 2:
            logger.warning(f"[CHANNEL-DOWN] '{channel_name}' never started on {never_started_count} different sources - "
                          f"channel is likely down or unavailable from provider")
        elif channel_fail_count >= 3:
            logger.warning(f"[CHANNEL-ISSUE] '{channel_name}' has failed {channel_fail_count} times recently - "
                          f"may be a provider/channel issue, not source-specific")
        
        # Mark stream as failed and flag the pending failover
        stream.state = StreamState.FAILED
        stream.retry_count += 1
        stream.failover_pending = True
        stream.failover_time = utcnow()
        
        # Clear the source mapping so the next request gets a new source
        if stream_key in self.stream_source_map:
            del self.stream_source_map[stream_key]
        self.stream_assign_time.pop(stream_key, None)
        
        # DO NOT release old_source here. The client may still be streaming from
        # it. It stays reserved (and therefore unavailable to other tune-ins)
        # until handle_hls_playlist assigns a replacement or the hold expires.
        
        failure_info = f"(channel failures: {channel_fail_count}, never-started: {never_started_count})"
        logger.warning(f"[FAILOVER] '{channel_name}' - {reason} - "
                      f"source {old_source.priority} failed, retry {stream.retry_count}/{stream.max_retries} {failure_info}")
        logger.info(f"[FAILOVER] source {old_source.priority} HELD for up to "
                   f"{FailoverTuning.failover_hold_seconds}s (client may still be connected)")
        
        if stream.can_retry():
            # Queue for retry - next request from Emby will get a new source
            self.pending_retries[stream_key] = (channel_name, stream.client_ip, stream.retry_count)
            logger.info(f"[FAILOVER] '{channel_name}' queued for retry with different source")
        else:
            logger.error(f"[FAILOVER] '{channel_name}' max retries exceeded, giving up")
            old_source.remove_stream(stream_key)
            del self.active_streams[stream_key]
    
    async def handle_master_playlist(self, request: web.Request) -> web.Response:
        """Generate master M3U playlist for Emby with full metadata"""
        await self.refresh_channel_cache()
        
        proxy_base = self.get_proxy_base_url(request)
        key = self._key_suffix()
        lines = ['#EXTM3U']
        
        channel_number = 1
        for channel_name, metadata in self.channel_list.items():
            encoded_name = base64.urlsafe_b64encode(channel_name.encode('utf-8')).decode('ascii')
            proxy_url = f"{proxy_base}/stream/{encoded_name}.m3u8{key}"
            
            # Build EXTINF line with all available attributes
            attrs = [f'tvg-chno="{channel_number}"']
            attrs.append(f'tvg-name="{channel_name}"')
            
            if isinstance(metadata, dict):
                if metadata.get('tvg_id'):
                    attrs.append(f'tvg-id="{metadata["tvg_id"]}"')
                if metadata.get('tvg_logo'):
                    attrs.append(f'tvg-logo="{metadata["tvg_logo"]}"')
                if metadata.get('group'):
                    attrs.append(f'group-title="{metadata["group"]}"')
            
            extinf_line = f'#EXTINF:-1 {" ".join(attrs)},{channel_name}'
            lines.append(extinf_line)
            lines.append(proxy_url)
            channel_number += 1
        
        return web.Response(text='\n'.join(lines), content_type='audio/x-mpegurl')
    
    async def handle_hls_playlist(self, request: web.Request) -> web.Response:
        """
        Redirect to the provider's HLS playlist URL with failover support.
        """
        encoded_channel = request.match_info.get('channel', '')
        if encoded_channel.endswith('.m3u8'):
            encoded_channel = encoded_channel[:-5]
        
        try:
            channel_name = base64.urlsafe_b64decode(encoded_channel.encode('ascii')).decode('utf-8')
        except Exception:
            channel_name = urllib.parse.unquote(encoded_channel)
        
        # Only channels in the lineup: anything else would reserve an account
        # and start provider fetches for a name the provider never had. (The
        # lineup is loaded at startup; with none at all, nothing is refused.)
        if self.channel_list and channel_name not in self.channel_list:
            return web.Response(status=404, text='Channel not found')
        
        ended = self.ended_channels.get(channel_name)
        if ended is not None:
            # The media server's own reader can ask once more while its
            # encoding winds down; re-tuning then would take an account back.
            if (utcnow() - ended).total_seconds() < self.END_NOW_GRACE_SECONDS:
                return web.Response(status=404, text='Channel was ended')
            self.ended_channels.pop(channel_name, None)
        client_ip = self.get_client_ip(request)
        stream_key = f"{client_ip}:{channel_name}"
        
        # Someone already watching an outage video keeps it until the outage
        # is over; then it ends and the player tunes in again.
        looped = self._loop_reload(stream_key, channel_name, request)
        if looped is not None:
            return looped
        # The whole provider is down: every new tune-in gets that video. A
        # stream already playing is left to the normal hold and failover.
        if self.provider_down() and not self._serving_live(channel_name):
            return self._start_loop(stream_key, channel_name, 'provider_down', request)
        
        # Check if channel is marked as down at provider level
        if self.is_channel_down(channel_name):
            marked_time, _ = self.provider_down_channels[channel_name]
            down_duration = (utcnow() - marked_time).total_seconds() / 60
            live = self.channel_serves.get(channel_name)
            if live is not None and live.last_good_body:
                # An ingest that is already running cannot use the placeholder
                # (see the ENDLIST note below); end it instead.
                logger.info(f"[PROVIDER-DOWN] '{channel_name}' marked down "
                           f"(for {down_duration:.0f} min) - ending the running ingest")
                self._end_serve(channel_name)
                self._spawn(self._kill_emby_transcode(
                    channel_name, 'channel marked down at the provider'))
                return web.Response(
                    text=self.ENDLIST_PLAYLIST,
                    content_type='application/vnd.apple.mpegurl',
                    headers={'Cache-Control': 'no-cache, no-store, must-revalidate'}
                )
            logger.info(f"[PROVIDER-DOWN] '{channel_name}' requested but marked down "
                       f"(for {down_duration:.0f} min) - serving placeholder")
            return self._start_loop(stream_key, channel_name, 'channel_down', request)
        
        # Check if this is a retry after failover
        retry_count = 0
        if stream_key in self.pending_retries:
            _, _, retry_count = self.pending_retries[stream_key]
            del self.pending_retries[stream_key]
            logger.info(f"[RETRY] '{channel_name}' retry #{retry_count} from {client_ip}")
        
        # Get sources to exclude (ones that failed for this channel recently)
        exclude_sources = self._tune_excludes(channel_name)
        
        if FailoverTuning.serve_playlist:
            # In serve mode a request is a PLAYLIST RELOAD of a running ffmpeg,
            # not a new ingest. So the source_map TTL must not fire here: the
            # ChannelServe owns the account and only _rotate_serve_source
            # changes it, on an actual provider failure. Rotating on the TTL
            # instead churned the bookkeeping every 30s and drove every account
            # into cooldown while the stream itself never moved.
            serve = self.channel_serves.get(channel_name)
            if serve is None:
                serve = ChannelServe(channel_name)
                # Rebuilt for an ingest that never stopped (a reload just after
                # cleanup): not a press of play, so not a start-up time.
                prev = self.recent_cleanups.get(channel_name)
                if stream_key in self.active_streams or (
                        prev and (utcnow() - prev[0]).total_seconds() <= FailoverTuning.zombie_resurrect_window):
                    serve.start_noted = True
                self.channel_serves[channel_name] = serve
            elif stream_key != serve.stream_key and stream_key not in self.active_streams:
                serve.opened = time.monotonic()      # a new ingest from another client
                serve.start_noted = False
            serve.stream_key = stream_key
            
            # Zombie check: has this channel been cleaned up and immediately
            # recreated, over and over, with nobody watching? Only a request
            # that would create a NEW stream counts as a resurrection. Counting
            # every reload made one resurrection look like three, since an
            # ingest reloads every ~10s, so ENDLIST fired ~20s after any start
            # that followed a cleanup, and could cut off a real viewer.
            prev = self.recent_cleanups.get(channel_name)
            if prev and stream_key not in self.active_streams and self._emby_judges():
                since_cleanup = (utcnow() - prev[0]).total_seconds()
                if since_cleanup <= FailoverTuning.zombie_resurrect_window:
                    count = prev[1] + 1
                    self.recent_cleanups[channel_name] = (prev[0], count)
                    if count >= FailoverTuning.zombie_endlist_after:
                        if self._emby_viewer_recently(channel_name):
                            # Someone is actually watching. This is not an
                            # orphan, it is a viewer whose stream restarted -
                            # and ending it restarts it again, which is the
                            # loop a viewer once saw every 3-4 minutes.
                            # Several people tuning the same channel share
                            # one stream key, so their short tune-ins
                            # produce cleanups on the long one.
                            logger.info(f"[ZOMBIE] '{channel_name}' recreated {count}x but Emby "
                                       f"shows a viewer on it - leaving it alone")
                            del self.recent_cleanups[channel_name]
                            # Fall through and serve this request normally: it
                            # is a real tune-in and needs a source assigned.
                            prev = None
                        else:
                            logger.warning(f"[ZOMBIE] '{channel_name}' recreated {count}x within "
                                          f"{FailoverTuning.zombie_resurrect_window}s of cleanup "
                                          f"and Emby shows nobody watching - orphaned ingest. "
                                          f"Serving ENDLIST to make it exit.")
                            del self.recent_cleanups[channel_name]
                            self._end_serve(channel_name)
                            return web.Response(
                                text=self.ENDLIST_PLAYLIST,
                                content_type='application/vnd.apple.mpegurl',
                                headers={'Cache-Control': 'no-cache, no-store, must-revalidate'}
                            )
                else:
                    # Too long after the cleanup to be a resurrection - a real
                    # viewer tuning in. Forget the history.
                    del self.recent_cleanups[channel_name]
            
            if serve.source is None:
                picked = self._get_next_available_source(exclude_priorities=exclude_sources)
                if not picked:
                    logger.error(f"No available sources for '{channel_name}'")
                    return web.Response(text="No sources available", status=503)
                serve.source = picked
                serve.source_since = utcnow()
                if serve.idle:
                    serve.idle = False
                    serve.released_at = None
                    logger.info(f"[RESUME] '{channel_name}' reloads resumed - "
                               f"assigned source {picked.priority}")
            source = serve.source
            
            self.stream_source_map[stream_key] = source.priority
            self.stream_assign_time[stream_key] = utcnow()
            
            if stream_key in self.active_streams:
                stream = self.active_streams[stream_key]
                # Also when the same account comes back after being handed
                # back (ENDLIST, idle): it must hold the stream again, or it
                # plays it while counting as free.
                if stream.source is not source or stream_key not in source.active_streams:
                    released = (stream.source is None
                                or stream_key not in stream.source.active_streams)
                    if stream.source is not None:
                        stream.source.remove_stream(stream_key)
                    if released:
                        # Resuming after an idle release: billing restarts now,
                        # the idle hours are not charged to the new account.
                        stream.billed_until = utcnow()
                    stream.source = source
                    source.active_streams[stream_key] = stream
                stream.failover_pending = False
                stream.failover_time = None
                stream.touch(reset_missing=False)
            else:
                for dup_key in [k for k, s in self.active_streams.items()
                                if s.source is None and s.channel_name == channel_name]:
                    del self.active_streams[dup_key]
                stream = source.add_stream(stream_key, channel_name, client_ip)
                stream.retry_count = retry_count
                self.active_streams[stream_key] = stream
                logger.info(f"[START] '{log_safe(channel_name)}' -> source {source.priority} for {client_ip}")
            
            return await self._serve_channel_playlist(channel_name, request, stream_key)
        
        # Get or assign source for this stream
        if self._mapping_is_fresh(stream_key):
            source_priority = self.stream_source_map[stream_key]
            source = self.get_source_by_priority(source_priority)
            
            if stream_key in self.active_streams:
                self.active_streams[stream_key].touch()
        else:
            if stream_key in self.stream_source_map:
                stale = self.stream_source_map[stream_key]
                age = (utcnow() - self.stream_assign_time[stream_key]).total_seconds() \
                    if stream_key in self.stream_assign_time else -1
                logger.info(f"Assignment for '{channel_name}' on source {stale} expired "
                           f"({age:.0f}s old) - rotating to a rested source")
                del self.stream_source_map[stream_key]
                self.stream_assign_time.pop(stream_key, None)
            
            # New stream or retry - assign a source (excluding failed ones)
            source = self._get_next_available_source(exclude_priorities=exclude_sources)
            if not source:
                logger.error(f"No available sources for '{channel_name}'")
                return web.Response(text="No sources available", status=503)
            
            # Track this stream
            self.stream_source_map[stream_key] = source.priority
            self.stream_assign_time[stream_key] = utcnow()
            
            if stream_key in self.active_streams:
                # Update existing stream with new source
                old_stream = self.active_streams[stream_key]
                previous_source = old_stream.source
                
                # Now, and only now, release the account the failed attempt held.
                # trigger_failover deliberately leaves it reserved so it cannot be
                # handed to another viewer while the client is still connected.
                if previous_source is not None and previous_source is not source:
                    previous_source.remove_stream(stream_key)
                    logger.info(f"Source {previous_source.priority} released - "
                               f"'{channel_name}' reassigned to source {source.priority}")
                
                old_stream.source = source
                old_stream.state = StreamState.STARTING
                old_stream.start_time = utcnow()
                old_stream.failover_pending = False
                old_stream.failover_time = None
                old_stream.consecutive_missing = 0
                source.active_streams[stream_key] = old_stream
                logger.info(f"[RETRY-START] '{channel_name}' -> source {source.priority} for {client_ip}")
            else:
                # Drop any 'discovered:' entry for this same channel. Emby's session
                # poll can discover a tune a fraction of a second before the proxy
                # gets the playlist request, leaving two ActiveStream objects for one
                # physical stream - both of which then fire failover independently.
                for dup_key in [k for k, s in self.active_streams.items()
                                if s.source is None and s.channel_name == channel_name]:
                    del self.active_streams[dup_key]
                    logger.debug(f"Merged discovered entry '{dup_key}' into '{stream_key}'")
                
                # New stream
                stream = source.add_stream(stream_key, channel_name, client_ip)
                stream.retry_count = retry_count
                self.active_streams[stream_key] = stream
                logger.info(f"[START] '{log_safe(channel_name)}' -> source {source.priority} for {client_ip}")
        
        if not source:
            return web.Response(text="Source not found", status=503)
        
        # Fetch fresh HLS URL from provider
        fetch_start = utcnow()
        provider_hls_url = await self.fetch_fresh_channel_url(channel_name, source)
        fetch_time = (utcnow() - fetch_start).total_seconds()
        
        if not provider_hls_url:
            logger.error(f"Failed to get URL for '{channel_name}' from source {source.priority}")
            # Trigger failover if this was a fetch failure
            await self.trigger_failover(stream_key, "failed to fetch provider URL")
            return web.Response(text="Failed to get stream URL - try again", status=502)
        
        logger.info(f"Redirecting to provider HLS URL (fetched in {fetch_time:.2f}s)")
        
        raise web.HTTPFound(location=provider_hls_url)
    
    @staticmethod
    def _session_details(sess: dict) -> dict:
        """How one media server session is playing, for the Now playing cards."""
        play_state = sess.get('PlayState') or {}
        ti = sess.get('TranscodingInfo') or {}
        endpoint = str(sess.get('RemoteEndPoint') or '')
        host = endpoint.strip('[]')
        if endpoint.count(':') == 1:                 # IPv4 with a port
            host = endpoint.split(':')[0]
        elif ']:' in endpoint:                      # [IPv6]:port
            host = endpoint[1:endpoint.index(']:')]
        try:
            remote = not _is_private(host) if host else None
            ipaddress.ip_address(host)
        except ValueError:
            remote = None
        method = play_state.get('PlayMethod') or ''
        return {
            'device_id': sess.get('DeviceId') or '',
            'session_id': sess.get('Id') or '',
            'play_session_id': sess.get('PlaySessionId') or play_state.get('PlaySessionId') or '',
            'live_stream_id': play_state.get('LiveStreamId') or '',
            'client': ' '.join(x for x in (sess.get('Client'), sess.get('ApplicationVersion')) if x),
            'remote': remote,
            'play_method': method,
            'video_direct': bool(ti.get('IsVideoDirect')) if ti else method != 'Transcode',
            'audio_direct': bool(ti.get('IsAudioDirect')) if ti else method != 'Transcode',
            'transcode_reasons': [str(r) for r in (ti.get('TranscodeReasons') or [])][:6],
            'bitrate': ti.get('Bitrate') if ti else None,
            'has_play_info': bool(ti),
        }

    PLAY_INFO_KEYS = ('video_direct', 'audio_direct', 'transcode_reasons', 'bitrate')

    def _apply_play_info(self, key: str, info: dict):
        """Remember how a session plays while Emby reports it; a paused session
        whose conversion details are gone keeps that reading, or is marked
        unknown when there is none, rather than read as converting."""
        if info.pop('has_play_info', False):
            self._play_info[key] = {k: info.get(k) for k in self.PLAY_INFO_KEYS}
        elif info.get('is_paused'):
            known = self._play_info.get(key)
            if known:
                info.update(known)
            elif info.get('play_method') == 'Transcode':
                info['play_unknown'] = True

    def _viewer_end_id(self, key: str) -> str:
        """A handle for one media server session that carries none of its ids.
        Keyed with a secret made at start-up, so it cannot be worked back to a
        device or address; it changes on restart, which nothing relies on."""
        secret = self.__dict__.get('_viewer_secret')
        if secret is None:
            secret = self._viewer_secret = secrets.token_bytes(16)
        return hmac.new(secret, key.encode(), hashlib.sha256).hexdigest()[:16]

    def _viewers_for(self, stream) -> List[dict]:
        """Media server sessions watching this stream's channel."""
        out = []
        for s in self.emby_sessions.values():
            if s.get('channel_name') != stream.channel_name:
                continue
            if stream.source is None and s.get('client_ip') != stream.client_ip:
                continue                             # a discovered card is one viewer
            v = {k: s.get(k) for k in ('server', 'user_name', 'device_name', 'client', 'is_paused', 'remote',
                                       'play_method', 'video_direct', 'audio_direct',
                                       'transcode_reasons', 'bitrate', 'play_unknown')}
            v['end_id'] = s.get('end_id') or ''
            v['ended'] = bool(v['end_id'] and v['end_id'] in self.ended_viewers)
            out.append(v)
        out.sort(key=lambda v: (str(v.get('server') or ''), str(v.get('user_name') or '').lower(),
                                str(v.get('device_name') or '').lower()))
        return out

    def _media_servers_status(self) -> List[dict]:
        """Each connected media server and how many sessions it reports."""
        servers = []
        if self.emby_api_key:
            servers.append({'kind': 'emby', 'label': MEDIA_SERVER_LABELS['emby'],
                            'sessions': sum(1 for s in self.emby_sessions.values() if s.get('server') == 'emby')})
        return servers

    async def poll_emby_sessions(self):
        """Poll Emby to track active streams and detect failures"""
        if not self.emby_api_key:
            return
        
        try:
            url = f"{self.emby_url}/emby/Sessions"
            headers = {
                'X-Emby-Token': self.emby_api_key,
                'Accept': 'application/json'
            }
            
            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(url, headers=headers) as response:
                    if response.status != 200:
                        return
                    sessions = await response.json()
            
            # Build a map of what's playing in Emby
            # We need to handle IP mismatch: proxy sees Emby's IP, Emby sees client's real IP
            # So we track by channel_name and also build a channel -> emby_client_ip map
            emby_playing_channels: Dict[str, list] = {}  # channel_name -> list of session info
            
            for sess in sessions:
                now_playing = sess.get('NowPlayingItem')
                play_state = sess.get('PlayState', {})
                is_paused = play_state.get('IsPaused', False)
                
                # Get client info (this is the REAL client IP, not what proxy sees)
                remote_ip = sess.get('RemoteEndPoint', 'unknown')
                device_name = sess.get('DeviceName', 'unknown')
                user_name = sess.get('UserName', 'unknown')
                
                if now_playing:
                    item_type = now_playing.get('Type', '')
                    item_name = now_playing.get('Name', '')
                    channel_name = now_playing.get('ChannelName', '')
                    
                    # Determine the channel name for live TV
                    detected_channel = None
                    if item_type in ['TvChannel', 'LiveTvChannel', 'Program', 'LiveTvProgram']:
                        detected_channel = channel_name or item_name
                    elif channel_name:
                        detected_channel = channel_name
                    
                    if detected_channel:
                        # Remember that Emby had a viewer on this channel just
                        # now, whoever they are. The zombie killer checks this
                        # before ending an ingest.
                        self.emby_channels_seen[detected_channel] = utcnow()
                        # Store by channel name - may have multiple clients watching same channel
                        if detected_channel not in emby_playing_channels:
                            emby_playing_channels[detected_channel] = []
                        emby_playing_channels[detected_channel].append({
                            'client_ip': remote_ip,
                            'device_name': device_name,
                            'user_name': user_name,
                            'is_paused': is_paused,
                            'item_type': item_type,
                            'server': 'emby',
                            **self._session_details(sess),
                        })
            
            # Update cache - store as flat dict for status display
            self.emby_sessions = {}
            for channel, sessions_list in emby_playing_channels.items():
                for sess_info in sessions_list:
                    # Device first: two TVs behind one router share an address.
                    key = f"{sess_info['server']}:{sess_info.get('device_id') or sess_info['client_ip']}:{channel}"
                    info = {**sess_info, 'channel_name': channel, 'end_id': self._viewer_end_id(key)}
                    self._apply_play_info(key, info)
                    self.emby_sessions[key] = info
            polled = utcnow()
            if (self.emby_sessions_time is None or self._emby_since is None
                    or (polled - self.emby_sessions_time).total_seconds() > self._emby_quiet_seconds()):
                self._emby_since = polled
            self.emby_sessions_time = polled
            self._play_info = {k: v for k, v in self._play_info.items() if k in self.emby_sessions}
            paused_ids = {s['end_id'] for s in self.emby_sessions.values() if s.get('is_paused')}
            self.ended_viewers = {k: t for k, t in self.ended_viewers.items() if k in paused_ids}
            try:
                self.viewing.observe((s['channel_name'], s.get('user_name'), s.get('device_name'))
                                     for s in self.emby_sessions.values())
            except Exception as e:      # a bookkeeping slip must never stop the poll
                logger.debug(f"viewing history: {_err(e)}")
            
            # Build set of channels currently playing (for quick lookup)
            playing_channels = set(emby_playing_channels.keys())
            await self._check_recordings(headers, playing_channels)
            paused_channels = set()
            for channel, sessions_list in emby_playing_channels.items():
                # If ALL sessions for this channel are paused, consider it paused
                if all(s['is_paused'] for s in sessions_list):
                    paused_channels.add(channel)
            
            for ch in list(self.ended_channels):
                if ch not in playing_channels or ch not in paused_channels:
                    self.ended_channels.pop(ch, None)

            # Discover streams playing in Emby that we're not tracking
            tracked_channels = {stream.channel_name for stream in self.active_streams.values()}
            
            for channel, sessions_list in emby_playing_channels.items():
                if channel not in tracked_channels and channel not in self.ended_channels:
                    # Found a channel we're not tracking - create discovery entries
                    for sess_info in sessions_list:
                        stream_key = f"discovered:{sess_info['client_ip']}:{channel}"
                        
                        if stream_key not in self.active_streams:
                            discovered_stream = ActiveStream(
                                channel_name=channel,
                                source=None,  # Unknown source
                                client_ip=sess_info['client_ip'],
                                start_time=utcnow(),
                                state=StreamState.PLAYING if not sess_info['is_paused'] else StreamState.PAUSED
                            )
                            discovered_stream.first_seen_playing = utcnow()
                            discovered_stream.confirm_from_emby(sess_info['is_paused'])
                            self.active_streams[stream_key] = discovered_stream
                            logger.info(f"[DISCOVERED] '{channel}' playing on "
                                       f"{sess_info['device_name']} ({sess_info['user_name']}) from {sess_info['client_ip']}")
            
            # Update our tracked streams based on Emby state
            # KEY FIX: Match by CHANNEL NAME since IPs will differ
            # (proxy sees Emby's IP, Emby sees actual client IP)
            for stream_key, stream in list(self.active_streams.items()):
                channel = stream.channel_name
                
                # Check if this channel is playing in Emby (regardless of IP)
                if channel in playing_channels:
                    # Channel is playing - find matching session info
                    sessions_list = emby_playing_channels.get(channel, [])
                    is_paused = all(s['is_paused'] for s in sessions_list) if sessions_list else False
                    
                    was_failed = stream.state == StreamState.FAILED
                    
                    # Confirm the stream
                    stream.confirm_from_emby(is_paused)
                    
                    if was_failed or stream.failover_pending:
                        # The channel came back on its own. Because the source was
                        # never released, recovery just means undoing the bookkeeping.
                        stream.state = StreamState.PLAYING
                        stream.clear_failover()
                        if stream_key in self.pending_retries:
                            del self.pending_retries[stream_key]
                        if stream.source is not None:
                            self.stream_source_map[stream_key] = stream.source.priority
                            self.stream_assign_time[stream_key] = utcnow()
                            logger.info(f"Stream '{channel}' recovered on source "
                                       f"{stream.source.priority} - failover cancelled")
                        else:
                            logger.info(f"Stream '{channel}' recovered after failover")
                
                elif channel in self.emby_recordings and stream.source is not None:
                    stream.confirm_from_emby(False)
                    self.emby_channels_seen[channel] = utcnow()

                elif channel in paused_channels:
                    # All sessions for this channel are paused
                    stream.confirm_from_emby(is_paused=True)
                
                else:
                    # Channel not in Emby sessions at all - track consecutive misses
                    stream.consecutive_missing += 1
                    
                    # For discovered streams (no source), just clean up when gone
                    if stream.source is None:
                        if stream.consecutive_missing >= 3:
                            logger.info(f"[DISCOVERED] '{channel}' no longer playing, removing")
                            del self.active_streams[stream_key]
                        continue
                    
                    # A short reporting gap is not a failure. Emby drops
                    # ChannelName across EPG program boundaries and transcode
                    # restarts, which used to trip the old 2-3 poll thresholds
                    # and yank a perfectly healthy stream off its account.
                    if stream.is_network_blip():
                        continue
                    
                    if stream.failover_pending:
                        # Already handled; waiting on Emby to re-request the playlist
                        continue
                    
                    missing_secs = stream.consecutive_missing * FailoverTuning.poll_interval
                    
                    if FailoverTuning.serve_playlist:
                        # The proxy now sees real provider failures itself, as
                        # 403s on playlist reloads, and rotates on those. So
                        # absence from Emby means one thing only: nobody is
                        # watching any more. Failing over on it burned an
                        # account for 300s and logged a false failure every time
                        # someone flipped past a channel - channel surfing lives
                        # entirely under the old 120s threshold. Let the normal
                        # cleanup path release it, same as any other stop.
                        if stream.consecutive_missing == FailoverTuning.missing_polls_before_failover:
                            played = stream.playback_duration()
                            logger.info(f"Stream '{channel}' absent from Emby for {missing_secs:.0f}s "
                                       f"after {played:.0f}s - treating as viewer stop")
                        continue
                    
                    if stream.state == StreamState.STARTING:
                        # Never started playing - check if too long
                        if stream.time_since_started() > FailoverTuning.never_started_seconds:
                            logger.warning(f"Stream '{channel}' never started playing after "
                                         f"{stream.time_since_started():.0f}s "
                                         f"(consecutive missing: {stream.consecutive_missing})")
                            self._note_play('freeze', channel)
                            await self.trigger_failover(stream_key, "never started playing")
                    
                    elif stream.state == StreamState.PLAYING:
                        # Was playing, now gone. Require a sustained absence
                        # (missing_polls_before_failover * poll_interval) before
                        # treating this as a real failure.
                        playback_time = stream.playback_duration()
                        
                        if stream.consecutive_missing >= FailoverTuning.missing_polls_before_failover:
                            # Equality so this reports once, not on every poll
                            if stream.consecutive_missing == FailoverTuning.missing_polls_before_failover:
                                logger.warning(f"Stream '{channel}' absent from Emby for {missing_secs:.0f}s "
                                             f"after {playback_time:.0f}s playback "
                                             f"(confirmed missing {stream.consecutive_missing}x)")
                            
                            if playback_time > 120:
                                # Long-running stream that vanished. Overwhelmingly a
                                # user stop or a provider-wide event; swapping sources
                                # mid-stream only makes it worse. Let cleanup handle it.
                                if stream.consecutive_missing == FailoverTuning.missing_polls_before_failover:
                                    logger.info(f"Stream '{channel}' played {playback_time:.0f}s before "
                                               f"disappearing - treating as stop, not failing over")
                            else:
                                await self.trigger_failover(
                                    stream_key,
                                    f"absent {missing_secs:.0f}s after {playback_time:.0f}s playback")
                    
        except Exception as e:
            logger.debug(f"Emby poll error: {_err(e)}")
    
    RECORDINGS_EVERY = 20           # seconds between looks at the media server's timers

    async def _check_recordings(self, headers: dict, playing: Set[str]):
        """
        Ask which channels are being recorded, only while a channel is open that
        no session shows. A failed look keeps the last answer: ending a recording
        is worse than holding an account a little longer.
        """
        if not any(s.source is not None and s.channel_name not in playing for s in self.active_streams.values()):
            self.emby_recordings = set()
            return
        now = time.monotonic()
        if now - self._recordings_at < self.RECORDINGS_EVERY:
            return
        self._recordings_at = now
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                async with session.get(f"{self.emby_url}/emby/LiveTv/Timers", headers=headers) as response:
                    if response.status != 200:
                        logger.debug(f"recordings: HTTP {response.status}")
                        return
                    data = await response.json(content_type=None)
        except Exception as e:
            logger.debug(f"recordings: {_err(e)}")
            return
        found = self._recording_channels(data, utcnow())
        for ch in sorted(found - self.emby_recordings):
            logger.info(f"[RECORDING] the media server is recording '{log_safe(ch)}' - keeping its stream going")
        self.emby_recordings = found

    @staticmethod
    def _recording_channels(data, now: datetime) -> Set[str]:
        """Channels with a recording under way, by its status or by its times."""
        items = data.get('Items') if isinstance(data, dict) else data
        out = set()
        for t in items if isinstance(items, list) else ():
            if not isinstance(t, dict) or not t.get('ChannelName'):
                continue
            status = str(t.get('Status') or '').lower()
            if status in ('cancelled', 'completed', 'error'):
                continue
            going = status == 'inprogress'
            if not going:
                try:
                    start, end = (datetime.fromisoformat(re.sub(r'(\.\d{1,6})\d*', r'\1', str(t[k])).replace('Z', '+00:00'))
                                  for k in ('StartDate', 'EndDate'))
                    start, end = (d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d for d in (start, end))
                    going = (start - timedelta(seconds=int(t.get('PrePaddingSeconds') or 0)) <= now
                             <= end + timedelta(seconds=int(t.get('PostPaddingSeconds') or 0)))
                except (KeyError, TypeError, ValueError, OverflowError):
                    continue
            if going:
                out.add(str(t['ChannelName']))
        return out

    async def end_paused_channel(self, channel: str, by: str) -> dict:
        """End Now: end a channel left paused (usually a TV switched off on it).

        Only a channel nobody is watching: every stream on it paused or already
        handed back, and every media server session on it paused. The proxy's
        side always ends here; the media server is asked to stop as well, and a
        failure there is logged, not raised."""
        keys = [k for k, st in self.active_streams.items() if st.channel_name == channel]
        if not keys:
            return {'ok': False, 'error': 'That channel is not playing'}
        serve = self.channel_serves.get(channel)
        released = bool(serve and serve.idle and serve.released_at)
        live = [s for s in self.emby_sessions.values() if s.get('channel_name') == channel]
        if any(not s.get('is_paused') for s in live):
            return {'ok': False, 'error': 'Someone is watching it. Only a paused stream can be ended.'}
        if not released and any(self.active_streams[k].state not in (StreamState.PAUSED,) for k in keys):
            return {'ok': False, 'error': 'Only a paused stream can be ended.'}
        self._end_serve(channel)
        for k in keys:
            self.pending_retries.pop(k, None)
            self._drop_stream_key(k)
        self.ended_channels[channel] = utcnow()
        logger.info(f"[END-NOW] '{channel}' ended by {by} (paused; account handed back)")
        await self._stop_emby_channel(channel)
        return {'ok': True}

    async def end_paused_viewer(self, channel: str, end_id: str, by: str) -> dict:
        """End one paused viewer on a channel others still watch (a TV switched
        off on a channel that plays on in another room). Only the media server
        is asked to stop that one session; the proxy stream, its account and
        every other viewer are left alone."""
        found = None
        for s in self.emby_sessions.values():
            if s.get('channel_name') == channel and end_id and s.get('end_id') == end_id:
                found = s
                break
        if not found:
            return {'ok': False, 'error': 'That viewer is no longer on this channel.'}
        if not found.get('is_paused'):
            return {'ok': False, 'error': 'They are watching. Only a paused viewer can be ended.'}
        outcome = await self._stop_emby_session(found)
        if outcome != 'ok':
            return {'ok': False, 'error': self.END_VIEWER_ERRORS.get(outcome, self.END_VIEWER_ERRORS['failed'])}
        self.ended_viewers[end_id] = utcnow()
        logger.info(f"[END-NOW] a paused viewer of '{channel}' ended by {by}; the channel keeps playing")
        return {'ok': True}

    END_VIEWER_ERRORS = {
        'watching': 'They are watching again. Only a paused viewer can be ended.',
        'gone': 'That viewer is no longer on this channel.',
        'no_server': 'No media server is connected, so there is nothing to ask.',
        'failed': 'The media server did not accept the stop. Check the media server connection in Settings.',
    }

    async def _stop_emby_session(self, info: dict) -> str:
        """Ask the media server to drop one session: stop it, end its encoding,
        and close its live stream when no other session shares it. The session
        is looked up afresh first, so a viewer who pressed play since the last
        poll is never stopped. Returns 'ok', 'watching', 'gone', 'no_server' or
        'failed'."""
        if not self.emby_api_key:
            return 'no_server'
        headers = {'X-Emby-Token': self.emby_api_key, 'Accept': 'application/json'}
        base = f"{self.emby_url}/emby"
        q = urllib.parse.quote
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as http:
                async with http.get(f"{base}/Sessions", headers=headers) as resp:
                    if resp.status != 200:
                        logger.info(f"[END-NOW] media server answered HTTP {resp.status} to /Sessions")
                        return 'failed'
                    sessions = await resp.json() or []
                sess = next((x for x in sessions if info.get('session_id') and x.get('Id') == info['session_id']), None)
                if not sess or not sess.get('NowPlayingItem'):
                    return 'gone'
                item = sess['NowPlayingItem']
                # Paused on something else since the last poll: not ours to stop.
                if info.get('channel_name') and (item.get('ChannelName') or item.get('Name') or '') != info['channel_name']:
                    return 'gone'
                ps = sess.get('PlayState') or {}
                if not ps.get('IsPaused'):
                    return 'watching'
                calls = [('post', f"{base}/Sessions/{q(sess['Id'])}/Playing/Stop")]
                play_session = sess.get('PlaySessionId') or ps.get('PlaySessionId') or ''
                # Emby's session list carries no PlaySessionId, so this ends the
                # encodings of this one device, which was just seen paused on this
                # channel. Other devices on the channel are not touched.
                if sess.get('DeviceId'):
                    calls.append(('delete', f"{base}/Videos/ActiveEncodings?DeviceId={q(sess['DeviceId'])}"
                                            f"&PlaySessionId={q(play_session)}"))
                live = ps.get('LiveStreamId')
                if live and not any(x is not sess and (x.get('PlayState') or {}).get('LiveStreamId') == live
                                    for x in sessions):
                    calls.append(('post', f"{base}/LiveStreams/Close?LiveStreamId={q(live)}"))
                accepted = False
                for method, url in calls:
                    try:
                        async with getattr(http, method)(url, headers=headers) as r:
                            if r.status in (200, 204):
                                accepted = True
                            else:
                                logger.info(f"[END-NOW] media server answered HTTP {r.status} "
                                            f"to {url.split('/emby', 1)[1].split('?')[0]}")
                    except Exception as e:
                        logger.info(f"[END-NOW] media server call failed: {type(e).__name__}")
                return 'ok' if accepted else 'failed'
        except Exception as e:
            logger.warning(f"[END-NOW] could not reach the media server: {type(e).__name__}")
            return 'failed'

    async def _stop_emby_channel(self, channel: str):
        """Ask the media server to drop a paused channel: stop each paused
        session, end its encoding and close its live stream. A TV that is off
        cannot hear the stop, so the encoding and live stream are what free
        Emby's side; its session list clears when the TV's connection times out."""
        if not self.emby_api_key:
            return
        headers = {'X-Emby-Token': self.emby_api_key, 'Accept': 'application/json'}
        base = f"{self.emby_url}/emby"
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as http:
                async with http.get(f"{base}/Sessions", headers=headers) as resp:
                    sessions = await resp.json() if resp.status == 200 else []
                done = 0
                for sess in sessions or []:
                    item = sess.get('NowPlayingItem') or {}
                    name = item.get('ChannelName') or item.get('Name') or ''
                    ps = sess.get('PlayState') or {}
                    if name != channel or not ps.get('IsPaused'):
                        continue
                    q = urllib.parse.quote
                    calls = []
                    if sess.get('Id'):
                        calls.append(('post', f"{base}/Sessions/{q(sess['Id'])}/Playing/Stop"))
                    play_session = sess.get('PlaySessionId') or ps.get('PlaySessionId') or ''
                    # Emby's session list carries no PlaySessionId; the stop then
                    # covers this device, which was just seen paused on this channel.
                    if sess.get('DeviceId'):
                        calls.append(('delete', f"{base}/Videos/ActiveEncodings?DeviceId={q(sess['DeviceId'])}"
                                                f"&PlaySessionId={q(play_session)}"))
                    if ps.get('LiveStreamId'):
                        calls.append(('post', f"{base}/LiveStreams/Close?LiveStreamId={q(ps['LiveStreamId'])}"))
                    for method, url in calls:
                        try:
                            async with getattr(http, method)(url, headers=headers) as r:
                                if r.status not in (200, 204):
                                    logger.info(f"[END-NOW] media server answered HTTP {r.status} "
                                                f"to {url.split('/emby', 1)[1].split('?')[0]}")
                        except Exception as e:
                            logger.info(f"[END-NOW] media server call failed: {type(e).__name__}")
                    done += 1
                if done:
                    logger.info(f"[END-NOW] asked the media server to stop '{channel}' on {done} device(s)")
        except Exception as e:
            logger.warning(f"[END-NOW] could not reach the media server for '{channel}': {type(e).__name__}")

    LOGO_MAX_BYTES = 512 * 1024
    LOGO_CACHE = 400
    LOGO_RETRY_SECONDS = 3600

    @staticmethod
    def _image_type(data: bytes) -> Optional[str]:
        """A raster picture's type from its first bytes. SVG and anything else is
        refused: an SVG can carry script."""
        if data.startswith(b'\x89PNG\r\n\x1a\n'):
            return 'image/png'
        if data.startswith(b'\xff\xd8\xff'):
            return 'image/jpeg'
        if data[:6] in (b'GIF87a', b'GIF89a'):
            return 'image/gif'
        if data[:4] == b'RIFF' and data[8:12] == b'WEBP':
            return 'image/webp'
        return None

    LOGO_MAX_HOPS = 3

    async def _logo_host_ok(self, url: str) -> bool:
        """Only public web addresses: never this machine or the local network."""
        try:
            parts = urllib.parse.urlsplit(url)
        except ValueError:
            return False
        host = (parts.hostname or '').lower()
        if parts.scheme not in ('http', 'https') or not host:
            return False
        if host == 'localhost' or host.endswith(('.localhost', '.local', '.lan', '.internal', '.home.arpa')):
            return False
        def public(ip: str) -> bool:
            # Global addresses only: not private, loopback, link-local, shared
            # (carrier-grade NAT), reserved or multicast.
            try:
                a = ipaddress.ip_address(ip.split('%')[0])
            except ValueError:
                return False
            a = getattr(a, 'ipv4_mapped', None) or a
            return a.is_global and not a.is_multicast
        try:
            ipaddress.ip_address(host)
            return public(host)
        except ValueError:
            pass
        try:
            infos = await asyncio.get_running_loop().getaddrinfo(host, None)
        except Exception:
            return True             # the fetch itself will fail; nothing to protect
        return all(public(i[4][0]) for i in infos)

    async def _channel_logo(self, channel: str) -> Optional[Tuple[bytes, str]]:
        meta = self.channel_list.get(channel)
        url = (meta.get('tvg_logo') or '').strip() if isinstance(meta, dict) else ''
        if not url:
            return None
        if url in self._logos:
            self._logos.move_to_end(url)
            return self._logos[url]
        if time.time() - self._logo_failed.get(url, 0) < self.LOGO_RETRY_SECONDS:
            return None
        pending = self._logo_pending.get(url)
        if pending is not None:
            return await asyncio.shield(pending)
        fut = asyncio.get_running_loop().create_future()
        self._logo_pending[url] = fut
        try:
            got = await self._fetch_logo(channel, url)
            fut.set_result(got)
            return got
        except BaseException as e:
            fut.set_result(None)
            raise e
        finally:
            self._logo_pending.pop(url, None)

    async def _fetch_logo(self, channel: str, url: str) -> Optional[Tuple[bytes, str]]:
        got = None
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as http:
                # A redirect is followed by hand, at most LOGO_MAX_HOPS times, so
                # every address is checked before it is asked: a public address
                # must not be able to send the proxy to one inside the network.
                at = url
                for _ in range(self.LOGO_MAX_HOPS + 1):
                    if not await self._logo_host_ok(at):
                        break
                    async with http.get(at, headers={'User-Agent': self.PROVIDER_UA},
                                        allow_redirects=False) as resp:
                        if resp.status in (301, 302, 303, 307, 308):
                            at = urllib.parse.urljoin(at, resp.headers.get('Location') or '')
                            continue
                        if resp.status == 200:
                            # read(n) returns as soon as the first network piece
                            # arrives, which cut bigger logos off partway; keep
                            # reading to the end, stopping once past the cap.
                            buf = bytearray()
                            async for piece in resp.content.iter_chunked(64 * 1024):
                                buf += piece
                                if len(buf) > self.LOGO_MAX_BYTES:
                                    break
                            data = bytes(buf)
                            kind = self._image_type(data)
                            if kind and len(data) <= self.LOGO_MAX_BYTES:
                                got = (data, kind)
                        break
        except Exception as e:
            logger.debug(f"[LOGO] '{channel}': {type(e).__name__}")
        if got is None:
            self._logo_failed[url] = time.time()
            return None
        self._logos[url] = got
        while len(self._logos) > self.LOGO_CACHE:
            self._logos.popitem(last=False)
        return got

    async def handle_logo(self, request: web.Request) -> web.Response:
        """A channel's logo, fetched once from the address in the channel list and
        served from here, so the dashboard only ever loads its own images."""
        got = await self._channel_logo(str(request.query.get('channel') or '')[:300])
        if got is None:
            return web.Response(status=404, headers={'Cache-Control': 'max-age=600'})
        return web.Response(body=got[0], content_type=got[1],
                            headers={'Cache-Control': 'private, max-age=86400',
                                     'X-Content-Type-Options': 'nosniff'})

    def _has_logo(self, channel: str) -> bool:
        meta = self.channel_list.get(channel)
        url = (meta.get('tvg_logo') or '').strip() if isinstance(meta, dict) else ''
        return bool(url) and time.time() - self._logo_failed.get(url, 0) >= self.LOGO_RETRY_SECONDS

    END_NOW_GRACE_SECONDS = 20
    ACCOUNT_INFO_FILE = 'account_info.json'
    ACCOUNT_INFO_MAX_AGE = 23 * 3600

    def _load_account_info(self) -> Dict[str, dict]:
        try:
            if os.path.exists(self.ACCOUNT_INFO_FILE):
                with open(self.ACCOUNT_INFO_FILE, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    return {k: v for k, v in data.items() if isinstance(v, dict)}
        except Exception as e:
            logger.warning(f"Could not read {self.ACCOUNT_INFO_FILE}: {type(e).__name__}")
        return {}

    def _save_account_info(self):
        try:
            tmp = self.ACCOUNT_INFO_FILE + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(self.account_info, f)
            os.replace(tmp, self.ACCOUNT_INFO_FILE)
        except Exception as e:
            logger.warning(f"Could not save {self.ACCOUNT_INFO_FILE}: {type(e).__name__}")

    @staticmethod
    def _parse_account_info(data) -> dict:
        ui = (data or {}).get('user_info') if isinstance(data, dict) else None
        if not isinstance(ui, dict):
            raise ValueError('no account info in the answer')
        def num(v):
            try:
                return int(float(v))
            except (TypeError, ValueError):
                return None
        exp = num(ui.get('exp_date'))
        return {'expires_at': exp if exp and exp > 0 else None,
                'max_connections': num(ui.get('max_connections')),
                'status': str(ui['status'])[:40] if ui.get('status') else None}

    async def check_account_info(self, force: bool = False):
        """Read each account's end date and connection limit from the provider.

        One account at a time, two seconds apart, never while portal requests
        are paused, and an answer under a day old is kept unless forced. The
        address carries the password, so only the account's name is logged."""
        if self.portal_backoff_until is not None and utcnow() < self.portal_backoff_until:
            return
        names = self._account_names()
        now = time.time()
        asked = 0
        for src in list(self.sources):
            url = self._account_info_url(src)
            if not url:
                continue
            aid = self._acct_id(src)
            old = self.account_info.get(aid) or {}
            if not force and now - (old.get('checked_at') or 0) < self.ACCOUNT_INFO_MAX_AGE:
                continue
            if self.portal_backoff_until is not None and utcnow() < self.portal_backoff_until:
                break
            if asked:
                await asyncio.sleep(2)
            asked += 1
            entry = {'expires_at': old.get('expires_at'), 'max_connections': old.get('max_connections'),
                     'status': old.get('status'), 'checked_at': int(time.time()), 'error': None}
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as http:
                    async with http.get(url, headers={'User-Agent': self.PROVIDER_UA}) as resp:
                        if resp.status != 200:
                            raise ValueError(f'HTTP {resp.status}')
                        data = await resp.json(content_type=None)
                entry.update(self._parse_account_info(data))
            except Exception as e:
                # Only our own messages are kept: an aiohttp error's text can be
                # the address itself, and that carries the password.
                msg = str(e) if type(e) is ValueError else type(e).__name__
                entry['error'] = msg[:80]
                logger.info(f"[EXPIRY] {names.get(aid, 'account')}: could not read its end date ({entry['error']})")
            self.account_info[aid] = entry
        if asked:
            self._save_account_info()
        self._warn_expiring(names)

    def _expiry_days(self, aid: str) -> Optional[int]:
        exp = (self.account_info.get(aid) or {}).get('expires_at')
        if not exp:
            return None
        return math.ceil((exp - time.time()) / 86400)

    def _warn_expiring(self, names: Dict[str, str]):
        """Log once a day for each account ending within a week, or already ended."""
        today = time.strftime('%Y-%m-%d')
        for aid in [self._acct_id(src) for src in self.sources]:
            if aid not in self.account_info:
                continue
            days = self._expiry_days(aid)
            if days is None or days > 7 or self._expiry_warned.get(aid) == today:
                continue
            self._expiry_warned[aid] = today
            name = names.get(aid, 'An account')
            if days <= 0:
                logger.warning(f"[EXPIRY] {name} has expired")
                self.notify('account_expiring', f"{name} has ended",
                            f"{name} no longer works. Renew it with the provider.", key=f"exp:{aid}:{today}")
            else:
                plural = 's' if days != 1 else ''
                logger.warning(f"[EXPIRY] {name} expires in {days} day{plural}")
                self.notify('account_expiring', f"{name} ends in {days} day{plural}",
                            f"Renew {name} with the provider before it stops working.", key=f"exp:{aid}:{today}")

    def _account_info_url(self, src) -> Optional[str]:
        """Where to read this account's end date: from its list's own link, or
        else from the account inside the stream links it handed out."""
        url = account_info_url(src.url)
        if url:
            return url
        for link in itertools.islice((self.channel_cache.get(src.priority) or {}).values(), 20):
            url = account_info_url_from_stream(link)
            if url:
                return url
        return None

    def _account_info_reported(self, src) -> Optional[bool]:
        """Whether this account's links carry its details: None until its
        channel list has been read (just after a start), so the page does not
        say "not available" before it knows."""
        if self._account_info_url(src):
            return True
        return False if src.priority in self.channel_cache else None

    def _kick_account_info(self, force: bool = False):
        if self._account_info_task is not None and not self._account_info_task.done():
            return False
        self._account_info_task = asyncio.create_task(self.check_account_info(force=force))
        return True

    def _end_serve(self, channel_name: str):
        """Forget a channel's serve state and give back the account it held.

        Ending an ingest (ENDLIST) without releasing the account left it
        reserved for as long as Emby kept listing the session: nothing else
        could reach it once the serve was gone."""
        serve = self.channel_serves.pop(channel_name, None)
        if serve is None:
            return
        serve.ended = True
        if serve.source is not None and serve.stream_key:
            serve.source.remove_stream(serve.stream_key)
            self.stream_source_map.pop(serve.stream_key, None)
            serve.source = None

    def _drop_stream_key(self, key: str):
        """Forget one ingest completely: its stream entry and the account it holds."""
        stream = self.active_streams.pop(key, None)
        if stream is not None and stream.source is not None:
            stream.source.remove_stream(key)
        for source in self.sources:
            if key in source.active_streams:
                source.remove_stream(key)
        self.stream_source_map.pop(key, None)
        self.stream_assign_time.pop(key, None)

    def _release_idle_serves(self):
        """
        Release the account of any channel whose ingest has stopped reloading.

        No reloads means nothing is pulling from the provider, so there is no
        connection to protect. Emby may still list the session (a paused TV,
        an ingest it has parked), which is why the stream entry itself is left
        alone for the normal cleanup to decide on. Billing stops at the last
        reload, and if playback resumes the next reload simply picks an account.
        """
        if not FailoverTuning.serve_playlist or FailoverTuning.idle_release_minutes <= 0:
            return
        limit = timedelta(minutes=FailoverTuning.idle_release_minutes)
        now = utcnow()
        for ch, serve in list(self.channel_serves.items()):
            if serve.source is None or serve.last_request is None:
                continue
            if now - serve.last_request < limit:
                continue
            if serve.master and self._viewer_present(serve):
                continue            # it plays straight from the provider, on this account
            src = serve.source
            if serve.stream_key:
                src.remove_stream(serve.stream_key, until=serve.last_request)
            idle_min = (now - serve.last_request).total_seconds() / 60
            logger.info(f"[IDLE] '{ch}' no playlist reloads for {idle_min:.0f}m - "
                       f"releasing source {src.priority} (ingest paused or stopped)")
            serve.source = None
            serve.edge_url = None
            serve.released_at = serve.last_request
            serve.last_request = None      # a resume must not look like starvation
            serve.pace.reset()
            serve.slow = serve.slow_since = None
            serve.idle = True
    
    def _emby_judges(self) -> bool:
        """
        Can Emby's session list say that nobody is watching?

        Only while it is answering, and has been for long enough that a stream
        it does not list really is missing. With no media server set up, a wrong
        key, a server that is not Emby, or one that is down or just restarted,
        its silence says nothing: streams are then judged by the player's own
        playlist reloads.
        """
        if not self.emby_api_key or self.emby_sessions_time is None or self._emby_since is None:
            return False
        now = utcnow()
        return ((now - self.emby_sessions_time).total_seconds() <= self._emby_quiet_seconds()
                and (now - self._emby_since).total_seconds() >= FailoverTuning.ghost_unconfirmed_timeout)

    @staticmethod
    def _emby_quiet_seconds() -> float:
        """This long without a good answer and Emby counts as not answering."""
        return max(30, FailoverTuning.poll_interval * 4)

    def _ghost_reason(self, stream: ActiveStream) -> Optional[str]:
        return stream.ghost_reason() if self._emby_judges() else None

    async def cleanup_stale_streams(self):
        """Remove streams that haven't been seen recently"""
        self._release_idle_serves()
        # Was 60s, which fired at the same moment as the failover threshold and
        # tore the stream down (releasing its account) before failover could run.
        stale_timeout = FailoverTuning.ghost_confirm_timeout
        pending_retry_timeout = FailoverTuning.failover_hold_seconds  # was 120
        failed_cleanup_timeout = 300  # 5 minutes max for failed streams
        
        streams_to_remove = []
        pending_to_remove = []
        
        for stream_key, stream in self.active_streams.items():
            idle = stream.idle_time()
            
            # A stream awaiting reassignment is governed by the failover hold, not
            # by idle time. idle_time() is reset by confirm_from_emby() every poll
            # the channel is visible, so a flickering channel could sit in
            # pending_retries forever while its account stayed reserved.
            if stream.failover_pending and stream.failover_time:
                held = (utcnow() - stream.failover_time).total_seconds()
                if held < FailoverTuning.failover_hold_seconds:
                    continue
                logger.info(f"Failover hold expired for '{stream.channel_name}' after {held:.0f}s - "
                           f"releasing source "
                           f"{stream.source.priority if stream.source else 'n/a'}")
                if stream_key in self.pending_retries:
                    pending_to_remove.append(stream_key)
                streams_to_remove.append(stream_key)
                continue
            
            # Check if pending retry has timed out (Emby never reconnected)
            if stream_key in self.pending_retries:
                if idle > pending_retry_timeout:
                    # Emby didn't reconnect in time - clean up
                    pending_to_remove.append(stream_key)
                    streams_to_remove.append(stream_key)
                    logger.info(f"Cleaning up stale pending retry: '{stream.channel_name}' (idle {idle:.0f}s)")
                continue
            
            # Clean up FAILED streams that have been idle too long
            if stream.state == StreamState.FAILED and idle > failed_cleanup_timeout:
                streams_to_remove.append(stream_key)
                logger.info(f"Cleaning up old failed stream: '{stream.channel_name}' (idle {idle:.0f}s)")
                continue
            
            # Clean up dead streams. ghost_reason() distinguishes a tune that
            # never landed from one that played fine and ended; the old code
            # logged both as "never confirmed by Emby", which made healthy
            # multi-hour sessions look like failures in the log.
            ghost_reason = self._ghost_reason(stream)
            if ghost_reason and stream.last_emby_confirm is None:
                # A tune-in Emby has not confirmed yet may simply not have
                # had video yet, because the proxy is still fighting for it:
                # a refusal hold, or a reload walking the accounts. Cleaning
                # it up then made its next reload look like a leftover
                # stream, which was ended: LIFETIME HD on 2026-12-15 17:56
                # lost a waiting viewer a minute. The hold is capped, so this
                # only delays the cleanup.
                sv = self.channel_serves.get(stream.channel_name)
                holding = (sv is not None and sv.refusal_hold_since is not None
                           and (utcnow() - sv.refusal_hold_since).total_seconds()
                           <= FailoverTuning.refusal_hold_seconds + 30)
                if (sv is not None and sv.stream_key == stream_key and not sv.ended
                        and (holding or sv.lock.locked())):
                    continue
            if ghost_reason:
                streams_to_remove.append(stream_key)
                logger.info(f"[STREAM CLEANUP] '{stream.channel_name}' from {stream.client_ip} - "
                           f"{ghost_reason}")
                continue
            
            if idle > stale_timeout:
                # Only remove if not in STARTING state (give new streams time)
                if stream.state != StreamState.STARTING or stream.time_since_started() > 60:
                    streams_to_remove.append(stream_key)
        
        # Clean up pending retries first
        for stream_key in pending_to_remove:
            if stream_key in self.pending_retries:
                del self.pending_retries[stream_key]
        
        for stream_key in streams_to_remove:
            stream = self.active_streams[stream_key]
            
            # Only try to remove from source if source exists
            sv = self.channel_serves.get(stream.channel_name)
            if stream.source is not None and stream_key not in stream.source.active_streams:
                # The account was already handed back (idle release, or the
                # channel was given up on) and its watch time charged then, so
                # there is nothing left to bill. Saying "released ... (watched
                # 0.0s)" read like a failed stream.
                state_str = f" ({stream.state.value})" if stream.state != StreamState.PLAYING else ""
                why = (f"after no playlist requests since {_to_local(sv.released_at):%H:%M:%S}"
                       if sv is not None and sv.idle and sv.released_at else "earlier")
                logger.info(f"[STOP] '{stream.channel_name}' - viewer gone{state_str}. Source "
                           f"{stream.source.priority} was already handed back {why}; "
                           f"its watch time was counted then")
            elif stream.source is not None:
                duration = stream.source.remove_stream(stream_key)
                state_str = f" ({stream.state.value})" if stream.state != StreamState.PLAYING else ""
                logger.info(f"[STOP] '{stream.channel_name}' - source {stream.source.priority} "
                           f"released for {stream.client_ip} (watched {duration.total_seconds():.1f}s){state_str}")
            else:
                logger.info(f"[STOP] '{stream.channel_name}' (discovered) removed for {stream.client_ip}")
            
            del self.active_streams[stream_key]
            
            # Note the cleanup. If a request for this channel arrives within
            # seconds, repeatedly, it is an orphaned ffmpeg resurrecting a
            # stream nobody is watching, not a viewer.
            prev = self.recent_cleanups.get(stream.channel_name)
            count = prev[1] if prev else 0
            self.recent_cleanups[stream.channel_name] = (utcnow(), count)
            
            # Drop the channel's serve state too, so the next tune picks a
            # source fresh (respecting cooldown) instead of silently resuming on
            # whatever account it was last using with a stale edge URL.
            serve = self.channel_serves.get(stream.channel_name)
            if serve is not None and serve.stream_key == stream_key:
                del self.channel_serves[stream.channel_name]
                # A reload may still be running on it; ended, it can take no
                # account and moves nobody's stream (the account was released
                # with the stream above).
                serve.ended = True
                serve.source = None
            
            if stream_key in self.stream_source_map:
                del self.stream_source_map[stream_key]
            self.stream_assign_time.pop(stream_key, None)
            
            # Clear failed sources for this channel after successful viewing
            if stream.channel_name in self.failed_sources:
                if stream.state != StreamState.FAILED:
                    del self.failed_sources[stream.channel_name]
    
    async def cleanup_old_failures(self):
        """Clean up old failure records"""
        self._prune_burst_waits()
        # Reset source failure counts periodically
        for source in self.sources:
            source.reset_failures()
        
        # Clear old failed source records (older than 5 minutes)
        # This allows retrying previously failed sources after some time
        now = utcnow()
        channels_to_clear = []
        for channel_name in self.failed_sources:
            # Check if any active stream is using this channel
            has_active = any(s.channel_name == channel_name for s in self.active_streams.values())
            if not has_active:
                channels_to_clear.append(channel_name)
        
        for channel in channels_to_clear:
            del self.failed_sources[channel]
    
    async def periodic_tasks(self, app):
        """Background tasks"""
        logger.info("Background tasks started")
        poll_count = 0
        
        while True:
            await asyncio.sleep(FailoverTuning.poll_interval)
            poll_count += 1
            await self._periodic_step(poll_count)

    async def _periodic_step(self, poll_count: int):
        """One pass of the background loop. Each step runs on its own: one that
        fails is logged (once a minute at most) and the rest still run, so a bad
        file or an odd answer can never stop failover, cleanup or the daily reset."""
        async def step(name, fn, *args, **kwargs):
            try:
                result = fn(*args, **kwargs)
                if asyncio.iscoroutine(result):
                    await result
            except asyncio.CancelledError:
                raise
            except Exception:
                now = time.time()
                if now - self._step_errors.get(name, 0) > 60:
                    self._step_errors[name] = now
                    logger.exception(f"Background step '{name}' failed; the other steps carry on")

        await step('provider code judging', self.code_stats.evaluate)
        await step('provider code save', self.code_stats.save)
        await step('play history save', self.play_stats.save)
        await step('notifications', self._check_notify_states)
        await step('held notifications', self._flush_held_notifications)
        # Poll Emby for active sessions
        await step('Emby poll', self.poll_emby_sessions)
        # Cleanup stale streams every 10 seconds
        if poll_count % 2 == 0:
            await step('stale stream cleanup', self.cleanup_stale_streams)
        # Check watch time limits and cleanup old failures every 60 seconds
        if poll_count % 12 == 0:
            for source in self.sources:
                await step('watch time limit', source.check_watch_time_limit, max_hours=self.watch_cap_hours)
            await step('old failure cleanup', self.cleanup_old_failures)

        def daily_reset():
            if self.next_daily_reset and utcnow() >= self.next_daily_reset:
                self.next_daily_reset = next_daily_time(utcnow(), self.daily_reset)
                try:
                    self.reset_account_usage(f"daily reset at {self.daily_reset}")
                except Exception:
                    # Try again in five minutes rather than leave every account
                    # at its cap until tomorrow (and not every 5 s either).
                    self.next_daily_reset = utcnow() + timedelta(minutes=5)
                    raise
        await step('daily reset', daily_reset)
        # Retest down channels often: a viewer whose channel dropped is
        # sitting there waiting for it, and a restore should feel automatic.
        retest_polls = max(1, round(FailoverTuning.down_retest_seconds
                                    / max(1, FailoverTuning.poll_interval)))
        if poll_count % retest_polls == 0:
            await step('down channel retest', self.retest_down_channels)
        await step('provider outage check', self.kick_outage_check)
        await step('provider outage alert', self._maybe_alert_outage)
        if time.time() >= self._account_info_next:
            self._account_info_next = time.time() + 3600
            await step('account end dates', self._kick_account_info)
    
    async def start_background_tasks(self, app):
        logger.info("Initializing channel cache at startup...")
        await self.refresh_channel_cache()
        logger.info(f"Startup cache ready: {len(self.channel_list)} channels")
        
        app['periodic_task'] = asyncio.create_task(self.periodic_tasks(app))
        app['video_import'] = self._spawn(self._import_dropped_videos())
    
    async def cleanup_background_tasks(self, app):
        for name, save in (('viewing history', self.viewing.save),
                           ('play history', lambda: self.play_stats.save(force=True)),
                           ('provider code history', lambda: self.code_stats.save(force=True))):
            try:
                save()
            except Exception as e:
                logger.warning(f"Could not save {name} at shutdown: {_err(e)}")
        if self._outage_task is not None and not self._outage_task.done():
            self._outage_task.cancel()
        await self.stop_background()
        app['periodic_task'].cancel()
        try:
            await app['periodic_task']
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.warning(f"Background tasks had stopped with an error: {_err(e)}")
    
    def _audio_status(self, channel: str) -> Optional[str]:
        """What the dashboard shows for a channel's audio (see audio_fix)."""
        kind = self._audio_kind.get(channel)
        if kind == 'fixed' and not FailoverTuning.audio_fix:
            return 'main_off'
        return kind

    async def handle_status(self, request: web.Request) -> web.Response:
        """Status endpoint"""
        streams_info = []
        for stream_key, stream in self.active_streams.items():
            # Handle discovered streams (no source)
            is_discovered = stream.source is None
            source_priority = stream.source.priority if stream.source else None
            # The serve's own reload time, not last_seen: last_seen is also
            # bumped by every Emby poll, so a paused TV looked freshly reloaded.
            sv = self.channel_serves.get(stream.channel_name)
            released = bool(sv and sv.idle and sv.released_at)
            last_reload = (sv.last_request or sv.released_at) if sv else stream.last_seen
            playback = stream.playback_duration()
            if released and stream.first_seen_playing:
                playback = max(0.0, (sv.released_at - stream.first_seen_playing).total_seconds())
            
            streams_info.append({
                'channel': stream.channel_name,
                'client_ip': stream.client_ip,
                'source_priority': source_priority,
                'state': stream.state.value,
                'duration_seconds': int(stream.duration().total_seconds()),
                'playback_seconds': int(playback),
                'last_seen_seconds_ago': int(stream.idle_time()),
                'last_reload_seconds_ago': (int((utcnow() - last_reload).total_seconds())
                                            if last_reload else None),
                'released': released,
                'last_emby_confirm_seconds_ago': int(stream.seconds_since_emby_confirm()) if stream.last_emby_confirm else None,
                'consecutive_missing': stream.consecutive_missing,
                'retry_count': stream.retry_count,
                'discovered': is_discovered,
                'is_ghost': self._ghost_reason(stream) is not None,
                'ghost_reason': self._ghost_reason(stream),
                'failover_pending': stream.failover_pending,
                'audio': self._audio_status(stream.channel_name),
                'slow': None if released else self._slow_status(sv),
                'recording': stream.channel_name in self.emby_recordings,
                'logo': self._has_logo(stream.channel_name),
                'viewers': self._viewers_for(stream),
                'source_held_seconds': (
                    int((utcnow() - stream.failover_time).total_seconds())
                    if stream.failover_pending and stream.failover_time else None
                )
            })
        
        sources_info = []
        for i, source in enumerate(self.sources):
            sources_info.append({
                'index': i + 1,
                'priority': source.priority,
                'name': source.name,
                'marked_unavailable': source.marked_unavailable,
                'active_streams': len(source.active_streams),
                'total_watch_time_seconds': int(source.get_current_watch_time().total_seconds()),
                'recent_failures': source.recent_failures,
                'early_failures': source.early_failures,
                'late_failures': source.late_failures,
                'last_assigned_seconds_ago': (
                    int((utcnow() - source.last_assigned).total_seconds())
                    if source.last_assigned else None
                ),
                'cooldown_remaining_seconds': int(source.cooldown_remaining()),
                **self._account_info_status(source),
                'has_source_problems': source.has_source_problems()
            })
        
        # Down channels info
        serves_info = []
        for ch, sv in self.channel_serves.items():
            serves_info.append({
                'channel': ch,
                'source_priority': sv.source.priority if sv.source else None,
                'rotations': sv.rotations,
                'fetches': sv.total_fetches,
                'failures': sv.total_failures,
                'seconds_since_good': int(sv.stale_seconds()) if sv.last_good_time else None,
                'minutes_on_source': int((utcnow() - sv.source_since).total_seconds() / 60),
                'attempts_on_source': sv.attempts_on_source
            })
        
        down_channels_info = []
        now = utcnow()
        for channel_name, (marked_time, last_test) in self.provider_down_channels.items():
            down_channels_info.append({
                'channel': channel_name,
                'down_since': _to_local(marked_time).isoformat(),
                'down_minutes': int((now - marked_time).total_seconds() / 60),
                'last_test': _to_local(last_test).isoformat(),
                'last_test_minutes_ago': int((now - last_test).total_seconds() / 60)
            })
        
        full = {
            'mode': 'HLS Playlist Proxy' if FailoverTuning.serve_playlist else 'HLS Redirect Proxy with Failover',
            'serve_playlist': bool(FailoverTuning.serve_playlist),
            'channel_serves': serves_info,
            'portal_backoff_active': self._in_portal_backoff(),
            'portal_backoff_seconds_left': (
                int((self.portal_backoff_until - utcnow()).total_seconds())
                if self.portal_backoff_until else 0
            ),
            'provider_outage': self._outage_status(),
            'total_sources': len(self.sources),
            'available_sources': sum(1 for s in self.sources if s.is_available()),
            'marked_sources': sum(1 for s in self.sources if s.marked_unavailable),
            'problematic_sources': sum(1 for s in self.sources if s.has_source_problems()),
            'active_streams': len(self.active_streams),
            'ghost_streams': sum(1 for s in self.active_streams.values() if self._ghost_reason(s)),
            'held_sources': sum(1 for s in self.active_streams.values() if s.failover_pending),
            'pending_retries': len(self.pending_retries),
            'cached_channels': len(self.channel_list),
            'provider_down_channels': len(self.provider_down_channels),
            'emby_configured': bool(self.emby_api_key),
            'emby_url': self.emby_url if self.emby_api_key else None,
            'emby_sessions_count': len(self.emby_sessions),
            'media_servers': self._media_servers_status(),
            'watch_cap_seconds': int(self.watch_cap_hours * 3600),
            'daily_reset': self.daily_reset or None,
            'next_daily_reset_seconds': (
                int((self.next_daily_reset - utcnow()).total_seconds())
                if self.next_daily_reset else None
            ),
            'streams': streams_info,
            'sources': sources_info,
            'down_channels': down_channels_info,
            'provider_codes_attention': [
                {'label': ('a 200 page' if c['body'] else str(c['status'])), 'count': c['count']}
                for c in self.code_stats.summary(names=self._account_names()) if c['attention']
            ],
        }
        return web.json_response(self._viewer_status(full) if self._is_viewer(request) else full)

    def _account_info_status(self, source) -> dict:
        aid = self._acct_id(source)
        info = self.account_info.get(aid) or {}
        return {'expires_at': info.get('expires_at'),
                'expires_in_days': self._expiry_days(aid),
                'max_connections': info.get('max_connections'),
                'account_status': info.get('status'),
                'account_info_checked_at': info.get('checked_at'),
                'account_info_error': info.get('error'),
                'account_info_reported': self._account_info_reported(source)}

    @staticmethod
    def _is_viewer(request) -> bool:
        """A signed-in non-admin. Sign-in off, or an internal call, gets the admin view."""
        user = request.get('user') if request is not None and hasattr(request, 'get') else None
        return bool(user) and user.get('role') != 'admin'

    VIEWER_STATUS_KEYS = ('serve_playlist', 'portal_backoff_active', 'portal_backoff_seconds_left',
                          'total_sources', 'available_sources', 'active_streams', 'pending_retries',
                          'provider_down_channels', 'down_channels', 'emby_configured', 'media_servers',
                          # Harmless facts the Guide shows everyone.
                          'cached_channels', 'emby_sessions_count', 'watch_cap_seconds', 'daily_reset')
    VIEWER_STREAM_KEYS = ('channel', 'logo', 'state', 'playback_seconds', 'released', 'discovered', 'is_ghost', 'slow', 'recording',
                          'retry_count', 'failover_pending', 'last_reload_seconds_ago')

    def _viewer_status(self, full: dict) -> dict:
        """/status for a viewer: a whitelist, so a new admin field never leaks by default."""
        out = {k: full.get(k) for k in self.VIEWER_STATUS_KEYS}
        out['viewer'] = True
        outage = full.get('provider_outage') or {}
        out['provider_outage'] = {k: outage.get(k) for k in ('active', 'checking', 'since_epoch')}
        streams = []
        for st in full.get('streams', []):
            v = {k: st.get(k) for k in self.VIEWER_STREAM_KEYS}
            v['viewers'] = [{'name': first_name(w.get('user_name')),
                             'device': device_type(w.get('device_name'), w.get('client')),
                             'is_paused': bool(w.get('is_paused'))} for w in st.get('viewers') or []]
            streams.append(v)
        out['streams'] = streams
        return out

    def _account_names(self) -> Dict[str, str]:
        return {self._acct_id(s): (s.name or f"Account {i}") for i, s in enumerate(self.sources, 1)}

    async def handle_provider_codes(self, request: web.Request) -> web.Response:
        return web.json_response({
            'codes': self.code_stats.summary(names=self._account_names()),
            'since_seconds_ago': (int(time.time() - self.code_stats.since)
                                  if self.code_stats.since else None),
            'min_events': ProviderCodeStats.MIN_EVENTS,
            'hint': self.code_stats.default_hint(),
        }, headers={'Cache-Control': 'no-store'})

    async def handle_provider_codes_dismiss(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            data = await request.json()
            key = str(data.get('key', ''))
        except (ValueError, AttributeError):
            return web.json_response({'ok': False, 'error': 'Expected JSON with a key'}, status=400)
        if not self.code_stats.dismiss(key):
            return web.json_response({'ok': False, 'error': 'That code is no longer in the history'}, status=404)
        return web.json_response({'ok': True})

    async def handle_provider_codes_clear(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        self.code_stats.clear()
        logger.info("Provider code history cleared from the dashboard")
        return web.json_response({'ok': True})
    
    async def handle_dashboard(self, request: web.Request) -> web.Response:
        """Serve the dashboard with a script policy that names its own inline
        scripts by hash, so no other inline script can run."""
        dashboard_path = Path('dashboard.html')
        try:
            body, csp = self._dashboard_with_csp(dashboard_path)
        except FileNotFoundError:      # missing, or swapped out during an update
            return web.Response(text="Dashboard not found", status=404)
        headers = {'Content-Security-Policy': self._frame_csp(csp), 'Vary': 'Accept-Encoding'}
        if 'gzip' in request.headers.get('Accept-Encoding', '').lower():
            packed = self.__dict__.get('_dashboard_gz')
            if packed is None or packed[0] is not body:      # once per version of the page
                packed = self._dashboard_gz = (body, gzip.compress(body, 6))
            body = packed[1]
            headers['Content-Encoding'] = 'gzip'
        return web.Response(body=body, content_type='text/html', charset='utf-8', headers=headers)

    def _dashboard_with_csp(self, path: Path) -> Tuple[bytes, str]:
        """The page and its policy, worked out again only when the file changes."""
        st = path.stat()
        stamp = (st.st_mtime_ns, st.st_size)
        cached = self.__dict__.get('_dashboard_cache')
        if cached and cached[0] == stamp:
            return cached[1], cached[2]
        body = path.read_bytes()
        # Browsers hash a script after turning CR LF and lone CR into LF, so a copy
        # saved with Windows line ends still matches. Scripts with attributes are
        # not listed and would be blocked; the page has none.
        hashes = ' '.join("'sha256-" + base64.b64encode(hashlib.sha256(
                              block.replace(b'\r\n', b'\n').replace(b'\r', b'\n')).digest()).decode() + "'"
                          for block in re.findall(rb'<script>(.*?)</script>', body, re.S))
        if re.search(rb'<script\s[^>]*>\s*\S', body):
            logger.warning("[DASHBOARD] a <script> with attributes has inline code; the page policy will block it")
        csp = self.DASHBOARD_CSP.replace("script-src 'self';", f"script-src 'self' {hashes};" if hashes else "script-src 'self';")
        self._dashboard_cache = (stamp, body, csp)
        return body, csp
    
    # --- Outage videos: serving -------------------------------------------
    OUTAGE_CHECK_SECONDS = 60      # how often a suspected or confirmed outage is checked
    OUTAGE_WINDOW_SECONDS = 120    # tune-in failures this close together are looked at together
    OUTAGE_ALERT_SECONDS = 120     # an outage must last this long before anyone is alerted
    LOOP_VIEWER_FORGET = 60        # a loop viewer that stopped reloading this long is gone

    def _video_folder(self, kind: str) -> Tuple[Path, str]:
        custom = self.videos_dir / 'custom' / kind
        if (custom / 'index.json').is_file():
            return custom, 'custom'
        return self.default_videos_dir / kind, 'default'

    def _activate_video(self, kind: str):
        """(Re)load the video a kind uses now: the custom one if there is one."""
        self._video_gen += 1
        self._install_video(kind, self._pick_video(kind, self._video_gen))

    async def _activate_video_async(self, kind: str):
        """The same, reading the files off the event loop (streams keep moving)."""
        self._video_gen += 1
        gen = self._video_gen
        video = await asyncio.get_running_loop().run_in_executor(None, self._pick_video, kind, gen)
        self._install_video(kind, video)
        if kind == CARD_VIDEO:
            self._remake_cards()

    def _install_video(self, kind: str, video: Optional['LoopVideo']):
        if video is None:
            self.loop_videos.pop(kind, None)
            return
        self.loop_videos[kind] = video
        logger.info(f"[VIDEO] {VIDEO_LABELS[kind]} video ready ({video.source}, "
                    f"{video.loop_seconds:.0f}s loop)")

    def _pick_video(self, kind: str, gen: int) -> Optional['LoopVideo']:
        """Load the custom video, else the default; None if neither loads."""
        folder, source = self._video_folder(kind)
        try:
            return load_loop_video(kind, folder, source, gen)
        except Exception as e:
            if source == 'custom':
                logger.error(f"[VIDEO] the custom {VIDEO_LABELS[kind].lower()} video could not be "
                             f"loaded ({_err(e)}) - using the default")
                try:
                    return load_loop_video(kind, self.default_videos_dir / kind, 'default', gen)
                except Exception as e2:
                    logger.error(f"[VIDEO] default {kind} video missing or damaged: {_err(e2)}")
                    return None
            logger.error(f"[VIDEO] default {kind} video missing or damaged: {_err(e)}")
            return None

    def _load_videos(self):
        for kind in VIDEO_KINDS:
            self._activate_video(kind)

    def provider_down(self) -> bool:
        """True once checks have confirmed the provider as a whole is down.

        A provider-wide pause alone is not enough: one channel refused on
        several accounts can start one, and telling every viewer the provider
        is out would be wrong. The pause makes the app check, on a different
        channel, as soon as it lifts. A rate limit is never an outage."""
        return self.outage_since is not None

    def _note_channel_ok(self, channel_name: str):
        """A channel just played or passed a check: it works, and so does the provider."""
        self.channel_ok_at[channel_name] = time.monotonic()
        self._last_good_channel = channel_name
        self._outage_failures.clear()
        self._outage_bad.clear()                 # a false alarm forgets what it suspected
        self.outage_suspected = False
        if self.outage_since is not None:
            self._clear_outage(f"'{channel_name}' is playing again")

    def _note_outage_failure(self, channel_name: str):
        """A tune-in got nothing from any account. Two different channels like
        that close together is a reason to check the provider as a whole; one
        channel never is (it can be down on its own). During a rate limit a
        failed tune-in usually never asked the provider, so it says nothing."""
        if self.portal_rate_limited:
            return
        now = time.monotonic()
        self._outage_failures.append((now, channel_name))
        while self._outage_failures and now - self._outage_failures[0][0] > self.OUTAGE_WINDOW_SECONDS:
            self._outage_failures.popleft()
        self._outage_bad |= {c for _, c in self._outage_failures}
        if len({c for _, c in self._outage_failures}) >= 2 and not self.outage_suspected \
                and self.outage_since is None:
            self.outage_suspected = True
            logger.info("[OUTAGE] tune-ins on more than one channel just failed on every "
                        "account - checking whether the provider itself is down")

    def _maybe_alert_outage(self):
        """Send the provider-down alert once the outage has lasted OUTAGE_ALERT_SECONDS.
        Short blips (a minute of timeouts while the last good playlist keeps
        viewers watching) are logged but never alerted."""
        if self.outage_since is None or self._outage_alerted:
            return
        secs = (utcnow() - self.outage_since).total_seconds()
        if secs < self.OUTAGE_ALERT_SECONDS:
            return
        self._outage_alerted = True
        self._notify_sent.pop('provider_down:outage-up', None)
        self.notify('provider_down', 'The provider is down',
                    f"Tune-ins have failed on every account for {secs / 60:.0f} min. New tune-ins get "
                    f"the provider-down video until it answers; channels already playing are kept "
                    f"going where they can.", key='outage-down')

    def _clear_outage(self, why: str):
        if self.outage_since is not None:
            secs = (utcnow() - self.outage_since).total_seconds()
            mins = secs / 60
            logger.warning(f"[OUTAGE] provider is back ({why}) after {mins:.0f} min - "
                           f"ending the provider-down video")
            if self._outage_alerted:
                self._notify_sent.pop('provider_down:outage-down', None)
                self.notify('provider_down', 'The provider is back',
                            f"Channels tune in again after {mins:.0f} min down.", key='outage-up')
            else:
                logger.info(f"[OUTAGE] the provider answered again after {secs:.0f}s - too short to alert")
        self._outage_alerted = False
        self.outage_since = None
        self.outage_suspected = False
        self._outage_failures.clear()
        self._outage_bad.clear()

    def _probe_channels(self) -> List[str]:
        """Channels to check the provider with, best first: ones that played
        most recently, then the rest of the lineup. Never one of the channels
        whose failures raised the suspicion - that channel may simply be dead,
        and checking it would call a working provider down."""
        bad = self._outage_bad | {c for _, c in self._outage_failures}
        ok = lambda c: (c not in bad and not self.is_channel_down(c)
                        and (not self.channel_list or c in self.channel_list))
        recent = [c for c, _ in sorted(self.channel_ok_at.items(), key=lambda kv: -kv[1]) if ok(c)]
        rest = [c for c in self.channel_list if ok(c) and c not in recent]
        return recent + rest

    def kick_outage_check(self):
        """Run check_provider_outage in the background, one at a time: its
        checks can take a while when the provider hangs, and the other
        background steps must not wait for them."""
        if self._outage_task is None or self._outage_task.done():
            self._outage_task = asyncio.create_task(self.check_provider_outage())
            self._outage_task.add_done_callback(self._outage_check_done)

    def _outage_check_done(self, task: asyncio.Task):
        if task.cancelled():
            return
        e = task.exception()
        if e is not None:
            now = time.monotonic()
            if now - getattr(self, '_outage_err_logged', -1e9) >= 60:
                self._outage_err_logged = now
                logger.error(f"[OUTAGE] the provider outage check failed: {_err(e)}")

    async def check_provider_outage(self):
        """Confirm a suspected outage, or see whether a confirmed one is over.

        Runs at most once a minute, and never during a pause or rate limit
        (the last thing to do then is add requests). A suspicion is confirmed
        only when the check fails on several accounts in a row; while the
        outage lasts one account is tried each minute, and the first answer
        ends it."""
        self._prune_loop_viewers()
        if not self.sources:
            return
        if self.portal_backoff_until is not None and not self.portal_rate_limited:
            # A pause is the app's own verdict that the provider is refusing
            # us; when it lifts, check before letting viewers back in.
            self.outage_suspected = True
        if self.outage_since is None and not self.outage_suspected:
            return
        # Never during a pause or a rate limit (in a rate limit the window can
        # look open: that opening belongs to a viewer's tune-in).
        if self._in_portal_backoff() or self.portal_rate_limited:
            return
        mono = time.monotonic()
        if mono < self._outage_next_check:
            return
        self._outage_next_check = mono + self.OUTAGE_CHECK_SECONDS
        candidates = self._probe_channels()
        if not candidates:
            self.outage_suspected = False
            return
        was_confirmed = self.outage_since is not None
        played_before = max(self.channel_ok_at.values(), default=0.0)
        if was_confirmed:
            # One account a minute, on a different channel each time, so one
            # channel that happens to be dead cannot keep the outage going.
            plan = [candidates[self._outage_probe_turn % len(candidates)]]
            self._outage_probe_turn += 1
        else:
            # Confirm on up to 3 accounts, spread over 2 channels when there are.
            tries = min(3, len(self.sources))
            pick = candidates[:2]
            plan = [pick[i % len(pick)] for i in range(tries)]
        for channel in plan:
            works = await self.test_channel_health(channel)
            if works:
                self._note_channel_ok(channel)
                return
            if works is None:
                return                       # no free account to ask: says nothing
            if self.portal_rate_limited:
                return                       # asked too often: not an outage
        # Something may have played while the checks ran (a stream still
        # reloading fine): that is an answer from the provider, and it wins.
        if (was_confirmed or not self.outage_suspected or self.outage_since is not None
                or max(self.channel_ok_at.values(), default=0.0) != played_before):
            return
        if self.outage_since is None:
            self.outage_since = utcnow()
            self.outage_suspected = False
            logger.warning(f"[OUTAGE] the provider is down: {', '.join(sorted(set(plan)))} failed on "
                           f"{len(plan)} account(s) after tune-ins failed everywhere. New tune-ins get "
                           f"the provider-down video until it answers (checked every "
                           f"{self.OUTAGE_CHECK_SECONDS}s). The alert goes out if it lasts "
                           f"{self.OUTAGE_ALERT_SECONDS // 60} min.")
            self._outage_alerted = False

    def _serving_live(self, channel_name: str) -> bool:
        serve = self.channel_serves.get(channel_name)
        return serve is not None and bool(serve.last_good_body) and not serve.ended

    def _prune_loop_viewers(self):
        mono = time.monotonic()
        for key, v in list(self.loop_viewers.items()):
            if mono - v.last > self.LOOP_VIEWER_FORGET:
                del self.loop_viewers[key]
        live = {(v.kind, v.video.gen) for v in self.loop_viewers.values()}
        live |= {(k, v.gen) for k, v in self.loop_videos.items()}
        for key in [k for k in self._loop_gens if k not in live]:
            del self._loop_gens[key]

    def _loop_response(self, viewer: 'LoopViewer', request: web.Request) -> web.Response:
        viewer.last = time.monotonic()
        base = self.get_proxy_base_url(request)
        kind, gen = viewer.kind, viewer.video.gen
        body = viewer.video.playlist(lambda n: f"{base}/placeholder/{kind}/{gen}/{n}.ts")
        return web.Response(text=body, content_type='application/vnd.apple.mpegurl',
                            headers={'Cache-Control': 'no-cache, no-store, must-revalidate'})

    def _start_loop(self, stream_key: str, channel_name: str, kind: str,
                    request: web.Request) -> web.Response:
        """Show this tune-in an outage video, for as long as the outage lasts."""
        video = self.loop_videos.get(kind)
        if video is None:
            # No video could be loaded: end cleanly rather than hand ffmpeg an error.
            return web.Response(text=self.ENDLIST_PLAYLIST,
                                content_type='application/vnd.apple.mpegurl',
                                headers={'Cache-Control': 'no-cache, no-store, must-revalidate'})
        mono = time.monotonic()
        viewer = LoopViewer(kind, channel_name, video, mono)
        self.loop_viewers[stream_key] = viewer
        self._loop_gens[(kind, video.gen)] = video
        what = {'provider_down': 'provider-down video', 'channel_down': 'channel-down video',
                CARD_VIDEO: 'reconnecting card'}.get(kind, kind)
        until = 'the pause ends' if kind == CARD_VIDEO else 'it is back'
        logger.info(f"[OUTAGE-VIDEO] '{log_safe(channel_name)}' -> showing the {what} "
                    f"until {until}")
        return self._loop_response(viewer, request)

    def _schedule_loop_test(self, channel_name: str):
        """Someone is watching the channel-down video for a channel that is not
        marked down yet: test it now and then, so it can end when the channel
        works, or the channel gets marked down and joins the retest loop."""
        mono = time.monotonic()
        if mono - self._loop_tests.get(channel_name, -1e9) < FailoverTuning.down_retest_seconds:
            return
        if self._in_portal_backoff() or self.portal_rate_limited:
            return
        self._loop_tests[channel_name] = mono

        async def run():
            try:
                if await self.test_channel_health(channel_name) is False:
                    self._record_serve_failure(channel_name)
            except Exception as e:
                logger.debug(f"[OUTAGE-VIDEO] test of '{channel_name}' failed: {_err(e)}")
        self._spawn(run())

    def _loop_reload(self, stream_key: str, channel_name: str,
                     request: web.Request) -> Optional[web.Response]:
        """A reload from an ingest that is showing an outage video. Keep the
        loop going while the outage lasts; once it is over, end it (ENDLIST)
        and stop the media server's transcode so the player tunes in again."""
        viewer = self.loop_viewers.get(stream_key)
        if viewer is None:
            return None
        mono = time.monotonic()
        if mono - viewer.last > self.LOOP_VIEWER_FORGET:
            del self.loop_viewers[stream_key]
            return None
        if viewer.kind == CARD_VIDEO:
            # A first tune-in waiting out a refusal burst: end the card when the
            # pause is over, so the player tunes in again on the accounts left.
            back = not self._in_portal_backoff() or self.provider_down()
        elif viewer.kind == 'provider_down':
            back = not self.provider_down()
        elif self.provider_down():
            # The whole provider turned out to be down. End this one so the
            # player tunes in again and gets the provider-down video, which
            # says what is really going on.
            back = True
        elif self.is_channel_down(channel_name):
            back = False
        elif self.channel_ok_at.get(channel_name, -1e9) > viewer.started:
            back = True
        else:
            self._schedule_loop_test(channel_name)
            back = False
        if not back:
            return self._loop_response(viewer, request)
        del self.loop_viewers[stream_key]
        if viewer.kind == CARD_VIDEO:
            why = 'the provider pause is over'
            logger.info(f"[OUTAGE-VIDEO] '{log_safe(channel_name)}' - the provider pause is over: "
                        f"ending the reconnecting card so the player tunes in again")
        elif viewer.kind == 'channel_down' and self.provider_down():
            why = 'the provider is down'
            logger.info(f"[OUTAGE-VIDEO] '{log_safe(channel_name)}' - the whole provider is down: "
                        f"ending the channel-down video so the player gets the provider-down one")
        else:
            why = 'the channel is back'
            logger.info(f"[OUTAGE-VIDEO] '{log_safe(channel_name)}' is back - ending the outage "
                        f"video so the player tunes in again")
        self._spawn(self._kill_emby_transcode(channel_name, why))
        return web.Response(text=self.ENDLIST_PLAYLIST,
                            content_type='application/vnd.apple.mpegurl',
                            headers={'Cache-Control': 'no-cache, no-store, must-revalidate'})

    async def handle_placeholder(self, request: web.Request) -> web.Response:
        """The old fixed address of the channel-down video: the live loop now."""
        if request.match_info.get('filename', '') != 'channel_down.m3u8':
            return web.Response(text="Placeholder not found", status=404)
        video = self.loop_videos.get('channel_down')
        if video is None:
            return web.Response(text="Placeholder not found", status=404)
        self._loop_gens[('channel_down', video.gen)] = video
        base = self.get_proxy_base_url(request)
        body = video.playlist(lambda n: f"{base}/placeholder/channel_down/{video.gen}/{n}.ts")
        return web.Response(text=body, content_type='application/vnd.apple.mpegurl',
                            headers={'Cache-Control': 'no-cache, no-store, must-revalidate'})

    async def handle_loop_segment(self, request: web.Request) -> web.Response:
        kind = request.match_info.get('kind', '')
        try:
            gen = int(request.match_info.get('gen', ''))
            seq = int(request.match_info.get('seq', ''))
        except ValueError:
            return web.Response(text="Not found", status=404)
        video = self._loop_gens.get((kind, gen))
        if video is None:
            cur = self.loop_videos.get(kind)
            video = cur if cur is not None and cur.gen == gen else None
        # Only segments near the live edge exist. Anything else would make the
        # proxy rewrite (CPU) a segment nobody playing could be asking for.
        cur = video.current_seq() if video is not None else 0
        if video is None or not (cur - 12 <= seq <= cur + 2):
            return web.Response(text="Not found", status=404)
        return web.Response(body=video.segment(seq), content_type='video/MP2T',
                            headers={'Cache-Control': 'public, max-age=60'})

    # --- Outage videos: Settings ---------------------------------------------
    def _outage_status(self) -> dict:
        """What the dashboard shows about a provider outage and the outage videos."""
        confirmed = self.outage_since is not None
        paused = (self.portal_backoff_until is not None and not self.portal_rate_limited
                  and self._in_portal_backoff())
        return {
            'active': confirmed,
            'checking': not confirmed and (self.outage_suspected or paused),
            'since': _to_local(self.outage_since).strftime('%Y-%m-%d %H:%M:%S') if confirmed else '',
            'check_seconds': self.OUTAGE_CHECK_SECONDS,
            'since_epoch': int(self.outage_since.timestamp() * 1000) if confirmed else 0,
            'video_viewers': {k: sum(1 for v in self.loop_viewers.values() if v.kind == k)
                              for k in VIDEO_KINDS},
        }

    def _video_info(self, kind: str) -> dict:
        v = self.loop_videos.get(kind)
        job = self.video_jobs.get(kind) or {}
        info = {'kind': kind, 'label': VIDEO_LABELS[kind],
                'source': v.source if v else 'missing',
                'name': v.name if v and v.source == 'custom' else '',
                'added': v.added if v and v.source == 'custom' else '',
                'seconds': round(v.loop_seconds, 1) if v else 0,
                'gen': v.gen if v else 0,
                'state': job.get('state', 'ready' if v else 'missing'),
                'error': job.get('error', '')}
        return info

    async def handle_videos_list(self, request: web.Request) -> web.Response:
        return web.json_response({
            'videos': [self._video_info(k) for k in VIDEO_KINDS],
            'max_mb': VIDEO_UPLOAD_MAX_BYTES // (1024 * 1024),
            'max_seconds': VIDEO_MAX_SECONDS,
            'can_convert': bool(_ffmpeg_exe())})

    def _video_kind(self, request: web.Request) -> Optional[str]:
        kind = request.match_info.get('kind', '')
        return kind if kind in VIDEO_KINDS else None

    async def handle_video_preview(self, request: web.Request) -> web.StreamResponse:
        kind = self._video_kind(request)
        v = self.loop_videos.get(kind) if kind else None
        if v is None:
            return web.Response(text='No video', status=404)
        folder = self.videos_dir / 'custom' / kind if v.source == 'custom' else self.default_videos_dir / kind
        path = folder / 'preview.mp4'
        if not path.is_file():
            return web.Response(text='No preview', status=404)
        return web.FileResponse(path, headers={'Content-Type': 'video/mp4',
                                               'Cache-Control': 'private, max-age=3600'})

    async def handle_video_upload(self, request: web.Request) -> web.Response:
        kind = self._video_kind(request)
        if kind is None:
            return web.json_response({'error': 'Unknown video'}, status=404)
        if (self.video_jobs.get(kind) or {}).get('state') == 'working':
            return web.json_response({'error': 'A video is already being converted. Wait for it to finish.'},
                                     status=409)
        if not _ffmpeg_exe():
            return web.json_response({'error': 'ffmpeg is not installed, so videos cannot be converted'},
                                     status=503)
        size = request.content_length
        if size is not None and size > VIDEO_UPLOAD_MAX_BYTES:
            return web.json_response({'error': f'The file is over {VIDEO_UPLOAD_MAX_BYTES // (1024 * 1024)} MB'},
                                     status=413)
        raw_name = urllib.parse.unquote(request.headers.get('X-File-Name', '') or 'video')
        name = re.sub(r'[\x00-\x1f\x7f]', '', raw_name).strip()[:120] or 'video'
        # Busy from here, so a second upload sent while this one's body is
        # still arriving is refused instead of writing over it.
        self.video_jobs[kind] = {'state': 'working'}
        incoming = self.videos_dir / 'incoming'
        part = incoming / f'{kind}-{secrets.token_hex(6)}.upload'
        got = 0
        try:
            incoming.mkdir(parents=True, exist_ok=True)
            with open(part, 'wb') as f:
                async for chunk in request.content.iter_chunked(1024 * 1024):
                    got += len(chunk)
                    if got > VIDEO_UPLOAD_MAX_BYTES:
                        raise BodyTooLarge()
                    f.write(chunk)
        except BodyTooLarge:
            part.unlink(missing_ok=True)
            self.video_jobs.pop(kind, None)
            return web.json_response({'error': f'The file is over {VIDEO_UPLOAD_MAX_BYTES // (1024 * 1024)} MB'},
                                     status=413)
        except BaseException:
            # The upload broke off (or the disk is full): nothing to convert.
            part.unlink(missing_ok=True)
            self.video_jobs.pop(kind, None)
            raise
        if got == 0:
            part.unlink(missing_ok=True)
            self.video_jobs.pop(kind, None)
            return web.json_response({'error': 'The file is empty'}, status=400)
        user = request.get('user') or {}
        logger.info(f"[VIDEO] {user.get('name', 'admin')} uploaded a {VIDEO_LABELS[kind].lower()} "
                    f"video ({got // 1024} KB) - converting")
        self._spawn(self._convert_video(kind, part, name, remove_source=True))
        return web.json_response({'ok': True, 'video': self._video_info(kind)}, status=202)

    async def _convert_video(self, kind: str, src: Path, name: str, remove_source: bool):
        """Turn an uploaded or dropped-in file into this kind's custom video."""
        self.video_jobs[kind] = {'state': 'working'}
        custom = self.videos_dir / 'custom'
        new = custom / f'{kind}.new'
        try:
            if new.exists():
                shutil.rmtree(new)
            await build_loop_video(src, new, name)
            dest = custom / kind
            if dest.exists():
                shutil.rmtree(dest)
            new.rename(dest)
            await self._activate_video_async(kind)
            self.video_jobs.pop(kind, None)
            logger.info(f"[VIDEO] custom {VIDEO_LABELS[kind].lower()} video is now in use ({name!r})")
        except Exception as e:
            msg = str(e) if isinstance(e, VideoError) else "That file couldn't be converted into a video"
            if not isinstance(e, VideoError):
                logger.exception(f"[VIDEO] converting {name!r} failed")
            self.video_jobs[kind] = {'state': 'error', 'error': msg}
            shutil.rmtree(new, ignore_errors=True)
        finally:
            if remove_source:
                try:
                    src.unlink()
                except OSError:
                    pass

    async def handle_video_reset(self, request: web.Request) -> web.Response:
        kind = self._video_kind(request)
        if kind is None:
            return web.json_response({'error': 'Unknown video'}, status=404)
        if (self.video_jobs.get(kind) or {}).get('state') == 'working':
            return web.json_response({'error': 'A video is being converted. Wait for it to finish.'},
                                     status=409)
        shutil.rmtree(self.videos_dir / 'custom' / kind, ignore_errors=True)
        self.video_jobs.pop(kind, None)
        await self._activate_video_async(kind)
        logger.info(f"[VIDEO] {VIDEO_LABELS[kind].lower()} video set back to the default")
        return web.json_response({'ok': True, 'video': self._video_info(kind)})

    async def _import_dropped_videos(self):
        """A video file put in the videos folder by hand (channel_down.mp4,
        provider_down.mkv, ...) becomes that kind's custom video at startup.
        It is renamed afterwards so it is not imported again."""
        for kind in VIDEO_KINDS:
            for ext in VIDEO_UPLOAD_EXTS:
                src = self.videos_dir / f'{kind}{ext}'
                if not src.is_file():
                    continue
                logger.info(f"[VIDEO] found {src.name} in the videos folder - converting it")
                await self._convert_video(kind, src, src.name, remove_source=False)
                done = src.with_name(src.name + ('.imported' if kind not in self.video_jobs else '.failed'))
                try:
                    if done.exists():
                        done.unlink()
                    src.rename(done)
                except OSError as e:
                    logger.warning(f"[VIDEO] could not rename {src.name}: {_err(e)}")
                break

    # --- Log viewer ---------------------------------------------------------
    # Read-only tail of the application log for the dashboard. The log has
    # reached hundreds of MB before (see _err), so it is never read whole: only
    # the last LOG_TAIL_MAX_BYTES are scanned, in a worker thread so a slow disk
    # cannot stall the event loop that is serving playlists.
    LOG_TAIL_MAX_LINES = 5000
    LOG_TAIL_MAX_BYTES = 4 * 1024 * 1024
    # Credentials must never reach the page, even if a future log line carries a
    # full provider or Emby URL: Xtream-style /live/<user>/<pass>/ paths and
    # user/pass/token/api-key query parameters are masked.
    _LOG_REDACTIONS = (
        (re.compile(r'(//)[^/@\s:]+:[^/@\s]+@'), r'\1***:***@'),
        (re.compile(r'(/(?:live|movie|series|timeshift)/)[^/\s]+/[^/\s]+/'), r'\1***/***/'),
        (re.compile(r'(?i)\b(username|password|passwd|token|api_key|apikey|x-emby-token)=([^&\s"\'<>]+)'),
         r'\1=***'),
    )

    @staticmethod
    def _log_file_path() -> Optional[str]:
        """Path of the FileHandler the app logs to, wherever it was opened."""
        for handler in logging.getLogger().handlers:
            if isinstance(handler, logging.FileHandler):
                return handler.baseFilename
        return None

    @classmethod
    def _read_log_tail(cls, path: str, max_lines: int) -> dict:
        """Last max_lines lines of the log (blocking; run in an executor)."""
        try:
            st = os.stat(path)
        except FileNotFoundError:
            return {'lines': [], 'size': 0, 'mtime': None, 'truncated': False}
        size = st.st_size
        chunk = 64 * 1024
        blocks: List[bytes] = []
        newlines = 0
        pos = size
        with open(path, 'rb') as f:
            while pos > 0 and newlines <= max_lines \
                    and size - pos < cls.LOG_TAIL_MAX_BYTES:
                step = min(chunk, pos)
                pos -= step
                f.seek(pos)
                block = f.read(step)
                newlines += block.count(b'\n')
                blocks.append(block)
        data = b''.join(reversed(blocks))
        # Drop the first, probably partial, line unless we read from the start.
        lines = data.decode('utf-8', errors='replace').splitlines()
        if pos > 0 and lines:
            lines = lines[1:]
        truncated = pos > 0 and len(lines) < max_lines
        lines = lines[-max_lines:]
        for pattern, repl in cls._LOG_REDACTIONS:
            lines = [pattern.sub(repl, line) for line in lines]
        return {'lines': lines, 'size': size, 'mtime': st.st_mtime,
                'truncated': truncated}

    _EXCERPT_EXTRA = 200

    @classmethod
    def _read_log_around(cls, paths: List[str], around: float, n: int) -> dict:
        """About n lines of the log around one moment (blocking; run in an executor).

        Half the lines come from before `around`, the rest from at or after it.
        Files are read oldest first, so a moment at a rotation joins both
        files. A line without a timestamp (a traceback) goes with the line
        before it. `focus` is the index of the first line at or after the time.
        """
        mark = datetime.fromtimestamp(around).strftime('%Y-%m-%d %H:%M:%S')
        before_n, after_n = n // 2, n - n // 2
        # Room to reach back to the start of a traceback cut by the window.
        before: deque = deque(maxlen=before_n + cls._EXCERPT_EXTRA)
        after: List[str] = []
        opened = used = (0, None, None)   # size, mtime, name: last file opened / last one a line came from
        owner, since_owner = None, 0      # the last stamped line before the moment, lines after it
        is_after = False
        done = False
        for i, path in enumerate(paths):
            try:
                st = os.stat(path)
                # An older file last written over an hour before the moment
                # only adds context nobody needs; skip reading it. The newest
                # file is always read.
                if i < len(paths) - 1 and st.st_mtime < around - 3600:
                    continue
                f = open(path, encoding='utf-8', errors='replace')
            except OSError:
                continue
            opened = (st.st_size, st.st_mtime, os.path.basename(path))
            with f:
                for line in f:
                    line = line.rstrip('\n')
                    stamped = bool(LOG_LINE_TS.match(line))
                    if stamped:
                        is_after = line[:19] >= mark
                    if is_after:
                        if len(after) >= after_n:
                            # Finish the entry in hand (a traceback), then stop.
                            if stamped or len(after) >= after_n + cls._EXCERPT_EXTRA:
                                done = True
                                break
                        after.append(line)
                    else:
                        before.append(line)
                        if stamped:
                            owner, since_owner = line, 0
                        else:
                            since_owner += 1
                    used = opened
            if done:
                break
        size, mtime, file = used if used[2] else opened
        before = list(before)
        start = max(0, len(before) - before_n)
        # Never open on a traceback line: reach back to the line that owns it.
        while start > 0 and not LOG_LINE_TS.match(before[start]):
            start -= 1
        if before[start:] and not LOG_LINE_TS.match(before[start]):
            if owner is not None and since_owner >= len(before):
                # Every line in reach belongs to the last entry and its owner
                # fell out: show the owner, say how much was left out, then the
                # traceback's last lines (where the reason is).
                keep = max(1, before_n - 2)
                before = [owner, f'    ... {max(0, since_owner - keep)} more lines of this traceback left out ...'] + before[-keep:]
                start = 0
            else:
                # No owner anywhere: drop the orphan lines instead.
                while start < len(before) and not LOG_LINE_TS.match(before[start]):
                    start += 1
        before = before[start:]
        lines = before + after
        for pattern, repl in cls._LOG_REDACTIONS:
            lines = [pattern.sub(repl, line) for line in lines]
        return {'lines': lines, 'focus': len(before), 'around': _shown_iso(datetime.fromtimestamp(around)),
                'size': size, 'mtime': mtime, 'file': file, 'truncated': False}

    async def handle_logs(self, request: web.Request) -> web.Response:
        """GET /logs?lines=N[&format=text] - tail of m3u_manager.log
        GET /logs?around=<epoch seconds>&lines=N - lines around one moment"""
        try:
            n = int(request.query.get('lines', '500'))
        except ValueError:
            n = 500
        n = max(10, min(n, self.LOG_TAIL_MAX_LINES))
        if 'around' in request.query:
            try:
                around = float(request.query['around'])
                if not math.isfinite(around) or around <= 0:
                    raise ValueError
                datetime.fromtimestamp(around)
            except (ValueError, OverflowError, OSError):
                return web.json_response({'error': 'around must be a time in seconds'}, status=400)
            backups = getattr(self, 'log_backups', LOG_DEFAULT_BACKUPS)
            paths = [f"{LOG_FILE}.{i}" for i in range(backups, 0, -1)] + [LOG_FILE]
            result = await asyncio.get_running_loop().run_in_executor(
                None, self._read_log_around, paths, around, n)
            result['requested'] = n
            return web.json_response(result, headers={'Cache-Control': 'no-store'})
        path = self._log_file_path()
        if not path:
            return web.json_response({'error': 'file logging is not enabled'}, status=404)
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(None, self._read_log_tail, path, n)
        headers = {'Cache-Control': 'no-store'}
        if request.query.get('format') == 'text':
            headers['Content-Disposition'] = (
                f'attachment; filename="m3u_manager_{local_now():%Y%m%d_%H%M%S}.log"')
            return web.Response(text='\n'.join(result['lines']) + '\n',
                                content_type='text/plain', charset='utf-8',
                                headers=headers)
        result['file'] = os.path.basename(path)
        result['requested'] = n
        return web.json_response(result, headers=headers)

    # --- Settings -----------------------------------------------------------
    # GET /api/settings describes every editable setting with its current
    # value; POST /api/settings validates a set of changes, writes them to
    # config.ini (comments kept) and applies them live. Secrets are never sent
    # back to the page.

    def _apply_log_rotation(self):
        for handler in logging.getLogger().handlers:
            if isinstance(handler, RotatingFileHandler):
                handler.maxBytes = self.log_max_mb * 1024 * 1024
                handler.backupCount = self.log_backups

    def reset_account_usage(self, reason: str) -> int:
        """Clear watch time and failure counts on every account. Streams keep playing."""
        now = utcnow()
        over = sum(1 for s in self.sources if s.marked_unavailable)
        for src in self.sources:
            # Only watch time from now on counts against the new day.
            for stream in src.active_streams.values():
                stream.billed_until = now
            src.reset()
            src.early_failures = 0
            src.late_failures = 0
        logger.info(f"Account usage reset ({reason}): watch time and failure counts cleared "
                    f"on {len(self.sources)} accounts, {over} had been over the cap")
        return over

    def _source_options(self) -> Dict[str, Tuple[SourceStatus, str]]:
        """[sources] option -> (source, attribute) for the per-account settings."""
        options = {}
        for src in self.sources:
            if src.config_key:
                options[f"{src.config_key}_name"] = (src, 'name')
                options[f"{src.config_key}_url"] = (src, 'url')
        return options

    def _settings_fields(self) -> List[Setting]:
        fields = list(SETTINGS)
        for i, src in enumerate(self.sources, 1):
            if not src.config_key:
                continue
            row = f"Account {i}"
            fields.append(Setting('sources', f"{src.config_key}_name", 'accounts', 'Name',
                                  'Shown on the dashboard in place of the account number.',
                                  'text', default='', row=row))
            fields.append(Setting('sources', f"{src.config_key}_url", 'accounts', 'M3U source',
                                  'An http(s) URL, or a file path inside the container such as /m3u/list.m3u.',
                                  'source', row=row))
        return fields

    def _current_value(self, s: Setting):
        if s.section == 'failover':
            return getattr(FailoverTuning, s.option)
        if s.section == 'provider':
            current = getattr(ProviderResponses, s.option)
            if s.kind == 'codes':
                return format_codes(current)
            if s.kind == 'phrases':
                return ' | '.join(current)
            return current
        if s.section == 'sources':
            src, attr = self._source_options()[s.option]
            return getattr(src, attr)
        if s.section == 'security':
            value = getattr(self, f'sec_{s.option}')
            return str(value) if s.kind == 'choice' else value
        if s.section == 'email':
            return getattr(self, f'mail_{s.option}')
        if s.section == 'notify':
            return getattr(self, f'notify_{s.option}')
        return {
            'server.cache_expiry': lambda: self.cache_expiry,
            'emby.url': lambda: self.emby_url,
            'emby.api_key': lambda: self.emby_api_key,
            'accounts.watch_cap_hours': lambda: self.watch_cap_hours,
            'accounts.daily_reset': lambda: self.daily_reset,
            'logging.max_mb': lambda: self.log_max_mb,
            'logging.backups': lambda: self.log_backups,
        }[s.key]()

    def _apply_setting(self, s: Setting, value):
        if not self.config.has_section(s.section):
            self.config.add_section(s.section)
        self.config.set(s.section, s.option, ini_value(value))

        if s.section == 'failover':
            setattr(FailoverTuning, s.option, int(value))
        elif s.section == 'provider':
            self._apply_provider_setting(s.option, value)
        elif s.section == 'security':
            self._apply_security_setting(s.option, value)
        elif s.section == 'email':
            setattr(self, f'mail_{s.option}', value)
        elif s.section == 'notify':
            setattr(self, f'notify_{s.option}', value)
        elif s.section == 'sources':
            src, attr = self._source_options()[s.option]
            setattr(src, attr, value)
            if attr == 'url':
                self.cache_time = None   # reload the channel list on next use
        elif s.key == 'server.cache_expiry':
            self.cache_expiry = value
        elif s.key == 'emby.url':
            self.emby_url = value
        elif s.key == 'emby.api_key':
            self.emby_api_key = value
        elif s.key == 'accounts.watch_cap_hours':
            self.watch_cap_hours = value
            for src in self.sources:
                if src.marked_unavailable and \
                        src.get_current_watch_time().total_seconds() < value * 3600:
                    src.marked_unavailable = False
                    src.mark_time = None
                    logger.info(f"Source {src.priority} back in rotation: under the new {value:g}h cap")
                else:
                    src.check_watch_time_limit(max_hours=value)
        elif s.key == 'accounts.daily_reset':
            self.daily_reset = value
            self.next_daily_reset = next_daily_time(utcnow(), value)
        elif s.key == 'logging.max_mb':
            self.log_max_mb = value
            self._apply_log_rotation()
        elif s.key == 'logging.backups':
            self.log_backups = value
            self._apply_log_rotation()

    def _settings_payload(self) -> dict:
        fields = []
        for s in self._settings_fields():
            current = self._current_value(s)
            f = {'key': s.key, 'group': s.group, 'label': s.label, 'help': s.help,
                 'kind': s.kind, 'min': s.min, 'max': s.max, 'unit': s.unit,
                 'default': bool(s.default) if s.kind == 'bool' else s.default,
                 'row': s.row, 'options': [list(o) for o in s.options],
                 'advanced': s.key in ADVANCED_SETTINGS}
            if s.kind == 'secret':
                f.update(value='', is_set=bool(current))
            elif s.kind == 'source' and mask_credentials(current or ''):
                # A source URL carrying credentials is write-only, like a secret.
                f.update(kind='secret', value='', is_set=True,
                         placeholder=mask_credentials(current))
            elif s.kind == 'bool':
                f['value'] = bool(current)
            else:
                f['value'] = current
            fields.append(f)
        return {
            'groups': [{'id': g, 'title': t, 'description': d} for g, t, d in SETTINGS_GROUPS],
            'fields': fields,
            'config_file': os.path.basename(self.config_file),
            'mail_ready': self.mail_ready,
            'accounts': [{'key': src.config_key, 'in_use': self._source_in_use(src)}
                         for src in self.sources if src.config_key],
        }

    def _source_in_use(self, src: SourceStatus) -> bool:
        """True while any stream or served channel is on this account."""
        if not src.is_free():
            return True
        if any(st.source is src for st in self.active_streams.values()):
            return True
        return any(sv.source is src for sv in self.channel_serves.values())

    def _write_config(self, transform, check):
        """Read config.ini, transform its text, verify it with check(parser), then replace it."""
        with open(self.config_file, 'r', encoding='utf-8', newline='') as f:
            text = f.read()
        new_text = transform(text)
        parsed = configparser.ConfigParser()
        parsed.read_string(new_text)
        check(parsed)
        write_config_atomic(self.config_file, new_text)

    async def handle_source_add(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            return web.json_response({'error': 'Body must be JSON'}, status=400)
        if not isinstance(body, dict):
            return web.json_response({'error': 'Expected {"name": ..., "url": ...}'}, status=400)
        errors = {}
        name = url = None
        try:
            name = coerce_setting(Setting('sources', 'new_name', 'accounts', 'Name', '', 'text', default=''),
                                  body.get('name', ''))
        except ValueError as e:
            errors['name'] = str(e)
        raw_url = body.get('url', '')
        if not isinstance(raw_url, str) or not raw_url.strip():
            errors['url'] = 'Required'
        else:
            try:
                url = coerce_setting(Setting('sources', 'new_url', 'accounts', 'M3U source', '', 'source'),
                                     raw_url)
            except ValueError as e:
                errors['url'] = str(e)
        if url and any(src.url == url for src in self.sources):
            errors['url'] = 'Another account already uses this source'
        if errors:
            return web.json_response({'error': 'Account not added', 'errors': errors}, status=400)

        async with self._settings_lock:
            taken = set()
            for opt in (self.config.options('sources') if self.config.has_section('sources') else []):
                m = re.match(r'source(\d+)_', opt)
                if m:
                    taken.add(int(m.group(1)))
            number = max(taken | {0}) + 1
            key = f"source{number}"
            priority = max([src.priority for src in self.sources if src.priority < 999] or [0]) + 1
            updates = {('sources', f"{key}_url"): ini_value(url),
                       ('sources', f"{key}_priority"): str(priority)}
            if name:
                updates[('sources', f"{key}_name")] = ini_value(name)

            def check(parsed):
                for (sec, opt), val in updates.items():
                    if parsed.get(sec, opt) != val.replace('%%', '%'):
                        raise ValueError(f"[{sec}] {opt} did not round-trip")
            try:
                self._write_config(lambda text: ini_update(text, updates), check)
            except (OSError, configparser.Error, ValueError) as e:
                logger.error(f"Account not added: {_err(e)}")
                return web.json_response({'error': f'Could not save {os.path.basename(self.config_file)}: {_err(e)}'},
                                         status=500)
            if not self.config.has_section('sources'):
                self.config.add_section('sources')
            for (sec, opt), val in updates.items():
                self.config.set(sec, opt, val)
            src = SourceStatus(url, priority, config_key=key, name=name or '')
            self.sources.append(src)
            self.sources.sort(key=lambda s: s.priority)
            self.cache_time = None   # load its channels on the next refresh
            shown = source_log_label(url)
            logger.info(f"Account added: {key} '{name or 'unnamed'}' at priority {priority} ({shown}); "
                        f"{len(self.sources)} account{'' if len(self.sources) == 1 else 's'} now")
        return web.json_response({'ok': True, 'key': key, 'settings': self._settings_payload()})

    async def handle_source_remove(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            return web.json_response({'error': 'Body must be JSON'}, status=400)
        key = body.get('key') if isinstance(body, dict) else None
        async with self._settings_lock:
            src = next((s for s in self.sources if s.config_key and s.config_key == key), None)
            if src is None:
                return web.json_response({'error': 'No such account'}, status=404)
            if len(self.sources) <= 1:
                return web.json_response({'error': 'The last account cannot be removed'}, status=409)
            if self._source_in_use(src):
                return web.json_response({'error': 'This account is playing a channel right now. '
                                                   'Try again once nothing is on it.'}, status=409)
            options = [o for o in (self.config.options('sources') if self.config.has_section('sources') else [])
                       if o.startswith(f"{key}_")]

            def check(parsed):
                left = [o for o in parsed.options('sources') if o.startswith(f"{key}_")] \
                    if parsed.has_section('sources') else []
                if left:
                    raise ValueError(f"{', '.join(left)} still present")
            try:
                self._write_config(lambda text: ini_remove(text, 'sources', options), check)
            except (OSError, configparser.Error, ValueError) as e:
                logger.error(f"Account not removed: {_err(e)}")
                return web.json_response({'error': f'Could not save {os.path.basename(self.config_file)}: {_err(e)}'},
                                         status=500)
            for opt in options:
                self.config.remove_option('sources', opt)
            self.sources.remove(src)
            pri = src.priority
            if not any(s.priority == pri for s in self.sources):
                self.channel_cache.pop(pri, None)
                for sk in [k for k, v in self.stream_source_map.items() if v == pri]:
                    self.stream_source_map.pop(sk, None)
                    self.stream_assign_time.pop(sk, None)
                for failed in self.failed_sources.values():
                    failed.discard(pri)
            self.round_robin_index = 0
            self.cache_time = None   # the lineup may have come from this account
            logger.info(f"Account removed: {key} '{src.name or 'unnamed'}' (priority {pri}); "
                        f"{len(self.sources)} account{'' if len(self.sources) == 1 else 's'} now")
        return web.json_response({'ok': True, 'settings': self._settings_payload()})

    # ------------------------------------------------------------------
    # Problem marks and the troubleshooting export
    # ------------------------------------------------------------------
    # A user marks "something went wrong" the moment it happens; the export
    # then gathers the proxy log, settings, status and (optionally) the media
    # server's own logs around that moment, redacted so the zip is safe to
    # attach to a public issue. Every line is checked after redaction: a known
    # private value that survived stops the whole export, anything else that
    # still looks private is withheld and counted.
    REPORTS_FILE = 'problem_reports.json'
    VIEWING_FILE = 'viewing_history.json'
    PLAY_FILE = 'play_history.json'
    SUGGEST_HOURS = (1, 6, 24, 72, 168)
    SUGGEST_CACHE_SECONDS = 20
    REPORTS_KEEP = 50
    # How far back a problem can be marked. People do not always get to it
    # straight away; a week covers "it froze on Saturday night". Whether the
    # logs still reach that far depends on log rotation here and in Emby.
    REPORT_MAX_AGE_DAYS = 7
    EXPORT_TTL = 900                 # seconds a built export stays downloadable
    EXPORT_MAX_SIDE_MIN = 240        # window is at most this many minutes either side
    EXPORT_PREVIEW_LINES = 4000      # per file, in the preview only; the zip has everything
    EMBY_LOG_FILES_CHECKED = 40      # newest server logs looked at to find the window (about a week)
    FFMPEG_MAX_FILES = 12
    FFMPEG_MAX_BYTES = 24 * 1024 * 1024
    EMBY_MAX_LINES = 200_000

    def _load_reports(self) -> List[dict]:
        try:
            with open(self.REPORTS_FILE, encoding='utf-8') as f:
                data = json.load(f)
            return [r for r in data if isinstance(r, dict) and r.get('time')][-self.REPORTS_KEEP:]
        except (OSError, ValueError):
            return []

    def _save_reports(self):
        try:
            tmp = self.REPORTS_FILE + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(self._reports[-self.REPORTS_KEEP:], f, indent=1)
            os.replace(tmp, self.REPORTS_FILE)
        except OSError as e:
            logger.warning(f"Could not save {self.REPORTS_FILE}: {_err(e)}")

    @staticmethod
    def _clean_note(note) -> str:
        text = re.sub(r'\s+', ' ', str(note or '')).strip()
        return ''.join(c for c in text if c.isprintable())[:200]

    DUPLICATE_SECONDS = 60

    def _duplicate_of(self, at: datetime, note: str, marks: List[dict]) -> Optional[dict]:
        """An existing mark with the same note within a minute of `at`."""
        for r in marks:
            try:
                t = _saved_at(r, 'time')
            except (KeyError, TypeError, ValueError):
                continue
            if r.get('note', '') == note and abs((t - at).total_seconds()) < self.DUPLICATE_SECONDS:
                return r
        return None

    def _distinct_reports(self) -> List[dict]:
        """Stored marks with repeats (same note within a minute) shown once."""
        out: List[dict] = []
        timed = []
        for r in self._reports:
            try:
                timed.append((_saved_at(r, 'time'), r))
            except (KeyError, TypeError, ValueError):
                continue
        for at, r in sorted(timed, key=lambda x: x[0]):
            if not self._duplicate_of(at, r.get('note', ''), out[-5:]):
                out.append(r)
        return out

    @staticmethod
    def _report_view(r: dict) -> dict:
        """A stored mark as the page knows it: local wall time without a zone. The
        file keeps the offset too (an hour that happens twice is not ambiguous
        there); marks saved before that are naive local time already."""
        out = {k: v for k, v in r.items() if not k.endswith('_utc')}
        for k in ('time', 'marked'):
            try:
                out[k] = _to_local(_saved_at(r, k)).isoformat(timespec='seconds')
            except (KeyError, TypeError, ValueError):
                pass
        return out

    @classmethod
    def _report_shown(cls, r: dict) -> dict:
        """The same for the dashboard, its times with their offset."""
        out = cls._report_view(r)
        for k in ('time', 'marked'):
            try:
                out[k] = _shown_iso(_saved_at(r, k))
            except (KeyError, TypeError, ValueError):
                pass
        return out

    def _reports_payload(self) -> dict:
        since = self._proxy_log_since()
        return {'reports': [self._report_shown(r) for r in reversed(self._distinct_reports()[-20:])],
                'emby': bool(self.emby_url and self.emby_api_key),
                'max_side_minutes': self.EXPORT_MAX_SIDE_MIN,
                'max_age_days': self.REPORT_MAX_AGE_DAYS,
                'log_since': _shown_iso(since) if since else None}

    def _proxy_log_since(self) -> Optional[datetime]:
        """Time of the oldest line still in this proxy's log files."""
        backups = getattr(self, 'log_backups', LOG_DEFAULT_BACKUPS)
        for path in [f"{LOG_FILE}.{i}" for i in range(backups, 0, -1)] + [LOG_FILE]:
            try:
                with open(path, encoding='utf-8', errors='replace') as f:
                    for _ in range(50):
                        line = f.readline()
                        if not line:
                            break
                        try:
                            return datetime.strptime(line[:19], '%Y-%m-%d %H:%M:%S')
                        except ValueError:
                            continue
            except OSError:
                continue
        return None

    async def handle_reports_get(self, request: web.Request) -> web.Response:
        payload = self._reports_payload()
        if self._is_viewer(request):
            payload = self._viewer_reports(payload)
        return web.json_response(payload, headers={'Cache-Control': 'no-store'})

    @staticmethod
    def _viewer_reports(payload: dict) -> dict:
        """Marks for a viewer: when and what was written, nothing about the setup."""
        out = {k: payload[k] for k in ('max_age_days', 'log_since') if k in payload}
        out['reports'] = [{'time': r.get('time'), 'note': r.get('note', '')} for r in payload.get('reports', [])]
        return out

    async def handle_report_post(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            return web.json_response({'error': 'Body must be JSON'}, status=400)
        if not isinstance(body, dict):
            return web.json_response({'error': 'Body must be a JSON object'}, status=400)
        now = utcnow()
        if body.get('at'):
            # A chosen date and time. The page sends it with the browser's
            # offset; the log and the marks use this server's local time.
            try:
                at = _parse_saved(body['at'])
            except (TypeError, ValueError, OverflowError, OSError):
                return web.json_response({'error': 'at must be a date and time'}, status=400)
            at = at.replace(microsecond=0)
            if at > now + timedelta(minutes=2):
                return web.json_response({'error': 'That time has not happened yet.'}, status=400)
            if at < now - timedelta(days=self.REPORT_MAX_AGE_DAYS):
                return web.json_response({'error': f'Problems can be marked up to {self.REPORT_MAX_AGE_DAYS} '
                                                   f'days back.'}, status=400)
            at = min(at, now)
        else:
            try:
                ago = int(body.get('minutes_ago') or 0)
            except (TypeError, ValueError, OverflowError):
                return web.json_response({'error': 'minutes_ago must be a whole number'}, status=400)
            if not 0 <= ago <= 1440:
                return web.json_response({'error': 'minutes_ago must be between 0 and 1440'}, status=400)
            at = now - timedelta(minutes=ago)
        note = self._clean_note(body.get('note'))
        same = self._duplicate_of(at, note, self._reports)
        if same:
            # The same note again within a minute (a double tap, or Mark this
            # on a moment already marked by hand) is the mark already made.
            entry = same
        else:
            at0, now0 = at.replace(microsecond=0), now.replace(microsecond=0)
            entry = {'time': _saved(at0), 'marked': _saved(now0), 'note': note,
                     'time_utc': _saved_utc(at0), 'marked_utc': _saved_utc(now0)}
            self._reports.append(entry)
            self._reports = self._reports[-self.REPORTS_KEEP:]
            self._save_reports()
            late = (now - at).total_seconds()
            at_l = _to_local(at)
            if late < 60:
                when = f"at {at_l:%H:%M:%S}"
            else:
                day = '' if at_l.date() == _to_local(now).date() else f"{at_l:%b} {at_l.day} "
                when = f"for {day}{at_l:%H:%M} ({_ago_text(late)} before it was marked)"
            logger.info(f"[REPORT] Problem marked {when}" + (f": {note}" if note else ''))
        payload = self._reports_payload()
        entry = self._report_shown(entry)
        if self._is_viewer(request):
            payload = self._viewer_reports(payload)
            entry = {'time': entry['time'], 'note': entry['note']}
        since = self._proxy_log_since()
        warning = None
        if since and at - timedelta(minutes=5) < _from_local(since):
            warning = (f"This proxy's log only goes back to {since:%b} {since.day} {since:%H:%M}, "
                       f"so an export will show less from before then.")
        return web.json_response({'ok': True, 'report': entry, 'warning': warning,
                                  'duplicate': bool(same), **payload})

    async def handle_report_remove(self, request: web.Request) -> web.Response:
        """POST /api/reports/remove {time, note}: an admin takes a mark off the list.

        Only problem_reports.json changes; the [REPORT] line in the log stays.
        """
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            return web.json_response({'error': 'Body must be JSON'}, status=400)
        body = body if isinstance(body, dict) else {}
        when = str(body.get('time') or '')
        note = body.get('note')
        target = next((r for r in self._reports if when in (self._report_shown(r).get('time'), self._report_view(r).get('time'))
                       and (note is None or r.get('note', '') == self._clean_note(note))), None)
        # The list shows repeats of a mark once, so removing it removes them too.
        twins = set()
        if target:
            at = _saved_at(target, 'time')
            twins = {id(r) for r in self._reports if r is target or self._duplicate_of(at, target.get('note', ''), [r])}
        keep = [r for r in self._reports if id(r) not in twins]
        if not target:
            return web.json_response({'error': 'That mark is not on the list any more.'}, status=404)
        self._reports = keep
        self._save_reports()
        logger.info(f"[REPORT] Mark for {when[:19].replace('T', ' ')} removed from the list")
        return web.json_response({'ok': True, **self._reports_payload()})

    # ---- problem suggestions -------------------------------------------
    def _iter_log_window(self, start: str, end: str):
        """Like _proxy_log_window, one line at a time (a week of log is large)."""
        backups = getattr(self, 'log_backups', LOG_DEFAULT_BACKUPS)
        paths = [f"{LOG_FILE}.{i}" for i in range(backups, 0, -1)] + [LOG_FILE]
        floor = datetime.strptime(start, '%Y-%m-%d %H:%M:%S').timestamp()
        for path in paths:
            try:
                if os.path.getmtime(path) < floor:
                    continue
                f = open(path, encoding='utf-8', errors='replace')
            except OSError:
                continue
            with f:
                for line in f:
                    ts = line[:19]
                    if start <= ts <= end:
                        yield line.rstrip('\n')

    def _scan_problems(self, hours: int) -> List[dict]:
        now = utcnow()        # the window is in the log's own text: local wall time
        start = _to_local(now - timedelta(hours=hours)).strftime('%Y-%m-%d %H:%M:%S')
        end = _to_local(now + timedelta(minutes=1)).strftime('%Y-%m-%d %H:%M:%S')
        events = []
        for line in self._iter_log_window(start, end):
            ev = ProblemScan.classify(line)
            if ev:
                events.append(ev)
        events.sort(key=lambda e: e['t'])
        return ProblemScan.group(events)

    async def _moments_cached(self, hours: int) -> List[dict]:
        """The Find-it scan for the last `hours`, reused for SUGGEST_CACHE_SECONDS."""
        cached = self._suggest_cache.get(hours)
        if cached and time.monotonic() - cached[0] < self.SUGGEST_CACHE_SECONDS:
            return cached[1]
        moments = await asyncio.get_running_loop().run_in_executor(None, self._scan_problems, hours)
        self._suggest_cache[hours] = (time.monotonic(), moments)
        return moments

    RECENT_HOURS = 24
    RECENT_SHOWN = 3

    async def handle_recent(self, request: web.Request) -> web.Response:
        """GET /api/recent: what viewers would have noticed in the last 24 hours."""
        hours = self.RECENT_HOURS
        moments = [m for m in await self._moments_cached(hours) if m['severity'] >= 2]
        moments.sort(key=lambda m: (m['severity'], m['_at']), reverse=True)     # worst, then newest
        shown = moments[:self.RECENT_SHOWN]
        now = utcnow()
        history = self.viewing.during((now - timedelta(hours=hours)).timestamp(), now.timestamp())
        viewer = self._is_viewer(request)
        out = []
        for m in shown:
            a, b = m['_at'].timestamp() - 60, m['_until'].timestamp() + 60
            spans = [s for s in history if s['s'] <= b and s['e'] >= a
                     and (m['channel'] is None or s['c'] == m['channel'])]
            pairs = sorted({(s['u'], s['d']) for s in spans})
            people = []
            for u, d in pairs:
                person = {'name': first_name(u), 'device': device_type(d)}
                if person not in people:
                    people.append(person)
            item = {'at': _shown_iso(m['_at']), 'channel': m['channel'],
                    'sentence': m['title'], 'people': people}
            if not viewer:
                item.update({'until': _shown_iso(m['_until']), 'severity': m['severity'],
                             'viewers': [{'user': u, 'device': d} for u, d in pairs],
                             'details': [{'title': t, 'count': n} for t, n in m['counts'].most_common()]})
            out.append(item)
        su = self.play_stats.startup(hours=hours)
        startup = {'count': su['count'], 'avg': round(su['avg'], 1) if su['avg'] is not None else None,
                   'slowest': ({'channel': su['slowest']['channel'], 'seconds': round(su['slowest']['seconds'], 1)}
                               if su['slowest'] else None)}
        return web.json_response({'hours': hours, 'moments': out, 'more': len(moments) - len(shown),
                                  'startup': startup},
                                 headers={'Cache-Control': 'no-store'})

    # ---- Test a channel ------------------------------------------------
    TEST_GAP_SECONDS = 3
    TEST_TIMEOUT = 20
    TEST_SEGMENT_MAX = 16 * 1024 * 1024

    def _portal_pause_left(self) -> float:
        if self.portal_backoff_until is None:
            return 0
        return max(0.0, (self.portal_backoff_until - utcnow()).total_seconds())

    async def handle_channel_test_get(self, request: web.Request) -> web.Response:
        """GET /api/channels/test: the running or last test, and the names to pick from."""
        return web.json_response({'test': self.channel_test, 'channels': list(self.channel_list.keys())},
                                 headers={'Cache-Control': 'no-store'})

    async def handle_channel_test_start(self, request: web.Request) -> web.Response:
        """POST /api/channels/test {channel}: try it on every account, one at a time."""
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            data = await request.json()
        except Exception:
            data = {}
        channel = str((data or {}).get('channel') or '').strip() if isinstance(data, dict) else ''
        if not channel:
            return web.json_response({'ok': False, 'error': 'Pick a channel to test'}, status=400)
        if channel not in self.channel_list:
            return web.json_response({'ok': False, 'error': 'That channel is not in the channel list'}, status=404)
        if self.channel_test and self.channel_test.get('running'):
            return web.json_response({'ok': False, 'error': f"A test of {self.channel_test['channel']} is still running"},
                                     status=409)
        left = self._portal_pause_left()
        if left > 0:
            return web.json_response({'ok': False, 'error': 'The provider asked us to slow down. '
                                      f'Try again in {max(1, math.ceil(left / 60))} min.'}, status=429)
        user = request.get('user') or {}
        self.channel_test = {
            'channel': channel, 'by': str(user.get('name') or ''), 'started': time.time(), 'finished': None,
            'running': True,
            'results': [{'priority': src.priority, 'name': src.name or f"Account {src.priority}", 'state': 'pending',
                         'why': None, 'first_segment_seconds': None, 'width': None, 'height': None,
                         'codec': None, 'bitrate_kbps': None}
                        for src in sorted(self.sources, key=lambda x: x.priority)],
        }
        logger.info(f"[TEST] '{channel}' test started by {self.channel_test['by'] or 'an admin'} "
                    f"on {len(self.channel_test['results'])} accounts")
        self._channel_test_task = self._spawn(self._run_channel_test(self.channel_test))
        return web.json_response(self.channel_test, status=202)

    async def _run_channel_test(self, job: dict):
        channel = job['channel']
        try:
            first = True
            for row in job['results']:
                src = self.get_source_by_priority(row['priority'])
                if src is None:
                    row.update(state='skipped', why='No longer configured')
                    continue
                if self._portal_pause_left() > 0:
                    row.update(state='skipped', why='The provider asked us to slow down')
                    continue
                if self._source_in_use(src):
                    row.update(state='skipped', why='Carrying a stream right now')
                    continue
                if not first:
                    await asyncio.sleep(self.TEST_GAP_SECONDS)
                    # Checked again after the gap: a channel may have started on it.
                    if self._portal_pause_left() > 0:
                        row.update(state='skipped', why='The provider asked us to slow down')
                        continue
                    if self._source_in_use(src):
                        row.update(state='skipped', why='Carrying a stream right now')
                        continue
                first = False
                row['state'] = 'testing'
                try:
                    row.update(await self._test_channel_on(channel, src))
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    row.update(state='failed', why=f'The test itself failed ({type(e).__name__})')
                word = {'works': 'works', 'refused': 'refused', 'missing': 'not in its list'}.get(
                    row['state'], row['state'])
                logger.info(f"[TEST] '{channel}' on source {src.priority}: {word}"
                            + (f" ({row['why']})" if row.get('why') else '')
                            + (f", first segment in {row['first_segment_seconds']:.1f}s"
                               if row.get('first_segment_seconds') is not None else ''))
        finally:
            for row in job['results']:
                if row['state'] in ('pending', 'testing'):
                    row.update(state='skipped', why='The test was stopped')
            job['running'] = False
            job['finished'] = time.time()
            works = sum(1 for r in job['results'] if r['state'] == 'works')
            logger.info(f"[TEST] '{channel}' test finished: works on {works} of {len(job['results'])} accounts")
            self.notify('test_finished', f"Test finished: {channel}",
                        channel_test_summary(channel, job['results']),
                        key=f"test:{job.get('started')}")

    async def _test_channel_on(self, channel: str, src: SourceStatus) -> dict:
        """One account's try at a channel, with no effect on its standing."""
        portal = await self.fetch_fresh_channel_url(channel, src)
        if not portal:
            return {'state': 'missing', 'why': "Not in this account's channel list"}
        began = time.monotonic()        # from asking for the channel, like pressing play
        timeout = aiohttp.ClientTimeout(total=self.TEST_TIMEOUT)
        try:
            async with aiohttp.ClientSession(timeout=timeout, headers={'User-Agent': self.PROVIDER_UA}) as session:
                async with session.get(portal, allow_redirects=True) as resp:
                    body = await _read_text(resp)
                    if resp.status != 200:
                        return self._test_refusal(resp.status)
                    if '#EXTM3U' not in body:
                        meaning = ProviderResponses.classify_body(body)
                        return {'state': 'refused' if meaning == 'refused' else 'failed',
                                'why': 'A page came back instead of a playlist'}
                    base_url = str(resp.url)
                variant = self._pick_variant(body, base_url) if '#EXT-X-STREAM-INF' in body else None
                if variant:
                    async with session.get(variant, allow_redirects=True) as resp:
                        if resp.status != 200:
                            return self._test_refusal(resp.status)
                        body = await _read_text(resp)
                        base_url = str(resp.url)
                seg, dur = None, None
                for line in body.splitlines():
                    line = line.strip()
                    if line.startswith('#EXTINF:'):
                        try:
                            dur = float(line[8:].split(',')[0])
                        except ValueError:
                            dur = None
                    elif line and not line.startswith('#'):
                        seg = urllib.parse.urljoin(base_url, line)
                        break
                if not seg:
                    return {'state': 'failed', 'why': 'The playlist had no video in it'}
                async with session.get(seg, allow_redirects=True) as resp:
                    if resp.status != 200:
                        return self._test_refusal(resp.status, video=True)
                    data = await self._read_capped(resp, self.TEST_SEGMENT_MAX)
        except asyncio.TimeoutError:
            return {'state': 'failed', 'why': f'No answer: timed out after {self.TEST_TIMEOUT}s'}
        except Exception as e:
            return {'state': 'failed', 'why': f'No answer: {self._no_answer_reason(e)}'}
        took = round(time.monotonic() - began, 2)
        if not data:
            return {'state': 'failed', 'why': 'The video came back empty', 'first_segment_seconds': took}
        out = {'state': 'works', 'why': None, 'first_segment_seconds': took,
               'bitrate_kbps': round(len(data) * 8 / dur / 1000) if dur else None}
        pic = await probe_picture(data)
        if pic:
            out.update(width=pic['width'], height=pic['height'], codec=pic['codec'])
        return out

    @staticmethod
    async def _read_capped(resp, cap: int) -> bytes:
        """The whole body, stopping at cap bytes."""
        content = getattr(resp, 'content', None)
        if content is None or not hasattr(content, 'iter_chunked'):
            return (await resp.read())[:cap]
        out = bytearray()
        async for chunk in content.iter_chunked(65536):
            out += chunk
            if len(out) >= cap:
                break
        return bytes(out[:cap])

    @staticmethod
    def _test_refusal(status: int, video: bool = False) -> dict:
        meaning = ProviderResponses.classify(status)
        what = 'The video was' if video else 'It was'
        if meaning == 'refused':
            return {'state': 'refused', 'why': f'{what} refused (HTTP {status})'}
        return {'state': 'failed', 'why': f'{what} answered with HTTP {status} '
                                          f'({ProviderResponses.MEANINGS.get(meaning, meaning)})'}

    async def handle_play_history(self, request: web.Request) -> web.Response:
        """GET /api/play-history: the last 7 days per account and per channel."""
        rep = self.play_stats.account_report()
        accounts = []
        for source in sorted(self.sources, key=lambda x: x.priority):
            acct = self._acct_id(source)
            a = rep.get(acct) or {'requests': 0, 'ok': 0, 'refused': 0, 'failed': 0,
                                  'starts': 0, 'ok_share': None, 'startup_avg': None}
            accounts.append({'id': acct, 'priority': source.priority,
                             'name': source.name or f"Account {source.priority}", **a})
        since = self.play_stats.since()
        return web.json_response({
            'days': PlayStats.KEEP_DAYS,
            'accounts': accounts,
            'channels': self.play_stats.channel_history(),
            'since': _shown_iso(datetime.fromtimestamp(since)) if since else None,
        }, headers={'Cache-Control': 'no-store'})

    async def handle_report_suggest(self, request: web.Request) -> web.Response:
        """Moments in the log that look like a problem a viewer would notice."""
        try:
            hours = int(request.query.get('hours') or 24)
        except ValueError:
            hours = 24
        hours = min(self.SUGGEST_HOURS, key=lambda h: abs(h - hours))
        look = str(request.query.get('look') or '')
        kind, _, value = look.partition(':')
        if kind not in ('channel', 'user', 'device') or not value:
            kind, value = '', ''
        minor = request.query.get('minor') in ('1', 'true', 'yes')
        order = 'newest' if request.query.get('order') == 'newest' else 'worst'

        moments = await self._moments_cached(hours)

        now = utcnow()
        w_start = (now - timedelta(hours=hours)).timestamp()
        history = self.viewing.during(w_start, now.timestamp())
        out, hidden = [], 0
        for m in reversed(moments):                      # newest first
            a, b = m['_at'].timestamp() - 60, m['_until'].timestamp() + 60
            spans = [s for s in history if s['s'] <= b and s['e'] >= a
                     and (m['channel'] is None or s['c'] == m['channel'])]
            viewers = sorted({(s['u'], s['d']) for s in spans})
            watched = sorted({s['c'] for s in spans})
            if kind == 'channel' and m['channel'] != value and not (m['channel'] is None and value in watched):
                continue
            if kind == 'user' and value not in {u for u, _ in viewers}:
                continue
            if kind == 'device' and value not in {d for _, d in viewers}:
                continue
            if m['severity'] < 2 and not minor:
                hidden += 1
                continue
            out.append({
                'at': _shown_iso(m['_at']),
                'until': _shown_iso(m['_until']),
                'channel': m['channel'],
                'severity': m['severity'],
                'title': m['title'],
                'kind': m.get('kind', ''),
                'details': [{'title': t, 'count': n} for t, n in m['counts'].most_common()],
                'viewers': [{'user': u, 'device': d} for u, d in viewers],
                'watched': watched if m['channel'] is None else [],
                # Names stay out of the note: it goes into the log, and the
                # log goes into exports.
                'note': self._clean_note(f"{m['channel']}: {m['title']}" if m['channel'] else m['title']),
            })
        # Most noticeable first, newest first within each level; or simply newest first.
        if order == 'newest':
            out.sort(key=lambda x: datetime.fromisoformat(x['at']), reverse=True)
        else:
            out.sort(key=lambda x: (x['severity'], datetime.fromisoformat(x['at'])), reverse=True)
        total = len(out)
        out = out[:ProblemScan.MAX_MOMENTS]

        channels = {m['channel'] for m in moments if m['channel']} | {s['c'] for s in history}
        users = {s['u'] for s in history if s['u']}
        devices = {s['d'] for s in history if s['d']}
        if kind and value:          # keep the current choice listed even if it fell out of the window
            {'channel': channels, 'user': users, 'device': devices}[kind].add(value)
        since_h = self.viewing.since()
        since_l = self._proxy_log_since()
        return web.json_response({
            'hours': hours,
            'order': order,
            'look': f"{kind}:{value}" if kind else '',
            'moments': out,
            'more': max(0, total - len(out)),
            'hidden_minor': hidden,
            'options': {'channels': sorted(channels, key=str.lower), 'users': sorted(users, key=str.lower),
                        'devices': sorted(devices, key=str.lower)},
            'history_since': _shown_iso(datetime.fromtimestamp(since_h)) if since_h else None,
            'log_since': _shown_iso(since_l) if since_l else None,
        }, headers={'Cache-Control': 'no-store'})

    # ---- export: gathering --------------------------------------------
    def _register_secrets(self, red: 'Redactor'):
        """Everything private this proxy itself knows about."""
        red.add_secret(self.emby_api_key, '<emby-api-key>')
        red.add_secret(self.auth.data.get('stream_key') or None, '<media-server-key>')
        red.add_secret(self.mail_password or None, '<email-app-password>')
        for dest in ('discord', 'ntfy', 'ha'):
            red.add_secret(getattr(self, f'notify_{dest}_url', '') or None, f'<{dest}-webhook>')
        if self.notify_email_to:
            red.add_named('email', self.notify_email_to)
        for addr in (self.mail_username, self.mail_from_address):
            if addr:
                red.add_named('email', addr)
        for u in self.auth.users:
            red.add_word('login', u.get('name'))
            if u.get('email'):
                red.add_named('email', u['email'])
        public_host = urllib.parse.urlsplit(self.sec_public_url).hostname if self.sec_public_url else None
        if public_host and not _is_private(public_host):
            red.add_named('host', public_host)
        for s in self.emby_sessions.values():
            for kind, key in (('user', 'user_name'), ('device', 'device_name')):
                name = str(s.get(key) or '')
                if name and name != 'unknown':
                    red.add_word(kind, name)
        # Also everyone seen this week, not only who is watching right now.
        viewing = getattr(self, 'viewing', None)
        for kind, name in (viewing.names() if viewing else ()):
            red.add_word(kind, name)
        emby_host = urllib.parse.urlsplit(self.emby_url).hostname if self.emby_url else None
        if emby_host and not _is_private(emby_host):
            red.add_named('host', emby_host)
        for src in self.sources:
            n = src.priority
            red.add_secret(src.url, f'<account-{n}-playlist>')
            parts = urllib.parse.urlsplit(src.url)
            if parts.username:
                red.add_secret(urllib.parse.unquote(parts.username), f'<account-{n}-user>')
            if parts.password:
                red.add_secret(urllib.parse.unquote(parts.password), f'<account-{n}-pass>')
            for key, val in urllib.parse.parse_qsl(parts.query):
                if key.lower() in ('username', 'user', 'password', 'pass', 'token', 'key', 'auth'):
                    red.add_secret(val, f'<account-{n}-{key.lower()}>')
            stem = os.path.splitext(os.path.basename(parts.path or src.url))[0]
            red.add_secret(stem if len(stem) >= 6 else None, f'<account-{n}-file>')
            if '_' in stem:
                red.add_word(f'account-{n}-name', stem.split('_', 1)[1])
            if src.name and len(src.name) >= 6:
                # Shorter display names ("Main", "Backup") are ordinary words
                # that appear in log lines ("AAC Main"); they are labels the
                # user typed, not credentials.
                red.add_word(f'account-{n}-name', src.name)
            # Thousands of channels usually share one address and login: once each.
            seen: Set[str] = set()
            for url in (self.channel_cache.get(n) or {}).values():
                head = url.split('?', 1)[0].rsplit('/', 1)[0] + '?' + url.partition('?')[2]
                if head not in seen:
                    seen.add(head)
                    self._register_stream_url(red, n, url)
                    if len(seen) >= 2000:
                        break
        for host in self._edge_hosts:
            if not _is_private(host):
                red.add_named('provider-host', host)

    @staticmethod
    def _register_stream_url(red: 'Redactor', n: int, url: str):
        parts = urllib.parse.urlsplit(url)
        if parts.hostname and not _is_private(parts.hostname):
            red.add_named('provider-host', parts.hostname)      # matched in any case
        m = re.match(r'/(?:live/|movie/|series/|timeshift/)?([^/]+)/([^/]+)/\d+(?:\.\w+)?$', parts.path)
        # /user/pass/id: an all-digit user name or password is still an account
        # (add_secret matches those only as whole words). A path whose first
        # part is a known word or a segment file name is not an account.
        if (m and m.group(1).lower() not in SAFE_SEGMENTS
                and not re.fullmatch(r'\d+(?:_\d+)?\.\w+', m.group(1))):
            red.add_secret(m.group(1), f'<account-{n}-user>')
            red.add_secret(m.group(2), f'<account-{n}-pass>')
        for key, val in urllib.parse.parse_qsl(parts.query):
            if key.lower() in ('username', 'user', 'password', 'pass', 'token', 'key', 'auth'):
                red.add_secret(val, f'<account-{n}-{key.lower()}>')

    def _proxy_log_window(self, start: str, end: str) -> List[str]:
        """This proxy's log lines between start and end, oldest file first."""
        backups = getattr(self, 'log_backups', LOG_DEFAULT_BACKUPS)
        paths = [f"{LOG_FILE}.{i}" for i in range(backups, 0, -1)] + [LOG_FILE]
        out: List[str] = []
        floor = datetime.strptime(start, '%Y-%m-%d %H:%M:%S').timestamp()
        for path in paths:
            try:
                if os.path.getmtime(path) < floor:
                    continue
                f = open(path, encoding='utf-8', errors='replace')
            except OSError:
                continue
            inside = False
            with f:
                for line in f:
                    line = line.rstrip('\n')
                    ts = line[:19]
                    if re.match(r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d', ts):
                        inside = start <= ts <= end
                    if inside:
                        out.append(line)
        return out

    async def _emby_get_json(self, http, path: str):
        async with http.get(self.emby_url.rstrip('/') + path) as r:
            if r.status != 200:
                raise RuntimeError(f"{path} returned HTTP {r.status}")
            return await r.json(content_type=None)

    async def _emby_log_stream(self, http, name: str, start: Optional[str], end: Optional[str],
                               first_only: bool = False, max_bytes: int = 0):
        """
        Read one of Emby's own log files through its API, line by line, without
        holding the whole file (the main log runs to tens of MB). Returns the
        first timestamp when first_only, else the lines inside [start, end]
        (or every line when start is None, up to max_bytes).
        """
        url = f"{self.emby_url.rstrip('/')}/System/Logs/{urllib.parse.quote(name)}"
        kept: List[str] = []
        buf = b''
        inside = start is None
        total = 0
        async with http.get(url) as r:
            if r.status != 200:
                raise RuntimeError(f"log {name} returned HTTP {r.status}")
            async for chunk in r.content.iter_chunked(1 << 16):
                total += len(chunk)
                buf += chunk
                *lines, buf = buf.split(b'\n')
                for raw in lines:
                    line = raw.decode('utf-8', 'replace').rstrip('\r')
                    ts = line[:19]
                    stamped = bool(re.match(r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d', ts))
                    if first_only:
                        if stamped:
                            return ts
                        continue
                    if start is not None and stamped:
                        if ts > end:
                            return kept
                        inside = ts >= start
                    if inside:
                        kept.append(line)
                        if len(kept) >= self.EMBY_MAX_LINES:
                            return kept
                if max_bytes and total >= max_bytes:
                    kept.append(f'... log cut at {max_bytes // (1024 * 1024)} MB ...')
                    return kept
        if first_only:
            line = buf.decode('utf-8', 'replace')
            return line[:19] if re.match(r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d', line) else None
        if buf and inside:
            kept.append(buf.decode('utf-8', 'replace'))
        return kept

    async def _emby_support_data(self, red: 'Redactor', start: str, end: str) -> dict:
        timeout = aiohttp.ClientTimeout(total=300, sock_connect=10, sock_read=60)
        headers = {'X-Emby-Token': self.emby_api_key, 'Accept': 'application/json'}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as http:
            info = await self._emby_get_json(http, '/System/Info') or {}
            users = await self._emby_get_json(http, '/Users') or []
            devices = (await self._emby_get_json(http, '/Devices') or {}).get('Items') or []
            sessions = await self._emby_get_json(http, '/Sessions') or []
            logs = await self._emby_get_json(http, '/System/Logs') or []
            logs = logs if isinstance(logs, list) else logs.get('Items') or []

            # Names Emby itself does not mark in its log.
            for u in users:
                red.add_word('user', u.get('Name'))
                red.add_named('id', u.get('Id'))
            for d in devices:
                red.add_word('device', d.get('Name'))
                red.add_named('id', d.get('Id'))
                red.add_named('id', d.get('ReportedDeviceId'))
            for s in sessions:
                red.add_word('device', s.get('DeviceName'))
                red.add_word('user', s.get('UserName'))
                red.add_named('id', s.get('DeviceId'))
                red.add_named('id', s.get('UserId'))
            red.add_word('server', info.get('ServerName'))
            red.add_named('id', info.get('Id'))
            for k in ('WanAddress', 'LocalAddress'):
                h = urllib.parse.urlsplit(info.get(k) or '').hostname
                if h and not _is_private(h):
                    red.add_named('host', h)

            # Which server logs cover the window. Rotated files are named
            # embyserver-<number>.txt and Emby reports created == modified, so
            # each candidate's first timestamp is read instead.
            server = [i['Name'] for i in logs if str(i.get('Name', '')).startswith('embyserver')]

            def order(name):
                m = re.search(r'-(\d+)\.txt$', name)
                return (0, int(m.group(1))) if m else (1, 0)
            server = sorted(server, key=order)[-self.EMBY_LOG_FILES_CHECKED:]
            firsts = []
            for name in server:
                try:
                    firsts.append((name, await self._emby_log_stream(http, name, None, None, first_only=True)))
                except Exception:
                    firsts.append((name, None))
            chosen = []
            for i, (name, first) in enumerate(firsts):
                nxt = next((f for _, f in firsts[i + 1:] if f), None)
                if first and first <= end and (nxt is None or nxt > start):
                    chosen.append(name)
            lines: List[str] = []
            for name in chosen:
                lines += await self._emby_log_stream(http, name, start, end)

            # ffmpeg logs are named after the play session: take the ones the
            # window's server lines mention.
            ids = set(re.findall(r'\b([0-9A-F]{12})-\d+\b', '\n'.join(lines)))
            modified = {i.get('Name'): i.get('DateModified') or '' for i in logs}
            ff_names = [n for n in modified if str(n).startswith('ffmpeg-') and not n.endswith('graph.txt')
                        and any(f'-{sid}-' in n for sid in ids)]
            ff_names = sorted(ff_names, key=lambda n: modified[n])[-self.FFMPEG_MAX_FILES:]
            ffmpeg = {}
            for name in ff_names:
                try:
                    ffmpeg[name] = '\n'.join(await self._emby_log_stream(
                        http, name, None, None, max_bytes=self.FFMPEG_MAX_BYTES))
                except Exception as e:
                    ffmpeg[name] = f'Could not read this log: {_err(e)}'
        return {'info': info, 'sessions': sessions, 'lines': lines, 'ffmpeg': ffmpeg,
                'log_files': chosen, 'users': len(users), 'devices': len(devices)}

    @staticmethod
    def _emby_session_view(s: dict, red: 'Redactor', channels: Set[str]) -> dict:
        item = s.get('NowPlayingItem') or {}
        ti = s.get('TranscodingInfo') or {}
        ps = s.get('PlayState') or {}
        title = None
        if item:
            name = item.get('Name') or ''
            title = name if (item.get('Type') == 'TvChannel' or name in channels) else '<library item>'
        ip = str(s.get('RemoteEndPoint') or '').rsplit(':', 1)[0].strip('[]')
        view = {
            'client': s.get('Client'), 'app_version': s.get('ApplicationVersion'),
            'device': red.pseudo('device', s['DeviceName']) if s.get('DeviceName') else None,
            'user': red.pseudo('user', s['UserName']) if s.get('UserName') else None,
            'network': ('local' if _is_private(ip) else 'remote') if ip else None,
            'playing': title, 'play_method': ps.get('PlayMethod'), 'paused': ps.get('IsPaused'),
        }
        if ti:
            view['transcoding'] = {k: ti.get(k) for k in (
                'Container', 'VideoCodec', 'AudioCodec', 'IsVideoDirect', 'IsAudioDirect', 'Bitrate',
                'VideoBitrate', 'AudioBitrate', 'Width', 'Height', 'Framerate', 'AudioChannels',
                'TranscodeReasons', 'VideoDecoder', 'VideoDecoderIsHardware', 'VideoEncoder',
                'VideoEncoderIsHardware', 'CurrentCpuUsage') if ti.get(k) is not None}
        return view

    def _support_settings_lines(self, red: 'Redactor') -> Tuple[List[str], int]:
        lines, changed = [], 0
        for s in self._settings_fields():
            cur = self._current_value(s)
            if s.kind == 'secret':
                shown = 'set' if cur else 'not set'
            elif s.kind == 'source':
                shown = f'<account playlist, {"URL" if re.match(r"(?i)https?://", cur or "") else "file"}>'
            else:
                shown = str(cur)
            is_changed = (s.kind not in ('secret', 'source', 'url', 'text', 'cidrs', 'origins', 'line', 'email')
                          and s.default is not None
                          and (bool(cur) != bool(s.default) if s.kind == 'bool' else str(cur) != str(s.default)))
            changed += is_changed
            mark = f'    (changed; default {s.default})' if is_changed else ''
            lines.append(f'{s.key} = {shown}{mark}')
        return [red.text(l) for l in lines], changed

    @staticmethod
    def _codes_for_export(saved: dict) -> dict:
        """provider_codes.json without the pages' own words as keys: those are
        lower-cased and cut, so a login in one would not be recognised."""
        codes, n = {}, 0
        for key, entry in (saved.get('codes') or {}).items():
            if str(key).startswith('body:'):
                n += 1
                key = f'page-{n}'
                sample = str((entry or {}).get('sample') or '')
                if len(sample) >= 120:           # cut mid-word: drop the piece
                    entry = {**entry, 'sample': sample.rpartition(' ')[0] + ' ...'}
            codes[key] = entry
        return {**saved, 'codes': codes}

    async def _build_support_bundle(self, center: datetime, start_dt: datetime, end_dt: datetime,
                                    want_emby: bool) -> dict:
        start, end = start_dt.strftime('%Y-%m-%d %H:%M:%S'), end_dt.strftime('%Y-%m-%d %H:%M:%S')
        red = Redactor()
        self._register_secrets(red)
        channels = set(self.channel_list.keys()) if self.channel_list else set()
        notes: List[str] = []
        loop = asyncio.get_running_loop()

        status = json.loads((await self.handle_status(None)).text)
        for st in status.get('streams') or []:
            for v in st.get('viewers') or []:
                v['user_name'] = red.pseudo('user', str(v.get('user_name') or ''))
                v['device_name'] = red.pseudo('device', str(v.get('device_name') or ''))
        proxy_lines = await loop.run_in_executor(None, self._proxy_log_window, start, end)
        since = self._proxy_log_since()
        if since and since > start_dt + timedelta(minutes=1):
            notes.append(f"This proxy's log only goes back to {since:%Y-%m-%d %H:%M:%S}; "
                         f"anything earlier in the window has already been rotated out.")
        emby = None
        if want_emby:
            if not (self.emby_url and self.emby_api_key):
                notes.append('Media server logs were asked for, but no media server is set up in Settings.')
            else:
                try:
                    emby = await self._emby_support_data(red, start, end)
                except Exception as e:
                    notes.append(f'The media server logs could not be read: {_err(e)}')

        def build():
            files: 'OrderedDict[str, List[str]]' = OrderedDict()
            files['proxy_log.txt'] = ([red.text(_scrub_proxy_names(l, red)) for l in proxy_lines] or
                                      [f"(The proxy logged nothing between {start_dt:%H:%M:%S} and {end_dt:%H:%M:%S}.)"])
            settings_lines, changed = self._support_settings_lines(red)
            files['settings.txt'] = settings_lines
            files['status.json'] = red.text(json.dumps(status, indent=1)).splitlines()
            for path in ('provider_codes.json', 'down_channels.json'):
                try:
                    with open(path, encoding='utf-8') as f:
                        saved = json.load(f)
                except (OSError, ValueError):
                    continue
                if path == 'provider_codes.json' and isinstance(saved, dict):
                    saved = self._codes_for_export(saved)
                files[path] = [red.text(l) for l in json.dumps(saved, indent=1).splitlines()]
            emby_dropped = Counter()
            if emby:
                kept, emby_dropped = emby_extract(emby['lines'], start, end, channels, red)
                files['emby/server_log.txt'] = kept
                timeline, gaps = emby_timeline(emby['lines'], center, channels, red)
                files['emby/playback_timeline.txt'] = timeline
                emby['gaps'] = gaps
                info = emby['info']
                server = {k: info.get(k) for k in (
                    'Version', 'OperatingSystemDisplayName', 'OperatingSystem', 'SystemArchitecture',
                    'HasPendingRestart', 'IsShuttingDown', 'CanSelfRestart') if k in info}
                server.update(log_files_read=len(emby['log_files']), users=emby['users'],
                              devices=emby['devices'])
                files['emby/server.json'] = red.text(json.dumps(server, indent=1)).splitlines()
                files['emby/sessions.json'] = red.text(json.dumps(
                    [self._emby_session_view(s, red, channels) for s in emby['sessions']
                     if s.get('NowPlayingItem') or s.get('TranscodingInfo')], indent=1)).splitlines()
                for name, text in emby['ffmpeg'].items():
                    m = re.match(r'ffmpeg-([a-z]+)-([0-9A-F]+)', name)
                    label = f"ffmpeg_{m.group(1)}_{m.group(2)}.txt" if m else 'ffmpeg_log.txt'
                    files[f'emby/{label}'] = ffmpeg_extract(text, red, center=center)

            # Verify every line. A known private value left over stops the export.
            fatal, withheld = Counter(), Counter()
            for name in list(files):
                clean = []
                for line in files[name]:
                    bad, sus = red.verify(line)
                    if bad:             # in this app's own wording, or missed once: replace it too
                        line = red.known(line)
                        bad, sus = red.verify(line)
                    if bad:
                        fatal.update(bad)
                    elif sus:
                        withheld.update(sus)
                    else:
                        clean.append(line)
                files[name] = clean
            if fatal:
                kinds = sorted({re.sub(r'-\d+|[<>]', '', k) for k in fatal})
                raise RuntimeError('a private value was still present after redaction ('
                                   + ', '.join(kinds) + '). Nothing was exported.')
            summary = self._support_summary(center, start, end, files, changed, emby, emby_dropped,
                                            red, withheld, [red.text(n) for n in notes])
            summary = [red.known(l) if red.verify(l)[0] else l for l in summary]
            if any(red.verify(l)[0] for l in summary):
                raise RuntimeError('a private value was still present in the summary. Nothing was exported.')
            out = OrderedDict([('SUMMARY.txt', summary)])
            out.update(files)
            return out, withheld

        files, withheld = await loop.run_in_executor(None, build)
        return {'files': files, 'withheld': dict(withheld), 'counts': dict(red.counts),
                'notes': [red.text(n) for n in notes], 'start': start, 'end': end}

    def _support_summary(self, center, start, end, files, changed, emby, emby_dropped, red,
                         withheld, notes) -> List[str]:
        now = utcnow()
        off = now.astimezone(_local_tz()).strftime('%z')
        up = (now - self._boot_time).total_seconds()
        now = _to_local(now)
        build_id = ''
        try:
            with open(os.path.abspath(__file__), 'rb') as f:
                build_id = hashlib.sha256(f.read()).hexdigest()[:12]
        except OSError:
            pass
        out = ['M3U Stream Manager troubleshooting export', '=' * 42,
               f"Created     {now:%Y-%m-%d %H:%M:%S} ({time.strftime('%Z')}, UTC{off[:3]}:{off[3:]})",
               f"Window      {start} to {end}"]
        marks = [(self._report_view(r), r) for r in self._reports]     # (as shown, as saved)
        marks = [(v, r) for v, r in marks if start <= v['time'].replace('T', ' ') <= end]
        if any(v['time'].replace('T', ' ') == center.strftime('%Y-%m-%d %H:%M:%S') for v, _ in marks):
            out.append(f"Around      the problem marked for {center:%Y-%m-%d %H:%M:%S}")
        out += ['', 'This install',
                f"  Build {build_id or 'unknown'}, Python {platform.python_version()}, "
                f"aiohttp {aiohttp.__version__}, up {int(up // 3600)}h {int(up % 3600 // 60)}m",
                f"  {len(self.sources)} accounts, {len(self.channel_list)} channels in the playlist, "
                f"mode {'proxy-served' if FailoverTuning.serve_playlist else 'redirect'}, "
                f"media server {'set up' if self.emby_url and self.emby_api_key else 'not set up'}",
                f"  {changed} setting{'' if changed == 1 else 's'} changed from default (see settings.txt)"]
        out += ['', 'Problems marked in the window']
        def mark_line(vr):
            v, r = vr
            line = f"  {v['time'][:10] + ' ' if start[:10] != end[:10] else ''}{v['time'][11:19]}  " \
                   f"{red.text(r['note']) or '(no note)'}"
            try:
                late = (_saved_at(r, 'marked') - _saved_at(r, 'time')).total_seconds()
            except (KeyError, ValueError):
                late = 0
            if late >= 600:
                line += f"  (marked {_ago_text(late)} later)"
            return line
        out += [mark_line(r) for r in marks] or ['  none']

        joined = '\n'.join(files.get('proxy_log.txt', []))

        def n(pat):
            return len(re.findall(pat, joined))
        # Counted first: backslashes inside f-string expressions need Python 3.12.
        starts, stops, idles, resumes = (n(r'\[START\]'), n(r'\[STOP\]'), n(r'\[IDLE\]'), n(r'\[RESUME\]'))
        banner = r'Failover tuning:|Automatic failover:|WITH FAILOVER|with automatic failover|Automatic source switching'
        restarts = n(r'M3U HLS REDIRECT PROXY WITH FAILOVER')
        failover_lines = len([ln for ln in files.get('proxy_log.txt', [])
                              if re.search('(?i)failover', ln) and not re.search(banner, ln)])
        out += ['', 'What the proxy logged in the window',
                f"  {starts} starts, {stops} stops, {n('switched source')} account switches, "
                f"{idles} idle releases, {resumes} resumes, {failover_lines} line{'s' if failover_lines != 1 else ''} about failover"
                + (f", {restarts} proxy start{'s' if restarts != 1 else ''}" if restarts else ''),
                f"  {n(' - WARNING - ')} warnings, {n(' - ERROR - ')} errors"]
        codes = Counter(re.findall(r'returned HTTP (\d+) \(([^,)]+)', joined))
        silent = n(r'got no answer from the provider') + n(r'returned HTTP 0 ')
        if codes or silent:
            parts = [f"{c} {m} x{k}" for (c, m), k in codes.most_common(8) if c != '0']
            if silent:
                parts.append(f"no answer x{silent}")
            out.append('  Provider responses: ' + ', '.join(parts))
        restarts_seen, shifted = n(r'provider feed restarted'), n(r"new feed's clock starts")
        # One count per segment: a first-try problem logs 'trying it again';
        # with retries off, the only line is the give-up one.
        seg_lost = n(r'segment download [^\n]* the media server will ask')
        seg_saved = n(r'segment arrived on the second try')
        seg_stalled = n(r'segment download [^\n]* trying it again') + \
            n(r'segment download [^\n]*(?<! again) - the media server will ask')
        if seg_stalled:
            out.append(f'  Segment downloads that stalled or failed: {seg_stalled}, '
                       f'arrived on a second try: {seg_saved}, gave up: {seg_lost}')
        if restarts_seen or shifted:
            out.append(f'  Provider feed restarts: {restarts_seen}, clock shifted to carry on: {shifted}')
        audio = sorted(set(re.findall(r"\[AUDIO\] '([^']+)'", joined)))
        if audio:
            out.append('  Audio label fixed on: ' + ', '.join(audio))

        if emby:
            ej = '\n'.join(files.get('emby/server_log.txt', []))
            out += ['', f"Media server (Emby {emby['info'].get('Version', '?')})"]
            plays = re.findall(r'(\d\d:\d\d:\d\d)\.\d+ \w+ SessionManager: Playback (start|stopped) reported '
                               r'by app (.+?) on (\S+) playing (.+?)\. ', ej)
            for ts, kind, app, dev, title in plays[:40]:
                out.append(f"  {ts}  {kind:<7} {title} on {dev} ({app})")
            if len(plays) > 40:
                out.append(f"  ... and {len(plays) - 40} more (see emby/server_log.txt)")
            if not plays:
                out.append('  No playback started or stopped in the window')
            unreachable = len(re.findall(rf' Error (?:HttpClient|SharedHttpPipelineSource): .*:{self.port}/', ej))
            for pat, label in ((r'exceeds DirectPlay limit', 'bitrate over the direct-play limit'),
                               (r'isInLocalNetwork: False', 'playback requests from outside the local network'),
                               (r'has been idle for|has gone idle', 'sessions marked idle'),
                               (r'startsDiscontinuity=True', 'stream discontinuities'),
                               (r'media sequence restarted', 'provider feed restarts seen by the media server'),
                               (r"ProcessRun '(?:Stream|Direct|Remux)[^']*' Process exited with code [1-9]", 'playback ffmpeg runs that failed'),
                               (r' (?:Error|Fatal) ', 'errors')):
                k = len(re.findall(pat, ej))
                if k:
                    extra = (f" ({unreachable} of them could not reach the proxy, for example while it restarted)"
                             if label == 'errors' and unreachable else '')
                    out.append(f"  {label}: {k}{extra}")
            gaps = emby.get('gaps') or []
            if gaps:
                out.append('  Players that stopped asking for video (see emby/playback_timeline.txt):')
                out += gaps[:15]
                if len(gaps) > 15:
                    out.append(f"  ... and {len(gaps) - 15} more")
            else:
                unseen = sum('not in a form this timeline can follow' in l
                             for l in files.get('emby/playback_timeline.txt', []))
                out.append(f'  No player went {TIMELINE_VIDEO_GAP}s or more without asking for video'
                           + (f", as far as the log shows: {unseen} play session{'' if unseen == 1 else 's'} "
                              f"could not be followed" if unseen else ''))
            if any(l.startswith('No play session within') for l in files.get('emby/playback_timeline.txt', [])):
                out.append(f'  No play session within {TIMELINE_DETAIL_MINUTES} minutes of the marked time')
            nf = len(emby['ffmpeg'])
            out.append(f"  {nf} ffmpeg log{'' if nf == 1 else 's'} for play sessions in the window; "
                       f"{sum(emby_dropped.values())} unrelated server log lines left out")

        out += ['', 'Redaction',
                '  Private values are replaced. Users, devices and servers become user-1, device-2, server-1;',
                '  internet addresses become ip-1 and host-1; account details become <account-1-user> and similar;',
                '  URL path parts and query values become <seg> and <x>. The same value keeps the same label in',
                '  every file. Addresses on the local network (192.168.x.x, 10.x.x.x, 172.16-31.x.x) are kept.',
                '  Replaced: ' + (', '.join(f"{k} {v}" for k, v in sorted(red.counts.items())) or 'nothing')]
        if withheld:
            out.append(f"  {sum(withheld.values())} line(s) withheld because they still looked private: "
                       + ', '.join(f"{k} {v}" for k, v in withheld.items()))
        for note in notes:
            out += ['', 'Note: ' + note]
        out += ['', 'Files']
        out += [f"  {name:<44} {len(lines):>7} lines" for name, lines in files.items()]
        return out

    # ---- export: endpoints --------------------------------------------
    def _prune_exports(self):
        now = time.monotonic()
        for k in [k for k, (t, _) in self._exports.items() if now - t > self.EXPORT_TTL]:
            del self._exports[k]
        while len(self._exports) > 3:
            self._exports.pop(next(iter(self._exports)))

    async def handle_support_build(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            body = {}
        body = body if isinstance(body, dict) else {}
        now = local_now()       # the export window is in the log's own text: local wall time
        try:
            center = datetime.fromisoformat(body['center']) if body.get('center') else now
            side = int(body.get('minutes') or 30)
            if center.tzinfo is not None:
                center = _to_local(center)
            if not 1 <= (now - center).days + 2 <= 3650:
                raise ValueError('out of reach')
        except (TypeError, ValueError, OverflowError, OSError):
            return web.json_response({'error': 'center must be a date and time, minutes a whole number'},
                                     status=400)
        side = max(5, min(self.EXPORT_MAX_SIDE_MIN, side))
        start, end = center - timedelta(minutes=side), min(now, center + timedelta(minutes=side))
        if self._export_busy:
            return web.json_response({'error': 'An export is already being built. Try again in a moment.'},
                                     status=409)
        self._export_busy = True
        try:
            bundle = await self._build_support_bundle(center, start, end, bool(body.get('emby')))
        except Exception as e:
            logger.warning(f"[EXPORT] Troubleshooting export stopped: {_err(e)}")
            return web.json_response({'error': f'Export stopped: {e}'}, status=422)
        finally:
            self._export_busy = False
        export_id = base64.urlsafe_b64encode(os.urandom(12)).decode().rstrip('=')
        self._prune_exports()
        self._exports[export_id] = (time.monotonic(), bundle)
        files = []
        for name, lines in bundle['files'].items():
            files.append({'name': name, 'lines': len(lines),
                          'bytes': len('\n'.join(lines).encode('utf-8')),
                          'preview': '\n'.join(lines[:self.EXPORT_PREVIEW_LINES]),
                          'truncated': len(lines) > self.EXPORT_PREVIEW_LINES})
        logger.info(f"[EXPORT] Troubleshooting export built for {bundle['start']} to {bundle['end']}: "
                    f"{len(files)} files, {sum(f['lines'] for f in files)} lines, "
                    f"{sum(bundle['withheld'].values())} withheld")
        return web.json_response({'id': export_id, 'files': files, 'withheld': bundle['withheld'],
                                  'counts': bundle['counts'], 'notes': bundle['notes'],
                                  'start': _shown_iso(start), 'end': _shown_iso(end)},
                                 headers={'Cache-Control': 'no-store'})

    async def handle_support_download(self, request: web.Request) -> web.Response:
        self._prune_exports()
        entry = self._exports.get(request.match_info.get('id', ''))
        if not entry:
            return web.json_response({'error': 'This export has expired. Build it again.'}, status=404)
        bundle = entry[1]
        root = 'm3u-support-' + re.sub(r'[^0-9]', '', bundle['start'])[:12]
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as zf:
            for name, lines in bundle['files'].items():
                zf.writestr(f'{root}/{name}', '\n'.join(lines) + '\n')
        return web.Response(body=buf.getvalue(), content_type='application/zip',
                            headers={'Content-Disposition': f'attachment; filename="{root}.zip"',
                                     'Cache-Control': 'no-store'})

    def _reject_cross_site(self, request: web.Request) -> Optional[web.Response]:
        """
        Writes come only from the dashboard. A browser cannot add a custom
        header to a cross-site request without a CORS preflight, which this
        server never grants, so a page on another site cannot change settings
        through a signed-in viewer's browser. The auth middleware applies this
        to every POST, sign-in included.
        """
        if request.headers.get('X-Requested-With') != 'm3u-dashboard':
            return web.json_response({'error': 'Changes must come from the dashboard'}, status=403)
        origin = request.headers.get('Origin')
        if origin:
            hosts = {request.host.lower()}
            # A trusted reverse proxy may pass its own address as Host and the
            # one the browser used in X-Forwarded-Host.
            fwd = request.headers.get('X-Forwarded-Host', '').split(',')[0].strip().lower()
            if fwd and self._peer_trusted(request):
                hosts.add(fwd)
            if origin == 'null' or urllib.parse.urlsplit(origin).netloc.lower() not in hosts:
                return web.json_response({'error': 'Cross-site request refused. Behind a reverse proxy, pass the '
                                                   'Host header through (or X-Forwarded-Host from a trusted proxy).'},
                                         status=403)
        return None

    async def handle_settings_get(self, request: web.Request) -> web.Response:
        return web.json_response(self._settings_payload(), headers={'Cache-Control': 'no-store'})

    async def handle_settings_post(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
        except Exception:
            return web.json_response({'error': 'Body must be JSON'}, status=400)
        changes = body.get('changes') if isinstance(body, dict) else None
        if not isinstance(changes, dict):
            return web.json_response({'error': 'Expected {"changes": {...}}'}, status=400)

        fields = {s.key: s for s in self._settings_fields()}
        errors: Dict[str, str] = {}
        clean: Dict[str, object] = {}
        for key, raw in changes.items():
            s = fields.get(key)
            if s is None:
                errors[key] = 'Unknown setting'
                continue
            if s.kind in ('secret', 'source') and isinstance(raw, str) and not raw.strip():
                # Blank means "keep the stored value" for write-only fields.
                if s.kind == 'source' and not mask_credentials(self._current_value(s) or ''):
                    errors[key] = 'Required'
                continue
            try:
                clean[key] = coerce_setting(s, raw)
            except ValueError as e:
                errors[key] = str(e)
        # A code can carry only one meaning. Check the lists as they would be
        # after this save, and report a clash on whichever list was edited.
        if not errors:
            lists = {}
            for opt, label in (('refused_codes', 'Account refused'),
                               ('rate_limit_codes', 'Rate limited'),
                               ('provider_error_codes', 'Provider-side error')):
                key = f'provider.{opt}'
                value = clean[key] if key in clean else self._current_value(fields[key])
                lists[key] = (label, parse_codes(value))
            for key, (label, codes) in lists.items():
                if key not in clean:
                    continue
                for other, (other_label, other_codes) in lists.items():
                    clash = codes & other_codes if other != key else frozenset()
                    if clash:
                        errors[key] = (f"{format_codes(clash)} {'is' if len(clash) == 1 else 'are'} "
                                       f"already under {other_label}")
                        break
        if errors:
            return web.json_response({'error': 'Some values were not accepted', 'errors': errors},
                                     status=400)
        sensitive = [k for k, v in clean.items()
                     if fields[k].section in ('security', 'email', 'emby') and self._current_value(fields[k]) != v]
        if sensitive:
            refused = await self._reconfirm(request, body)
            if refused:
                return refused

        changed = []
        async with self._settings_lock:
            clean = {k: v for k, v in clean.items() if self._current_value(fields[k]) != v}
            if clean:
                updates = {(fields[k].section, fields[k].option): ini_value(v) for k, v in clean.items()}
                try:
                    with open(self.config_file, 'r', encoding='utf-8', newline='') as f:
                        text = f.read()
                    new_text = ini_update(text, updates)
                    # Prove the result parses and holds exactly what was asked
                    # before it replaces the live file.
                    check = configparser.ConfigParser()
                    check.read_string(new_text)
                    for (sec, opt), val in updates.items():
                        if check.get(sec, opt) != val.replace('%%', '%'):
                            raise ValueError(f"[{sec}] {opt} did not round-trip")
                    write_config_atomic(self.config_file, new_text)
                except (OSError, configparser.Error, ValueError) as e:
                    logger.error(f"Settings not saved: {_err(e)}")
                    return web.json_response({'error': f'Could not save {os.path.basename(self.config_file)}: {_err(e)}'},
                                             status=500)
            for key, value in clean.items():
                s = fields[key]
                old = self._current_value(s)
                if old == value:
                    continue
                self._apply_setting(s, value)
                changed.append(key)
                if s.kind == 'secret' or s.kind == 'source':
                    logger.info(f"Setting changed: {key} updated")
                elif s.kind == 'email' or key == 'email.username':
                    logger.info(f"Setting changed: {key} {mask_email(old) if old else 'blank'} -> "
                                f"{mask_email(value) if value else 'blank'}")
                else:
                    logger.info(f"Setting changed: {key} {old!r} -> {value!r}")
        return web.json_response({'ok': True, 'changed': changed,
                                  'settings': self._settings_payload()})

    async def handle_accounts_reset(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        over = self.reset_account_usage('reset from the dashboard')
        return web.json_response({'ok': True, 'were_over_cap': over})

    async def handle_stream_end(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
            channel = str(body.get('channel') or '')[:300]
        except Exception:
            return web.json_response({'ok': False, 'error': 'Bad request'}, status=400)
        who = (request.get('user') or {}).get('name') or 'the dashboard'
        result = await self.end_paused_channel(channel, f"'{who}'" if request.get('user') else who)
        return web.json_response(result, status=200 if result.get('ok') else 409)

    async def handle_stream_end_viewer(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        try:
            body = await request.json()
            channel = str(body.get('channel') or '')[:300]
            end_id = str(body.get('viewer') or '')[:64]
        except Exception:
            return web.json_response({'ok': False, 'error': 'Bad request'}, status=400)
        who = (request.get('user') or {}).get('name') or 'the dashboard'
        result = await self.end_paused_viewer(channel, end_id, f"'{who}'" if request.get('user') else who)
        return web.json_response(result, status=200 if result.get('ok') else 409)

    async def handle_account_info_check(self, request: web.Request) -> web.Response:
        refused = self._reject_cross_site(request)
        if refused:
            return refused
        wait = 300 - (time.time() - self._account_info_forced)
        if wait > 0:
            return web.json_response({'ok': False, 'error': f'Checked just now. Try again in {math.ceil(wait / 60)} min.'},
                                     status=429)
        if not any(self._account_info_url(src) for src in self.sources):
            return web.json_response({'ok': False, 'error': "These accounts' links don't include the "
                                      "provider's account details, so there is nothing to ask."}, status=400)
        if not self._kick_account_info(force=True):
            return web.json_response({'ok': False, 'error': 'Already checking'}, status=409)
        self._account_info_forced = time.time()
        return web.json_response({'ok': True})

    def build_app(self) -> web.Application:
        app = web.Application(middlewares=[self._auth_middleware()])
        app.on_response_prepare.append(self._security_headers)
        self._add_auth_routes(app)
        
        app.router.add_get('/', self.handle_dashboard)
        app.router.add_get('/playlist.m3u', self.handle_master_playlist)
        app.router.add_get('/stream/{channel}.m3u8', self.handle_hls_playlist)
        app.router.add_get('/stream/{channel}', self.handle_hls_playlist)
        app.router.add_get('/placeholder/{filename}', self.handle_placeholder)
        app.router.add_get('/placeholder/{kind}/{gen}/{seq}.ts', self.handle_loop_segment)
        app.router.add_get('/api/videos', self.handle_videos_list)
        app.router.add_get('/api/videos/{kind}/preview', self.handle_video_preview)
        app.router.add_post('/api/videos/{kind}', self.handle_video_upload)
        app.router.add_post('/api/videos/{kind}/reset', self.handle_video_reset)
        app.router.add_get('/aac/{token}.ts', self.handle_aac_segment)
        app.router.add_get('/seg/{token}.ts', self.handle_segment)
        app.router.add_get('/status', self.handle_status)
        app.router.add_get('/api/logo', self.handle_logo)
        app.router.add_get('/logs', self.handle_logs)
        app.router.add_get('/api/settings', self.handle_settings_get)
        app.router.add_post('/api/settings', self.handle_settings_post)
        app.router.add_post('/api/accounts/reset', self.handle_accounts_reset)
        app.router.add_post('/api/accounts/check-info', self.handle_account_info_check)
        app.router.add_post('/api/streams/end', self.handle_stream_end)
        app.router.add_post('/api/streams/end-viewer', self.handle_stream_end_viewer)
        app.router.add_post('/api/accounts/add', self.handle_source_add)
        app.router.add_post('/api/accounts/remove', self.handle_source_remove)
        app.router.add_get('/api/provider-codes', self.handle_provider_codes)
        app.router.add_get('/api/reports', self.handle_reports_get)
        app.router.add_get('/api/reports/suggest', self.handle_report_suggest)
        app.router.add_get('/api/recent', self.handle_recent)
        app.router.add_get('/api/play-history', self.handle_play_history)
        app.router.add_get('/api/channels/test', self.handle_channel_test_get)
        app.router.add_post('/api/channels/test', self.handle_channel_test_start)
        app.router.add_post('/api/notify/test', self.handle_notify_test)
        app.router.add_post('/api/notify/clear', self.handle_notify_clear)
        app.router.add_post('/api/reports', self.handle_report_post)
        app.router.add_post('/api/reports/remove', self.handle_report_remove)
        app.router.add_post('/api/support/build', self.handle_support_build)
        app.router.add_get('/api/support/download/{id}', self.handle_support_download)
        app.router.add_post('/api/provider-codes/clear', self.handle_provider_codes_clear)
        app.router.add_post('/api/provider-codes/dismiss', self.handle_provider_codes_dismiss)

        app.on_startup.append(self.start_background_tasks)
        app.on_cleanup.append(self.cleanup_background_tasks)
        return app

    def run(self):
        """Start server"""
        app = self.build_app()
        
        logger.info("=" * 60)
        logger.info(f"M3U HLS REDIRECT PROXY WITH FAILOVER  version {APP_VERSION}")
        logger.info("=" * 60)
        logger.info("Mode: Native HLS with automatic failover")
        logger.info("- Fresh provider URL on each request")
        logger.info("- Emby session monitoring for failure detection")
        logger.info("- Automatic source switching on failures")
        logger.info("- Provider-down detection with placeholder video")
        logger.info("- Ghost stream detection and cleanup")
        logger.info("- Up to 3 retry attempts per stream")
        logger.info("=" * 60)
        logger.info(f"Server: http://{self.host}:{self.port}")
        logger.info(f"Playlist: http://{self.host}:{self.port}/playlist.m3u")
        logger.info(f"Status: http://{self.host}:{self.port}/status")
        logger.info("=" * 60)
        
        # Docker kills a container 10 s after asking it to stop. Leave time to
        # save the histories, whatever downloads are still running.
        web.run_app(app, host=self.host, port=self.port, access_log=None, shutdown_timeout=4)


if __name__ == '__main__':
    if len(sys.argv) > 2 and sys.argv[1] == '--reset-login':
        sys.exit(reset_login_cli(sys.argv[2]))
    config_file = sys.argv[1] if len(sys.argv) > 1 else 'config.ini'
    proxy = M3UHLSRedirectProxy(config_file)
    proxy.run()
