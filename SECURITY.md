# Security

## Reporting a problem

Please don't open a public issue for a security problem. Use GitHub's
"Report a vulnerability" button on the Security tab of this repository. That
starts a private report only the maintainers can see. Say which version you run
(Your account in the dashboard, or the first lines of the log) and how to
reproduce it. You should hear back within a few days. Fixes ship as a PATCH release,
listed under Security in CHANGELOG.md.

Only the newest release gets fixes. Use the `1.0` tag (or whatever the current
MAJOR.MINOR is) to receive them automatically.

## What runs in the image

| Part | Version in 1.0.0 | Why it matters |
|---|---|---|
| Python (official `python:3.12-slim-trixie` image, pinned by digest) | 3.12.x, security-fix-only branch | Runs the app; its `ssl`, `http.cookies`, `email` and XML parts are reachable |
| aiohttp and its dependencies (multidict, yarl, propcache, frozenlist, aiosignal, aiohappyeyeballs, attrs, idna) | aiohttp 3.14.5, exact pins with hashes in requirements.txt | Parses every HTTP request from the network: the most exposed code in the image |
| ffmpeg (Debian trixie package) | 7.1.x from Debian security | Converts outage videos an admin uploads, and reads the format of one piece of a provider stream (for the Reconnecting card and Test a channel). Each run is limited to plain local files. Streams being watched don't go through it. |
| OpenSSL, glibc, libexpat, zlib, tzdata (Debian trixie) | Debian security | TLS to providers and the mail server, and everything underneath |

The app itself has no other third-party code. The dashboard is one HTML file
with no outside scripts, fonts or trackers.

## Vulnerability watch list

Check these at least weekly. The release workflow also rebuilds and scans every
Monday, and Dependabot opens a pull request when a pinned version has an update.

### aiohttp (highest priority)
- Watch: https://github.com/aio-libs/aiohttp/security/advisories (subscribe:
  Watch, Custom, Security alerts) and https://pypi.org/project/aiohttp/#history
- Recent history shows why: 3.13.3 (January 2026) fixed about ten advisories at
  once, and 3.14.4 (October 2026) fixed eight more, among them ambiguous request
  framing in the pure-Python parser (CVE-2026-111750), a quadratic slowdown in
  header handling (CVE-2026-128126) and idle connections that never timed out
  (CVE-2026-111064). Older ones include request smuggling (CVE-2024-23829,
  CVE-2024-52304, CVE-2025-53643) and multipart denial of service (CVE-2024-30251).
- What applies here: anything in the HTTP server parser, header or cookie
  handling, multipart, WebSocket, or client redirects. Static-file and
  directory-listing advisories (such as CVE-2024-23334, CVE-2024-42367 and
  CVE-2024-27306) don't apply, because the app doesn't use those features.
- Act within days for request smuggling or parser issues, even at Medium.

### Python 3.12
- Watch: https://www.python.org/downloads/ (security releases) and
  https://blog.python.org/ and the `python` image on Docker Hub.
- 3.12 gets security fixes only. In 2026: 3.12.13 (March, libexpat CVE-2026-24515
  and CVE-2026-25210), 3.12.14 (August, Expat CVE-2026-4224 and cookie control
  characters CVE-2026-3644), 3.12.15 (September, about nine fixes in ssl,
  tarfile, zipfile and urllib) and 3.12.16 (an expedited release for CA keys and
  Expat 2.9.0).
- What applies: ssl and http.cookies, and email parsing (the app sends mail
  but doesn't read it). tarfile and zipfile don't apply: the app writes zips but
  never opens ones it's given.
- 3.12 reaches end of life in October 2028. Plan the move to a newer branch well
  before then, and check that aiohttp ships wheels for it first.

### Debian trixie packages (ffmpeg, OpenSSL, glibc, libexpat)
- Watch: https://security-tracker.debian.org/tracker/ (search the source
  package), https://www.debian.org/security/ (DSAs) and
  https://tracker.debian.org/pkg/ffmpeg
- ffmpeg had DSA-6361-1 (fixed in 7:7.1.5-0+deb13u1), and the tracker still lists
  a number of open, mostly low-impact issues for trixie (for example
  CVE-2026-137906 and CVE-2026-135712). ffmpeg here reads files an admin
  uploads and single pieces of provider streams, so a decoder bug for H.264,
  AAC or MPEG-TS could be reached by a provider that sends a crafted stream.
  Take fixes as they land.
- OpenSSL and glibc fixes ship in a rebuild: the Dockerfile runs `apt-get upgrade`,
  so rebuilding pulls in whatever Debian has released.

### Scanners
- `pip-audit --require-hashes -r requirements.txt` (Python packages; run in CI)
- Trivy: `trivy image --severity HIGH,CRITICAL --ignore-unfixed <image>` (OS packages
  and Python; run in CI, and fails the build on fixable High or Critical)
- Docker Scout on Docker Hub also shows image vulnerabilities once the image is pushed.

## Things to be wary of in the design

These are known trade-offs, not open bugs. Each is a candidate for a future release.

- **Segment links, by default, never expire.** Unless an admin turns on Segment
  links expire, the `/seg/` and `/aac/` links carry the provider's segment address
  in readable form (signed, not encrypted) and stay valid until the app restarts.
  Anyone who copies one from a player can read the provider's host and fetch that
  one segment. Turn on Segment links expire, and the stream key, if the playlist
  leaves your network.
- **Unknown channel names on `/stream`.** A request for a channel that isn't in
  the playlist still sets up internal state before it is refused. With the stream
  key off, someone on the network could fill memory with made-up names.
- **Provider redirects are followed.** A provider (or anyone who can change
  your playlist files) could redirect the proxy to an address inside your
  network. Only use playlists from providers you trust, and keep the `/m3u`
  folder read-only.
- **Password re-check for admin actions is optional.** Unless an admin turns on
  Ask again before admin changes, adding or promoting an admin, changing roles and
  changing security or email settings use the current session only, so a stolen
  admin session could add a new admin. Turn it on, sign out on shared devices, and
  use two-step.
- **Two-step setup without a password.** In the first 10 minutes after sign-in,
  starting two-step setup doesn't ask for the password again.
- **Someone can lock out a named user for 15 minutes** by failing their sign-in on
  purpose. This is the usual trade-off for brute-force protection.
- **Changing your password doesn't sign out your current session** (other
  sessions are signed out).
- **The data folder is the root of trust.** The one-time reset code is written
  there, and auth.json lives there. Anyone who can read the appdata share can
  take over the dashboard. Keep the share private.
- **The address it is opened by is not checked.** The app answers whatever
  host name a browser used to reach it, so a web page that points its own name
  at your server's address (DNS rebinding) can read the playlist through a
  browser on your network, as any device on the network can. With sign-in on
  (the default) the dashboard and its settings stay out of reach, because the
  session cookie is not sent. With sign-in turned off, that page could change
  settings. Keep sign-in on.
- **No built-in HTTPS.** Put a reverse proxy, tunnel or VPN in front of it before
  exposing it beyond your home network, and list the proxy in trusted proxies.
- **`--reset-login` while the app is saving** could lose one of the two writes. Run it
  when nobody is changing users.
