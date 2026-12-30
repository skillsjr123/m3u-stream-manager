# Changelog

Every release of M3U Stream Manager is listed here, newest first. Each entry
says what was fixed for security, what was added, and what changed, so you can
see exactly what an update patches before you pull it.

- Versions follow `MAJOR.MINOR.PATCH`. A PATCH release (1.0.1) only fixes things,
  including security fixes and image rebuilds for new OS package fixes. A MINOR
  release (1.1.0) adds features. A MAJOR release (2.0.0) may need you to change
  your setup, and its entry says how.
- Image tags: `1.0.1` (exact), `1.0` (newest 1.0.x), `latest` (newest release).
  Pin `1.0` to get fixes automatically without new features.
- Security severities: Critical, High, Medium, Low. A rebuild that only pulls
  newer Debian or Python packages says which advisories it picked up.
- The version you are running is shown at the foot of the dashboard (What's new),
  and in the first lines of the log.

## [1.2.1] - 2026-12-29

A clearer troubleshooting export, on the newest Python 3.12 image. Nothing to
change when you update.

### Fixed
- The troubleshooting export's playback timeline now follows players on direct
  play in Emby, such as the Fire TV and Android TV apps. Before, it showed them
  asking for no video at all, and the summary could say nobody waited 30 seconds
  for video when someone had.
- The timeline says when a player ran out of video and played the last part again,
  and when two players in one home on the same channel can't be told apart.

### Changed
- Built on the newest Python 3.12 base image (still Python 3.12.16), with current
  Debian packages.

## [1.2.0] - 2026-12-22

Tells you when a channel is slow at the provider, looks after recordings, and
smooths over more provider trouble.

### Added
- Slow channels: when the provider sends a channel slower than it plays, every TV
  on it buffers although no request fails. The app now notices within about two
  minutes, says so on the home page, on the channel's card and in the log, and
  tries one other account. If that one is slow too, it says the channel itself is
  the problem. The limit is under Settings, Account switching: Slow channel below
  (75% of normal speed; 0 turns it off).
- Emby recordings: a channel Emby is recording is kept going with nobody
  watching, and its card says Recording. Before, it could be ended after a few
  minutes as a stream left behind.

### Fixed
- Two provider restarts in a row no longer make the picture's clock jump back.
- After a provider silence of 2 to 5 minutes, a running player carries on instead
  of starting over.
- When the provider briefly answers with an older copy of a playlist, viewers no
  longer see the last half minute again.
- Providers that answer with a list of qualities: the best one is served through
  the app like any other channel, so failures are handled and the account is not
  handed out while it is in use.
- Notifications held for quiet hours survive a restart, and one that can't be
  sent (the internet being out, for example) is tried again for up to 45 minutes.
- Fix mislabeled audio now also works when the provider cuts audio frames across
  packets.

## [1.1.1] - 2026-12-22

Fixes from a full review of the app. No new settings, and nothing to change
when you update.

### Security
- Low: a password reset code asked for earlier stops working when the password
  is changed, by you or by an admin.
- Low: behind a reverse proxy that adds its own X-Forwarded-For line, a visitor
  could get around the per-address sign-in lockout and choose the address shown
  in the log.
- Low: wrong two-step codes now count toward the lockout when turning two-step
  sign-in off. Turning it on signs you out everywhere else.
- Low: a sign-in under way while the password is being changed no longer gets
  in with the old one.
- Low: Ask again before admin changes also covers the media server's address and
  key. Passwords and the tuner link no longer stay in the page after use.
- The troubleshooting export hides more: public addresses at the end of a
  sentence or with a port, provider hosts with unusual endings, servers called
  emby.something, names of people since removed, library file names and titles,
  and logins in encoded or unusual links. If you posted an export made with an
  earlier version, look through it for these.

### Fixed
- Streams were cut off after about 4 minutes when Emby could not be asked who is
  watching: no media server connected, a wrong key, or Emby not answering for a
  while. This also affected Jellyfin, Plex and Channels DVR.
- Two channels switching accounts at the same moment could end up on one account
  and stay there.
- A second request for a channel that was still starting showed both viewers the
  Channel down video.
- Checks on down channels no longer use an account someone is watching on.
- A playlist address that does not answer no longer stops channels whose links
  are already known. One odd character in a playlist no longer drops all of it.
- A damaged auth.json (after a power cut, for example) no longer resets sign-in:
  a second copy is kept and used, and the damaged file is saved beside it.
- The export no longer refuses to build when a server or device has an everyday
  name such as Emby.
- Times on the dashboard, and the log lines around a moment, are right when the
  browser and the server are in different time zones.
- People: a refused change says why, and the two-step rule always shows what is
  in force. Settings typed while a save is running are kept. Sign out says when
  it did not work. Find it in the log and Test a channel recover after a failed
  refresh. Viewers see a provider outage.
- Applying a suggested phrase for an empty or formatted provider page works, and
  the history of provider answers no longer grows without end.
- Stopping the container saves the history first, even with downloads running,
  and no longer hangs while a channel is starting.
- A config.ini with no [sources], or a [failover] value that is not a whole
  number, no longer stops the app from starting.

### Changed
- The dashboard page is sent compressed: about a quarter of the size.

## [1.1.0] - 2026-12-20

One new setting. Nothing changes in how streams are served, and nothing changes
until you fill it in.

### Added
- Settings, Sign-in and access, Show inside other pages: name the pages allowed
  to show the dashboard inside themselves, such as Organizr, up to 5. Every other
  page is still refused. Blank, the default, keeps the dashboard out of all
  other pages as before. Sign-in works inside the page only when it uses the
  same address or domain as the dashboard.

## [1.0.1] - 2026-12-20

Small follow-up to the first release. Nothing changes in how streams are served.

### Added
- Troubleshoot, Build an export: a link to open a new GitHub issue, where the
  export zip goes. The Guide's "When things go wrong" steps link there too.

### Changed
- The dashboard's tab icon and the mark beside its name are now the app icon
  (a line splitting into three arrows), the same one shown in Unraid and on
  Docker Hub.
- The release workflow's GitHub Actions are on their current major versions
  (checkout 7, setup-python 7, the Docker actions 4, 6 and 7, Docker Hub
  description 5), all pinned to a commit.

## [1.0.0] - 2026-12-20

First public release.

### Security
- **Critical:** the `/placeholder/` route could be made to read any file in the
  data folder (config.ini, auth.json, the reset-code file, logs) by putting an
  encoded `../` in the file name. Nothing there reads a file named in the
  address any more.
  Builds before 1.0.0 were never published, but if you ran one where untrusted
  devices could reach it, change your provider passwords, media server API key
  and email app password.
- Medium: aiohttp updated from 3.9.1 to 3.14.5. This picks up the fixes for the
  aiohttp advisories published since 3.9.1, among them request smuggling
  (CVE-2024-23829, CVE-2024-52304, CVE-2025-53643), multipart denial of service
  (CVE-2024-30251), the January 2026 batch fixed in 3.13.3 (including
  CVE-2025-69227 and CVE-2025-69229) and the October 2026 batch fixed in 3.14.4
  (including CVE-2026-111750, CVE-2026-128126 and CVE-2026-111064).
- Medium: provider user names and passwords inside a playlist address are no
  longer written to the log when a playlist fails to load.
- Low: the container no longer runs the app as root. It starts as root only to
  hand the data folder to `PUID:PGID` (default 99:100), then drops to that user
  with no extra privileges.
- Low: settings values with hidden line-break characters (U+2028, U+2029, U+0085)
  or other control characters are refused, so a value can't add lines to
  config.ini.
- Low: many sign-in attempts sent at the same moment could get past the
  5-tries-in-15-minutes limit. Attempts still being checked now count toward
  the limit, so no more than 5 can be in play at once.
- Low: two admins changing users at the same moment could remove the last
  admin or create the same user twice. User changes now happen one at a time.
- Low: security headers on every answer (no content sniffing, no referrer, the
  dashboard can't be framed, a content security policy on the dashboard, and no
  caching of pages and API answers that hold private data).
- Low: the sign-in cookie is marked Secure when the dashboard is reached through
  the https public address, even when the reverse proxy isn't listed as trusted.
  A startup warning says to list it.
- Low: forwarded client addresses that include a port are read correctly, so
  sign-in limits apply to the right address.
- Low: channel names are cleaned before they go into the log.
- Low: `--reset-login` also clears an emailed reset code, and keeps auth.json
  owned by the app's user when run as root.
- The base image is pinned by digest, Python packages are installed only if
  their hashes match, and Debian security updates are applied at build time.
- Medium: a viewer account now gets only what it needs. Now playing shows each
  person by first name and type of device. Media server logins, device and app
  names, home or away, addresses, accounts and the media server address are no
  longer sent to a viewer's browser, and a viewer's list of marked problems has
  only the time and the note.
- Low: making someone an admin, or adding a new admin, now always asks for your
  own password first (and your two-step code when **Ask again before admin
  changes** is on), so a browser left signed in cannot quietly hand out admin
  rights.
- Low: when you change another person's way in (email, password, two-step),
  wrong tries at your own password now count toward the same limit as the
  sign-in page, and a blank one is refused before it is checked.
- Medium: checking your current password while signed in (changing it,
  two-step, recovery codes, unlinking email) is now under the same 15-minute
  lockout as the sign-in page, so a stolen session cannot be used to guess it.
- Low: support bundles now hide short-form IPv6 addresses (2607:fb90::1) and
  provider user names made only of digits, and the final check before a bundle
  is offered flags any public IPv6 address left in it.
- Low: when someone else signs in on the same browser tab, nothing the last
  person left open (People, Troubleshoot, an export preview, the stream list)
  is shown to them.
- Medium: the reset-code pages took a name of any length and remembered it, so
  someone on the network with no account could fill the app's memory. Names
  are cut to 254 characters like sign-in, and old entries are forgotten as
  they expire.
- Low: a channel logo address that redirected could send the proxy to an
  address inside your network. Every hop is now checked, at most 3 are
  followed, and shared (carrier-grade NAT) addresses count as private.
- Low: wrong setup codes locked first-run setup for everyone for 15 minutes.
  They now lock only the address that sent them.
- Low: a playlist web address is shown in the log by its host only, whatever
  shape its secret part has.
- Low: the two ffmpeg checks that read a piece of a provider stream are
  limited to plain files, like uploads already were.
- Low: outage-video pieces a player may ask for are all kept ready, so asking
  for them in turn cannot keep the proxy busy rebuilding them.
- Low: the dashboard's script policy no longer allows inline script. Each script
  the page ships is allowed by its fingerprint, and the buttons have no inline
  handlers, so a script slipped into the page some other way would not run.
- Low: the release workflow pins every action it uses to an exact commit, and the
  image scan uses Trivy action 0.36.0, which fixes a flaw in the older one.

### Added
- When one TV is paused on a channel that is still playing in another room,
  admins see End under that viewer on Now playing. It asks the media server to
  stop just that player; the channel, its account and the other viewers carry
  on.
- Each account on the home page has a details button. It opens a small card
  with the account's end date and days left, the connection limit and status
  the provider reports, watch time today, the last 7 days and when the
  provider was last asked, with Check now.
- Color themes. In Your account, Appearance, each person picks a theme (Dark,
  Dim, Tinted, Black for OLED screens, or Light) and an accent (Indigo, Violet,
  Pink, Rose, Orange, Green, Teal or Blue). Dim is a softer gray-blue dark;
  Tinted pulls the dark background toward the chosen accent. The
  choice is saved with their sign-in, so it follows them to another device,
  and it is in place before the page draws, so nothing flashes. Every theme
  and accent keeps text at 4.5:1 contrast or better. The log stays dark in
  every theme.
- Notifications, in Settings (admins). Send what happens to email, a Discord
  channel, an ntfy topic (phone push) or a Home Assistant webhook: the provider
  going down and coming back, an account ending soon, an account flagged for
  refusals, a channel down longer than you set, and a finished channel test.
  Choose what goes where in one grid. Quiet hours hold everything and send one
  summary when they end, and the same thing is not sent twice within 30
  minutes. Each destination has Send test and Remove. Webhook addresses are
  kept in config.ini, never shown on the page and never written to the log or
  an export.
- Test a channel, in Troubleshoot (admins). Pick a channel and it is tried on
  each account in turn, 3 seconds apart: whether it works there, how long the
  first piece of video took, the picture size and the bitrate, or why not.
  Accounts carrying a stream are left alone, a test never runs while the
  provider has asked us to slow down, and a test does not count against an
  account. The summary counts only the accounts tried;
  skipped ones are named apart, so they do not read as failures.
- A report card for each account. Under each account, Last 7 days gives the
  share of its requests to the provider that worked, how many were refused or
  failed another way, and how long its channels took to start. It turns amber
  below 90% and red below 60%.
- Channel history in Troubleshoot: the channels that froze, were held on the
  reconnecting card or switched accounts in the last 7 days, worst first. Pick
  one to list its moments in Find it in the log.
- Start-up times. Last 24 hours now says how long channels took to start, from
  press play to the first piece of video, on average and the slowest. Kept in
  play_history.json in the data folder, never put in an export.
- End channel on a paused channel. A TV switched off on a channel leaves it paused,
  and the media server keeps it for about an hour. Admins now see End channel on that
  card: the proxy stops the channel and hands back its account straight away, and
  the media server is asked to stop it too (stop, end its encoding, close its live
  stream). It only works on a paused channel nobody is watching; if the TV is
  turned back on, the channel simply starts again.
- Account end dates. Each account shows the end date and connection limit your
  provider reports, read once a day (Settings, Accounts can check again now). It
  turns amber a week before the end and red once it has passed, the status line
  says so, and the log notes it once a day.
- Channel logos on the Now playing cards, from your channel list. The app fetches
  each logo once and serves it itself, so the dashboard never loads pictures from
  elsewhere; only PNG, JPEG, WebP and GIF are accepted. A channel without one
  shows its initials. Larger logos are read to the end, so they no longer show
  cut off partway.
- A Reconnecting card instead of a frozen picture. When the provider turns a
  playing channel down on every account, the proxy pauses for a short while.
  Viewers used to see the picture freeze for up to 45 seconds. They now see a
  card saying the channel is reconnecting, and the channel comes back as soon as
  the provider answers. The card is made to match each channel's picture and
  sound, so the media server carries on without restarting the stream. It needs
  Smooth feed restarts, and can be turned off in Settings, Playlist serving.
  Like the outage videos, it can be previewed there, or replaced with a video of
  your own (Upload video), and Use default brings the original back.
- Outage videos. A channel that is down at the provider now shows a "channel
  down" video that loops on the viewer's TV until the channel passes a retest,
  then ends so the player tunes in again (a Roku restarts it on its own). Before,
  the clip played once for 30 seconds and stopped, and someone already watching
  got nothing. A tune-in that no account can play gets the same video, and the
  channel is tested in the background while it shows.
- Provider outages are recognised. When tune-ins fail on every account across
  more than one channel and a check on a channel that was working fails too,
  every new tune-in shows a "provider down" video, the home page says the
  provider is down and since when, and the provider is checked every minute
  until it answers. Streams already playing are left alone.
- Settings > Down channels > Outage videos: preview either video, upload your
  own (any common video file up to 500 MB; the first 60 seconds are used and
  converted so it loops without a break), or go back to the default. A video
  file named `channel_down.mp4` or `provider_down.mp4` put in the `videos`
  folder of the data folder is used the same way at startup.
- Styled emails. Every email (test, confirm code, reset code, account notices)
  is sent as plain text plus an HTML version of the same words, styled like
  the dashboard, with the code set apart. It works in light and dark mail apps
  and on a phone, and loads nothing from the internet. Emails are also marked
  as automatic, so out-of-office replies stay away. The log warns when the From
  address is on another domain than the sign-in, which sends mail to spam, and
  the Guide says how to train the spam filter.
- Tidier panels and Guide. Panel titles no longer carry a line describing the
  panel, and every label, tag and status line starts with a capital letter,
  including ones filled in from live data. The Guide's "When things go wrong"
  and "Using this dashboard" pages are split into short sections with tables
  for audio labels, playback types and account states, and every Guide point
  now reads the same way. Tables with long commands or labels wrap inside the
  page instead of running past it. Guide pages, section notes, Troubleshoot
  moments and Settings notes now use the full width of their window instead of
  stopping partway across. Guide pages no longer open with a grey summary line;
  where it held something useful (the server address, the Getting back in
  link, that every behavior can be changed in Settings) it is now part of the
  page.
- Sign-in for the dashboard: passwords (scrypt), optional two-step codes with
  a QR code and 10 recovery codes, admin and viewer roles, and a first-run setup
  code.
- Account setup on first sign-in.
- Getting back in without email: recovery codes, another admin, a one-time code
  written to the data folder, or `--reset-login` from the server.
- Optional email: an admin links an address to a user, the user confirms it with
  a code, and can then sign in with it, get reset codes by email and receive
  notices about changes to their account. The Guide covers app passwords for
  several providers. Microsoft accounts (Outlook.com, Microsoft 365) can't be used
  for sending.
- Security settings: require two-step, stream key, public mode, public address,
  trusted proxies.
- Who must use two-step sign-in (People, Users, admins only): Optional,
  Required for admins, or Required for everyone, plus a Required switch under
  Manage for just one person. Anyone it covers sets it up straight after
  signing in and can't turn it off; only an admin can lift it.
- The Users list is a short summary with one Manage button per person, which
  opens their role, sign-in, two-step, password, email and Remove in place.
  It no longer scrolls sideways, and on a phone each person is a card. Making
  yourself a viewer, or picking a two-step rule that covers you before you
  have set it up, now asks first.
- Ask again before admin changes (Settings, Sign-in and access; off by default):
  asks for the password, and the two-step code if used, before adding or
  promoting an admin, changing a role, turning an account off, removing an
  admin, or changing Sign-in and access or Email settings.
- Segment links expire (same place; off by default): segment links are
  encrypted as well as signed, and stop working after a set time (60 minutes
  by default, matching how long Emby keeps an idle live TV session).
- `/health` for the container health check, which works with sign-in on.
- The version number in the dashboard and the log, and What's new from the
  version at the foot of the dashboard: this update history, read from the build
  you are running.
- Find it in the log (Troubleshoot, admins only): lists moments in the log that
  look like a problem, worst first, with who was watching and on which device.
  Choose how far back under When (up to 7 days) and narrow it to a channel,
  viewer or device under Look for; Mark this marks the moment for an export.
  Who was watching is kept for a week in `viewing_history.json`; it is never
  exported, and exports now also hide the names of earlier viewers.
- The home page opens with one sentence saying whether everything is working
  or what needs a look, and a Last 24 hours list of up to three moments viewers
  would probably have noticed, with who was watching by first name and type of
  device. Admins can open each one in Troubleshoot.
- Troubleshoot explains each moment Find it in the log turns up: what happened
  in plain words, whether you need to do anything, who was watching, and the
  log lines around it, with **Open in Logs here** to read on from there.
- Logs can show the lines around a chosen time (**Around**) instead of only the
  latest ones.
- An admin can remove a mark from the Recent marks list. The log keeps its line.
- While Provider-side error has no codes, Settings offers 500, 502, 503 and 504
  (the codes most providers send when their own server fails), with **Add** or
  **Keep it empty**. Keep it empty hides the offer for good. A sample `docker/config.ini` for new installs
  has them already. Existing installs keep their settings until you choose.

### Changed
- Watching now counts people: players on your media server that are not paused.
  The line under it says how many channels they are on and how many are paused.
  Without a media server it still counts channels.
- The button on a paused card is called End channel, so it reads apart from the
  End on one player. After it, the keyboard stays in Now playing.
- The line under the status sentence has a green dot when something is playing
  and a grey one otherwise, instead of repeating the colour of the band above.
- The keyboard shortcuts sheet has a close button in its corner.
- Channel and account rows no longer change colour under the pointer, since
  clicking them does nothing.
- The media server address in the footer uses the same typeface as other
  addresses.
- On phones: an account's down row wraps instead of running off the edge, the
  Settings tabs fade at the edge to show there are more, and the account card
  fits the visible screen when the browser's bars are showing.
- An empty Now playing has a button to the Guide's page on connecting a player.
- The chips on a channel card are read out by screen readers, not only as a link
  to the Guide.
- A Troubleshoot mark's note wraps onto more lines instead of being cut off, and
  removing a mark asks first.
- Last 24 hours refits when the tiles beside it change height, not only when the
  window is resized.
- An account shows Not available for end dates only once its channel list has
  loaded without them, not in the first moments after a restart.
- An End error clears once its channel or player is gone.
- Ending a channel or one paused viewer, by hand or when the proxy moves a channel
  to another account, stops the encoding on the device that was playing it. The
  media server's session list gives no play id, so the stop goes to that device,
  and a play id is passed along when a server does give one.
- Watching now counts a channel the media server lists nobody on as one person,
  and leaves out players already ended. The dot under the status sentence is green
  only when a channel is playing, not starting or failed.
- The dashboard still loads if its file was saved with Windows line ends.
- Small actions that sit in a line of text (End, End channel, What this means,
  Check now) are the height and type of the labels beside them. On phones they
  stay small to look at and keep a full-size touch area around them.
- A paused viewer keeps the way of playing it had (Direct play, Direct
  stream and so on). Emby stops reporting conversion details on pause, which
  made a paused player read as Transcoding.
- The Rose accent shows as rose on the dark themes too (they fell back to
  indigo).
- The Watching now, Needs a look and Accounts free tiles keep their own height.
  Last 24 hours beside them shows the moments that fit and counts the rest.
- An account at its watch-time cap no longer shows in Needs a look or the
  status sentence. Its bar still turns red, and no free account still warns.
- The provider-down alert waits until the provider has been down for 2 minutes.
  A shorter outage is noted in the log only, and "The provider is back" is sent
  only after a down alert.
- A channel tuned in while the provider is refusing several accounts at once
  shows the Reconnecting card instead of the channel-down video, is not counted
  against the channel, and tunes in again on the other accounts when the pause
  ends.
- End dates are read for accounts whose list is a saved file, through the
  account in its stream links. Check now says when no account has anything to
  ask.
- The Guide's Channel history, Test a channel and Notifications parts are
  bold-led points. Themes moved to Using this dashboard and lists all five
  themes and eight accents.
- The top bar buttons no longer show their key letters. The shortcuts still
  work, and the Guide and the ? list still show them.
- A new look, Night sky. The home page opens on a full-width band with the
  status in large type and a slow beam of light behind it in your accent
  color; the beam turns amber or red when something needs a look. Watching
  now, Needs a look, Accounts free and Last 24 hours sit on one row under it.
  The beam stops when the tab is hidden or the band is scrolled away, holds
  still if you ask for reduced motion or the browser has no graphics chip, and
  becomes a soft glow where WebGL is not available. Across the whole dashboard,
  pop-ups included: rounder cards and dialogs, pill buttons, plain labels
  instead of spaced capitals, and a new typeface, Host Grotesk (SIL Open Font
  License), built into the page so it needs no internet.
- The note under Accounts is four short points (Bar, Over the cap, Resting,
  Flagged) instead of one paragraph. The Test finished notification says
  plainly what it is for.
- Settings rows line up. Every number box and switch ends at one right edge,
  the unit sits inside its box in a column shared by the whole page, and the
  number is centred in the space to its left. Boxes are sized for four digits,
  so descriptions get the width the old wide control column took.
- Shorter freezes when the provider stops answering. While a channel someone is
  watching is on hold, the proxy asks that channel's own account again every 8
  seconds, even while other requests to the provider are paused, and carries on
  as soon as it answers. Before, it waited out the whole 30-second pause first.
  Once one account has not answered, the next accounts get 2 seconds instead of
  the full wait.
- A tune-in that has not started playing yet is no longer cleaned up while the
  proxy is still holding it or trying other accounts for it. On a busy evening
  that cleanup made the next request look like a leftover stream, which was
  ended, and the viewer had to wait a minute for their app to try again.
- Seen from your provider no longer says "Looks right" when a page's own
  behavior points at the account but its wording is on Provider-side error
  text. It needs a look instead, says why, and offers to take the wording off
  the list.
- Troubleshoot leads with Find it in the log, worst first or newest first, and
  the picked moment shows beside the list (below it on phones). Marking a
  problem yourself comes next, and building an export is a closed step until
  you need it. Nothing scrolls inside the panel any more except the log lines.
- Logs and Troubleshoot show an account's name where the log says "source 3".
  The log file itself is unchanged.
- Marking the same problem twice within a minute (a double tap, or Mark this on
  a moment you already marked) keeps one mark.
- The health check uses `/health`, because `/status` needs sign-in once sign-in is on.
- Phones: the top bar no longer runs off the screen. Guide, Settings and Logs
  move into a More menu, the live time stays visible, every control is at least
  44 pixels tall, and each panel's close button stays in its top-right corner.
  Settings keeps the group you are in visible in its menu.
- Every header button shows its keyboard shortcut, and `?` opens a list of
  them. Troubleshoot is the highlighted button instead of Logs.
- Log timestamps are easier to read, and screen readers announce the
  "Lost contact with the proxy" and provider banners.
- New environment settings `PUID` and `PGID` (default 99 and 100, as on Unraid).

- The Guide and the page footer show the playlist URL that works right now:
  with the media server key when it is required (admins can copy the full URL;
  viewers are told an admin has it). The Guide's Sign-in and access section
  shows admins which protections are on.
- Turning a setting on no longer scrolls the Settings window out of place.
- An unsaved setting shows a Changed label next to its name, and one with a
  problem shows Needs fixing, instead of a coloured bar down the row's edge.
  Provider response codes that need a look are labelled the same way.
- The six summary tiles are now three: Watching now, Needs a look and Accounts
  free, with each account state counted in words.
- Now playing lists the worst channel first. Each card says in one line how the
  channel is doing, then the account, playing time and audio when it needs
  attention; the rest is under Details. What converting audio or video means is
  written under the viewer instead of only in a tooltip. It names what is really
  converted: when the media server only repackages the stream, it no longer says
  the audio is converted.
- Accounts nobody has used today fold into one line, the watch-time bar is
  explained under the list, and default account names no longer carry a
  duplicate number. Viewers no longer see the Accounts panel.
- Settings descriptions use plain words instead of terms like ingest, polls and
  backoff.
- Users and the media server key moved out of Your account into their own
  **People** panel (key U). Your account (key A) now holds only your own
  password, two-step sign-in, email and devices (and, for admins, the email
  sending test). An admin can add an email
  address to their own account there, and an admin without two-step sees why
  it is worth turning on.
- What's new opens from the version at the foot of the dashboard.
- In Manage, a user's two-step status and the Require it switch are separate
  rows, and the reset button says what it does. Choosing Admin asks first.
- Between 721 and 1560 pixels wide, the People, Guide and Logs buttons show
  their icon and key only, so the top bar stays on one row.
- The provider code lists in Settings are chips: add a code (or several at
  once), remove one with its own button. Anything that is not a three-digit
  code is refused with the reason. An empty list says No codes.
- Settings: rarely changed timing settings sit under Advanced at the end of
  each group, closed until you open it (search still finds them). Their names
  say what they do, for example Quick retries and Missed checks before
  switching. The footer says saved changes apply right away, and Save counts
  your changes.
- Long M3U sources in Settings show their end (the file or account part) and
  the full address when you point at them.
- Admins see who was watching as first name and the device's own name, for
  example Alex on Living Room TV, on the home page and in Troubleshoot alike.
  Viewers still see only the kind of device.
- A viewer's recent marks are plain rows, since there is nothing to press.
- What's new opens straight on the update history, in one scroll.
- On a phone, the Guide's tables stack into short cards instead of scrolling
  sideways.
- In Your account and People, A and U switch between them while one is open,
  and a half-filled form is cleared when you close or switch. Making yourself a
  viewer in People lands you in Your account, which says so.
- Every test suite passes. The 6 checks that used to fail were written before
  a playing stream rode out refusals for 45 seconds; they now test with that
  hold off, and the hold has its own tests. The release workflow no longer
  lets any suite fail.
- A log excerpt in Troubleshoot never starts or stops part way through an
  error's traceback. A traceback too long to show whole keeps the line that
  started it, says how many lines were left out, and shows its last lines.
  Scrolling an excerpt is kept when the list refreshes, a moment that may
  still be running gets a fresh excerpt after a minute, and the excerpt names
  the log file its lines came from.
- With Live on, the Logs panel keeps updating when the log takes more than
  3 seconds to load. It used to drop every slow answer and stop updating.
- A right password at a password re-check clears earlier typos, as signing in
  does.
- Smaller fixes: screen readers no longer read the key hint as part of each
  header button's name; the arrow keys open More; the active Settings group
  stays in view when the window narrows; Logs ignores an answer that arrives
  after a newer one; being signed out no longer flashes the offline banner;
  What's new has Try again after a load error, and keeps focus on it if
  that fails too; a viewer's Last 24 hours rows line up with an admin's; if
  another admin turns sign-in on, an open page goes to the sign-in screen.
- The background loop that runs failover detection, stale-stream cleanup,
  the daily reset and down-channel retests keeps going if one step fails; the
  failure is logged once a minute instead of stopping everything silently.
- A channel list refresh where every provider fails keeps the last good list
  (and tries again in a minute) instead of serving an empty playlist, and two
  refreshes at once fetch once. A list that comes back less than half its
  usual size is only taken once a second refresh agrees (within a few
  channels).
- When a channel is given up on, the account it was playing on is released
  straight away instead of counting as busy until cleanup, and holds the
  stream again if the media server restarts it on the same account.
- A rate limit on the account that is playing now backs off at once instead of
  being retried with a fresh sign-in, and is not counted as the account being
  refused. Several accounts refused at the edge in a short time, on more than one
  channel, start the same back-off as refusals at the provider's front door;
  channels that are down or offline ("not found") do not pause the provider
  for everyone else. When a channel is ended because every account refused
  it, the account it was on sits out the channel's next start.
- Provider playlists are read even when they hold a character that is not valid
  text, and one over 2 MB is refused instead of read whole. Key, init and
  alternate-audio addresses inside a playlist now point at the provider like
  the segments do.
- Down marks for channels gone from the lineup, or marked over a week ago, are
  dropped instead of retested forever. A stream request for a channel that is
  not in the lineup is refused before it uses an account.
- Provider code history is saved at shutdown. Odd input to segment links and
  problem marks is refused instead of logging an error.
- Daylight saving time no longer upsets timing. Time spans (idle streams,
  watch time, back-offs, holds, down marks) are measured on a clock that does
  not jump, so at the spring change a playing stream is no longer taken for
  idle and an account is not charged an extra hour, and at the autumn change
  cleanup is not an hour late. The daily reset still follows the local clock
  and runs exactly once on both change days, also when its time is skipped or
  happens twice. Saved files keep their format, so an earlier version can
  still read them, and new saves also record the exact time in UTC.
- Behind a trusted reverse proxy, the dashboard accepts the host it forwards
  (X-Forwarded-Host), and the refusal says what to set.
- The dashboard asks for status one request at a time on a slow connection;
  Ctrl+S in Settings keeps your place; closing Troubleshoot returns you to
  where you opened it, and keyboard focus stays on the moment's buttons when
  it is redrawn (after Mark this); a bookmarked #settings, #logs or #guide
  opens after you sign in; the email test works with sign-in off.
- After a burst of refusals, a channel is no longer started on an account that
  is over its cap while free accounts wait.
- End under a paused viewer does nothing if that TV has moved to another
  channel in the meantime.
- A new install with no accounts says so on the home page and offers Add an
  account, instead of "Everything is working."
- A first start with no config.ini begins from the sample settings instead of
  stopping.
- On phones the Provider down heading keeps its note and button on their own
  lines.
- Wording: "Provider OK" and "Provider pause" instead of "Portal"; the media
  server is named by what is connected; "refused" where it said "turned down";
  lines that stand alone start with a capital.
- The account details card closes with Esc after a click on its text, and the
  start-up time line comes back when Last 24 hours empties.

## Earlier builds (before version numbers)

These ran on a single test install before the first release. They are listed
so the history is complete.

### December 14, 2026
- Smooth feed restarts: when a provider restarts a channel's feed, the
  timestamps carry on from the old feed, so players don't jump or stop.
- Stalled segment downloads are retried once after 8 seconds instead of waiting
  30 seconds and failing.
- Clearer wording when the provider doesn't answer ("timed out", "could not
  connect") in place of "HTTP 0".
- The support export got a playback timeline and grouped error reports. Problems
  can be marked up to 7 days after they happened.
- Dashboard accessibility pass: stronger contrast, headings, keyboard focus kept
  inside open panels, 12px minimum text, wider page.

### December 13, 2026
- Moved from a Windows service to a Docker container.
- Settings panel: edits config.ini in place, keeps its comments and applies
  changes without a restart.
- Log rotation, and a daily reset of account watch time.
- Provider response codes are configurable, with a helper that suggests what
  an unfamiliar code means.
- Accounts can be added and removed from the dashboard.
- Guide panel: how the proxy works, how to connect media servers, preparing
  playlists.
- Audio fix: channels whose audio is labelled "AAC Main" are relabelled so
  players that refuse it can play them directly.
- Paused and released streams are shown on the Now playing cards, with who is
  watching on which device.
- Support export: mark a problem, then download a zip that is safe to post
  publicly (private values are removed, and the export stops if any are left).
- Feed restarts are marked for players, and a repeated refusal moves to another
  account.
