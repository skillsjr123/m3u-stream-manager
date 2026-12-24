<img src="assets/icon-128.png" alt="" width="96" height="96">

# M3U Stream Manager

A load balancer and failover proxy for M3U live TV. It shares channels out
across several provider accounts, moves a channel to another account when one
fails or is refused, and gives your media server one playlist to use.

It is for playlists from accounts you are entitled to use. No channels,
playlists or provider details are included, and some providers do not allow an
account to be shared: check your provider's terms.

## What it does

- One playlist for your media server, served from every account you add.
- One stream per provider account, with a daily watch-time cap per account.
- Failover: a refused, rate limited or stalled channel moves to another account.
- Outage videos when a channel or the whole provider is down, and a
  Reconnecting card while a channel is held.
- A dashboard: what is playing and who is watching, account health and end
  dates, Troubleshoot (find or mark a problem, export a bundle that is safe to
  post), settings that apply without a restart, and a built-in Guide.
- Sign-in with admin and viewer roles, optional two-step codes, and optional
  notifications by email, Discord, ntfy or Home Assistant.

Emby is supported and tested. Jellyfin, Plex (through a playlist manager that
presents a tuner) and Channels DVR should work as M3U tuners; who is watching
is only read from Emby today.

## Install on Unraid

1. Install **m3u-stream-manager** from Community Applications and start it.
2. Open the WebUI. Create the first admin with the code in `setup_code.txt` in
   the appdata folder.
3. In Settings, Accounts, add one playlist per provider account (a web address,
   or a file in the `/m3u` folder). In Settings, Media server, add your media
   server's address and an API key.
4. In your media server, add an M3U tuner with
   `http://YOUR-SERVER-ADDRESS:8082/playlist.m3u`.

The host port and the container port must be the same number, and match the
port under `[server]` in `config.ini` (8082 unless you change it), because the
proxy builds its own stream addresses from that port.

## Install with Docker

```sh
docker run -d --name m3u-stream-manager \
  -p 8082:8082 \
  -e TZ=Etc/UTC -e PUID=99 -e PGID=100 \
  -v /path/to/appdata/m3u-stream-manager:/data \
  -v /path/to/your/m3u-files:/m3u:ro \
  --security-opt no-new-privileges:true \
  --restart unless-stopped \
  skillsjr123/m3u-stream-manager:latest
```

Or use `docker/docker-compose.yml`. The same port rule applies: both sides of
`-p` are the same number.

| Path in the container | What it holds |
|---|---|
| `/data` | Settings (`config.ini`), users, the log, custom outage videos. Keep it private. |
| `/m3u` | Your provider M3U files, one per account, read-only. Optional. |

The app runs as `PUID:PGID` (default 99:100) after the start script hands
`/data` to that user. Health check: `/health`.

## Tags

- `1.0.1`: an exact version.
- `1.0`: the newest 1.0.x, which gets fixes without new features.
- `latest`: the newest release.

## Updating and going back

Pull the new tag and recreate the container. Your settings live in `/data` and
are kept. To go back, use the previous exact version tag.

## Security

Read [SECURITY.md](SECURITY.md) for how to report a problem privately and for
the known trade-offs. In short: keep the appdata folder private, turn on the
media server key and expiring segment links before the playlist leaves your
network, and put a reverse proxy, tunnel or VPN in front of it rather than
opening the port to the internet.

## Help

Open the Guide in the dashboard first. For a problem, use Troubleshoot, Export:
the bundle replaces every private value and can be attached to an issue in
[Issues](https://github.com/skillsjr123/m3u-stream-manager/issues). For a security problem, follow [SECURITY.md](SECURITY.md)
instead of opening an issue.

## Support the project

M3U Stream Manager is free, and every feature is included. If it helps you and
you'd like to give something back, you can
[sponsor it on GitHub](https://github.com/sponsors/skillsjr123). Thank you.

## Licence and third-party notices

Released under the MIT licence: see [LICENSE](LICENSE).

Third-party parts and their licences are listed in
[THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md). The update history is in
[CHANGELOG.md](CHANGELOG.md).
