# M3U Stream Manager

A load balancer and failover proxy for M3U live TV. It shares channels out
across several provider accounts, moves a channel to another account when one
fails or is refused, and gives your media server (Emby, and other M3U tuners)
one playlist to use. It includes a dashboard with sign-in, a guide, and a
troubleshooting export that is safe to post publicly.

- Tags: `X.Y.Z` (exact version), `X.Y` (newest fixes, no new features), `latest`.
- Data lives in `/data` (config.ini, users, logs). Provider playlists mount at `/m3u` (read-only).
- Runs as `PUID:PGID` (default 99:100). Health check: `/health`.
- Source, setup guide and issues: https://github.com/skillsjr123/m3u-stream-manager
- Security policy and how to report a problem privately: SECURITY.md in that repository.
- Licence: MIT. Free, with every feature included. To support the project: https://github.com/sponsors/skillsjr123

The update history below is the same as CHANGELOG.md in the repository and
`/app/CHANGELOG.md` inside the image.
