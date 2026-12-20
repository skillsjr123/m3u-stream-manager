# syntax=docker/dockerfile:1
# M3U Stream Manager
#
# Build from this folder:   docker build -t m3u-stream-manager:local .
# Runtime layout:
#   /app   code baked into the image (m3u_stream_manager.py, dashboard.html, CHANGELOG.md, videos/)
#   /data  appdata volume: config.ini, auth.json, m3u_manager.log, down_channels.json, videos/
#   /m3u   provider M3U files (read-only)
#
# The base image is pinned by digest so a rebuild gets exactly the image that was
# tested. Dependabot (or the weekly workflow) proposes a new digest when the
# Python image is rebuilt with security fixes. To move by hand:
#   docker buildx imagetools inspect python:3.12-slim-trixie   (copy the Digest line)
# Written out in full (not through an ARG) so Dependabot can read and update it.
FROM python:3.12-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

ARG APP_VERSION=1.0.0
LABEL org.opencontainers.image.title="M3U Stream Manager" \
      org.opencontainers.image.description="Load balancer and failover proxy for M3U live TV, for Emby and other media servers" \
      org.opencontainers.image.version="${APP_VERSION}" \
      org.opencontainers.image.source="https://github.com/skillsjr123/m3u-stream-manager" \
      org.opencontainers.image.url="https://github.com/skillsjr123/m3u-stream-manager" \
      org.opencontainers.image.licenses="MIT"

# ffmpeg converts uploaded outage videos (the defaults ship ready-made). tzdata
# so log timestamps and the daily reset follow TZ. The upgrade pulls in Debian
# security fixes released since the base image was built, so a plain rebuild is
# also a patch release for OS packages.
RUN apt-get update \
 && apt-get upgrade -y \
 && apt-get install -y --no-install-recommends ffmpeg tzdata \
 && rm -rf /var/lib/apt/lists/*

# Exact versions, checked against their hashes.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /app/requirements.txt

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=Etc/UTC \
    PUID=99 \
    PGID=100

COPY m3u_stream_manager.py dashboard.html CHANGELOG.md /app/
# Licences of the parts the app and the image carry.
COPY THIRD-PARTY-NOTICES.md /app/
COPY licenses /app/licenses
# The default outage videos. Custom ones go in /data/videos/custom.
COPY videos /app/videos
# The sample settings a first start begins from when /data has no config.ini.
COPY docker/config.ini /app/config.sample.ini
COPY docker/entrypoint.sh /entrypoint.sh
# Strip CR in case the script was saved with Windows line endings
RUN sed -i 's/\r$//' /entrypoint.sh && chmod 755 /entrypoint.sh && chmod -R a+rX,go-w /app

# The app keeps its log, state and dashboard copy in the working directory.
WORKDIR /data
VOLUME ["/data"]
EXPOSE 8082

# /health answers without sign-in (/status needs a session once sign-in is on).
HEALTHCHECK --interval=60s --timeout=10s --start-period=60s --retries=3 \
  CMD python -c "import urllib.request,configparser; c=configparser.ConfigParser(); c.read('/data/config.ini'); p=c.getint('server','port',fallback=8082); urllib.request.urlopen(f'http://127.0.0.1:{p}/health', timeout=8)" || exit 1

# Starts as root only to hand /data to PUID:PGID, then runs the app as that
# user (Unraid default 99:100 = nobody:users). See docker/entrypoint.sh.
ENTRYPOINT ["/entrypoint.sh"]
