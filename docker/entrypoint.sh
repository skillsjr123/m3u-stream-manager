#!/bin/sh
set -e

# First start: no settings yet, so begin from the sample that ships in the
# image. The app starts with it, and the playlists and media server details
# are then set in the dashboard under Settings.
if [ ! -f /data/config.ini ]; then
    cp /app/config.sample.ini /data/config.ini
    echo "No /data/config.ini found: started from the sample. Open the dashboard, finish setup, then add your playlists under Settings." >&2
fi

# The app serves dashboard.html from its working directory (/data). Refresh it
# from the image on every start so a rebuilt image always ships its own dashboard.
cp -f /app/dashboard.html /data/dashboard.html

PUID="${PUID:-99}"
PGID="${PGID:-100}"

if [ "$(id -u)" = "0" ] && [ "$PUID" != "0" ]; then
    # Hand the app's own files to PUID:PGID. Earlier versions ran as root, so
    # files made then are root's. The build/ folder (image sources) is left alone.
    chown "$PUID:$PGID" /data
    find /data -mindepth 1 -maxdepth 1 ! -name build -exec chown -R "$PUID:$PGID" {} +
    # Drop root for good: no supplementary groups, no way back up.
    exec setpriv --reuid="$PUID" --regid="$PGID" --clear-groups --inh-caps=-all --bounding-set=-all \
        python /app/m3u_stream_manager.py /data/config.ini
fi

exec python /app/m3u_stream_manager.py /data/config.ini
