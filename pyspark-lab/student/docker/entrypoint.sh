#!/bin/sh
# Entrypoint of the lab container: run the command as the OWNER of the lab folder (/lab), not as root,
# so that the Parquet files Spark writes into data/ belong to you on your laptop (matters on Linux; on macOS and
# Windows Docker Desktop maps the owner anyway). If /lab belongs to root (Windows, rootless Docker), stay root.
uid="$(stat -c %u /lab 2>/dev/null || echo 0)"
gid="$(stat -c %g /lab 2>/dev/null || echo 0)"
if [ "$(id -u)" = 0 ] && [ "$uid" != 0 ]; then
  # Hadoop (inside Spark) needs a user NAME for the uid: give the uid an entry if it has none
  getent group "$gid" >/dev/null 2>&1 || echo "student:x:$gid:" >> /etc/group
  getent passwd "$uid" >/dev/null 2>&1 || echo "student:x:$uid:$gid:lab user:/tmp:/bin/sh" >> /etc/passwd
  exec setpriv --reuid="$uid" --regid="$gid" --clear-groups env HOME=/tmp "$@"
fi
exec "$@"
