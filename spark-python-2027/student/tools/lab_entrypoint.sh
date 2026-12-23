#!/bin/bash
# Entrypoint of the lab container (copied into the image by the Dockerfile, set in compose.yaml), then runs the command it is given.
# Why: on Linux you run the container with your own uid (LAB_USER=$(id -u):$(id -g)). That uid has no entry in the
# image's /etc/passwd, and Hadoop inside Spark then crashes with "Invalid UID, could not determine effective user".
# Like the image's own entrypoint does for Kubernetes, we give the uid a fake passwd entry with nss_wrapper
# (shipped in the image). With the default uid 185 (macOS, Windows) nothing changes.
if ! getent passwd "$(id -u)" >/dev/null 2>&1; then
  for wrapper in /usr/lib/*/libnss_wrapper.so /usr/lib/libnss_wrapper.so /lib/*/libnss_wrapper.so; do
    if [ -s "$wrapper" ]; then
      NSS_WRAPPER_PASSWD="$(mktemp)"; NSS_WRAPPER_GROUP="$(mktemp)"
      printf 'spark:x:%s:%s:lab user:/tmp:/bin/bash\n' "$(id -u)" "$(id -g)" > "$NSS_WRAPPER_PASSWD"
      printf 'spark:x:%s:\n' "$(id -g)" > "$NSS_WRAPPER_GROUP"
      export LD_PRELOAD="$wrapper" NSS_WRAPPER_PASSWD NSS_WRAPPER_GROUP
      break
    fi
  done
fi
exec "$@"
