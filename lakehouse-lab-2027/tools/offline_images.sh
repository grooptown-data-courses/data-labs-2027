#!/usr/bin/env bash
# Optional TEACHER tool, never a student step (Thibaut 2026-12-12, work-176). Students build the
# lab at home over the network ("docker compose up -d --build", about 1.5 GB: JRE base image, pyspark, Iceberg jars,
# plus the seaweedfs and iceberg-rest-fixture images). This script saves the 3 images as one tarball per CPU
# (TODO #185 d, #297 b), e.g. to keep a frozen copy of the exact images on the teacher's laptop or to test a clean
# Docker with "load" then "docker compose up -d --no-build --pull never".
#
#   tools/offline_images.sh save [file]                  teacher: the 3 images for THIS machine's CPU, one .tar.gz
#   tools/offline_images.sh save-for linux/amd64 [file]  teacher: the 3 images for ANOTHER CPU (buildx + emulation)
#   tools/offline_images.sh load [file]                  load them (teacher test); then "docker compose up -d --no-build --pull never"
#
# Default file: lakehouse-lab-images-2027-<arm64|amd64>.tar.gz in the current directory (arm64: 1.5 GB, measured 2026-11-27).
# The images are per CPU architecture: arm64 = Apple Silicon Macs, amd64 = Intel/AMD laptops (Windows, Linux,
# Intel Macs). "save-for" needs Docker Desktop (or QEMU binfmt on Linux);
# it creates a buildx builder "lh-lakehouse-cross" (docker-container driver) the first time.
set -euo pipefail
cd "$(dirname "$0")/.."
CMD="${1:-}"
IMAGES=(chrislusf/seaweedfs:4.55 apache/iceberg-rest-fixture:1.10.1 lh-lakehouse-lab:2027.1)  # = compose.yaml
host_arch() { docker version --format '{{.Server.Arch}}'; }
absolute() { case "$1" in /*) echo "$1" ;; *) echo "$OLDPWD/$1" ;; esac; }

case "$CMD" in
  save)
    FILE="$(absolute "${2:-lakehouse-lab-images-2027-$(host_arch).tar.gz}")"
    docker compose pull s3 catalog
    docker compose build lab
    echo "== saving ${IMAGES[*]} (architecture: $(host_arch)) -> $FILE"
    # write to a temp file first: a failed save (e.g. Docker disk full) must not leave a broken tarball
    trap 'rm -f "$FILE.part"' EXIT
    docker save "${IMAGES[@]}" | gzip -1 > "$FILE.part"
    mv "$FILE.part" "$FILE"
    trap - EXIT
    ls -lh "$FILE"
    ;;
  save-for)
    PLATFORM="${2:?usage: save-for linux/amd64|linux/arm64 [file]}"
    FILE="$(absolute "${3:-lakehouse-lab-images-2027-${PLATFORM#linux/}.tar.gz}")"
    BUILDER="${LH_BUILDER:-lh-lakehouse-cross}"
    docker buildx inspect "$BUILDER" >/dev/null 2>&1 || docker buildx create --name "$BUILDER" --driver docker-container >/dev/null
    TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"; rm -f "$FILE.part"' EXIT
    # the two published images: a one-line Dockerfile "FROM <image>" exported for the target platform
    # (same layers and same configuration as the original, under the original name)
    n=0
    for img in "${IMAGES[0]}" "${IMAGES[1]}"; do
      n=$((n + 1))
      echo "== $img for $PLATFORM"
      printf 'FROM %s\n' "$img" | docker buildx build --builder "$BUILDER" --platform "$PLATFORM" \
        -t "$img" -o "type=docker,dest=$TMP/image$n.tar" -
    done
    echo "== ${IMAGES[2]} for $PLATFORM (emulated build: about 10-25 min on Apple Silicon)"
    docker buildx build --builder "$BUILDER" --platform "$PLATFORM" -t "${IMAGES[2]}" \
      -o "type=docker,dest=$TMP/image3.tar" lab-image
    # one file of 3 docker-load archives ("load" below detects this layout). ustar format: no macOS
    # extended attributes (com.apple.provenance) in the archive, readable by GNU tar and bsdtar alike
    COPYFILE_DISABLE=1 tar --format=ustar -C "$TMP" -cf - image1.tar image2.tar image3.tar | gzip -1 > "$FILE.part"
    mv "$FILE.part" "$FILE"
    ls -lh "$FILE"
    ;;
  load)
    FILE="$(absolute "${2:-lakehouse-lab-images-2027-$(host_arch).tar.gz}")"
    [ -f "$FILE" ] || { echo "not found: $FILE"; exit 1; }
    # first tar header block: names "image1.tar" if the file was made by "save-for" (also with a pax header)
    first="$( (gunzip -c "$FILE" 2>/dev/null || true) | head -c 1024 | LC_ALL=C tr -d '\0' | LC_ALL=C grep -c 'image1\.tar' || true)"
    if [ "${first:-0}" != "0" ]; then
      TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT        # made by "save-for": 3 archives inside
      gunzip -c "$FILE" | tar -C "$TMP" -xf -
      for t in "$TMP"/image*.tar; do docker load -i "$t"; done
    else
      gunzip -c "$FILE" | docker load                      # made by "save": one docker-save archive
    fi
    for i in "${IMAGES[@]}"; do docker image inspect "$i" --format "ok  $i ({{.Architecture}})"; done
    a="$(docker image inspect "${IMAGES[2]}" --format '{{.Architecture}}')"
    [ "$a" = "$(host_arch)" ] || echo "WARNING: these images are $a but this machine is $(host_arch): ask for the other file"
    echo "Now: docker compose up -d --no-build --pull never, then python3 tools/check_setup.py"
    ;;
  *) sed -n '2,14p' "$0"; exit 2 ;;
esac
