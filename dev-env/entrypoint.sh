#!/usr/bin/env bash
# Entrypoint of the dev image: make the user running `just` known.
#
# The data-loader checks read permission for the logged-in user by name
# (`su <user> -c "test -r ..."` as root, pwd.getpwnam otherwise), and
# freva-rest names that user. In the dev setup that is you: Keycloak's
# bootstrap creates $USER (password "secret"), and the tests use $USER too.
# The image has no passwd entry for you, so without one every check fails.
#
# So add $USER, with the uid and gid that make the checks mean something:
#
#   - HOST_UID/HOST_GID, your ids on the host, when the container runs as
#     root: `just dev` starts the loader as root, like the real one, and
#     `su $USER` must then become you, not root, for `test -r` on your
#     files (FREVA_DATA_DIR) to answer as it would for you.
#   - the container's own uid and gid otherwise: under rootless podman
#     (the justfile passes no HOST_UID there, container root already is
#     you), and when the justfile runs the container as your uid.
#
# As root that is a real account (useradd); as your uid, the image leaves
# /etc/passwd and /etc/group writable for a passwd line. A dev image only.
set -euo pipefail

user="${USER:-}"
if [ -z "$user" ] || getent passwd "$user" >/dev/null; then
  exec "$@"
fi

if [ "$(id -u)" = "0" ]; then
  # A real account (passwd and shadow): `su` goes through PAM, whose
  # account check refuses a user that only has a passwd line.
  uid="${HOST_UID:-0}"
  gid="${HOST_GID:-$uid}"
  getent group "$gid" >/dev/null || groupadd -o -g "$gid" "$user"
  # -K UID_MIN=0: uid 0 under rootless podman is fine here, no warning.
  useradd -K UID_MIN=0 -o -M -N -u "$uid" -g "$gid" -d "${HOME:-/tmp}" -s /bin/bash "$user"
else
  # Running as your uid: no su, the loader checks with stat, so a passwd
  # line (in the writable /etc/passwd) is enough.
  uid="$(id -u)"
  gid="$(id -g)"
  getent group "$gid" >/dev/null || echo "$user:x:$gid:" >> /etc/group
  echo "$user:x:$uid:$gid:$user:${HOME:-/tmp}:/bin/bash" >> /etc/passwd
fi

exec "$@"
