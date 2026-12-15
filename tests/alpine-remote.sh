#!/usr/bin/env bash
# Runs brclone from its image against an Alpine host, over a real ssh login.
#
# Alpine has a different C library (musl) from the one the brclone in the image is
# built against, so that brclone cannot start there. This checks that brclone gets
# there anyway: the Alpine side has an ssh server and nothing else, and the helper
# brclone carries is installed and used without being asked for.
#
#   tests/alpine-remote.sh IMAGE
#
# Needs docker. ALPINE_IMAGE chooses the Alpine image (default alpine:3) and
# ALPINE_PLATFORM its platform, for example linux/arm64 where docker can emulate
# it; the default is the platform docker runs on.
set -euo pipefail

IMAGE="${1:?usage: tests/alpine-remote.sh IMAGE}"
ALPINE="${ALPINE_IMAGE:-alpine:3}"
PLATFORM="${ALPINE_PLATFORM:-}"
SERVER="brclone-alpine-$$"
NET="brclone-net-$$"
WORK="$(mktemp -d)"

cleanup() {
  code=$?
  if [ "$code" -ne 0 ]; then
    echo "--- the Alpine container's log ---" >&2
    docker logs "$SERVER" >&2 2>&1 || true
  fi
  docker rm -f "$SERVER" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$WORK"
  exit "$code"
}
trap cleanup EXIT

ssh-keygen -q -t ed25519 -N '' -f "$WORK/key"

cat > "$WORK/server.sh" <<'SERVER_SCRIPT'
set -e
apk add --no-cache openssh-server >/dev/null
ssh-keygen -A >/dev/null
# sshd turns away an account whose password field marks it locked ("!"), even for
# a key login. "*" means no password without meaning locked.
sed -i 's/^root:[^:]*:/root:*:/' /etc/shadow
mkdir -p /root/.ssh
cp /key.pub /root/.ssh/authorized_keys
chmod 700 /root/.ssh
chmod 600 /root/.ssh/authorized_keys
exec /usr/sbin/sshd -D -e
SERVER_SCRIPT

cat > "$WORK/client.sh" <<'CLIENT_SCRIPT'
set -euo pipefail
cp /work/key /root/key
chmod 600 /root/key
SSH="ssh -i /root/key -o StrictHostKeyChecking=accept-new -o BatchMode=yes"
HOST=root@alpine-host

echo "== waiting for the ssh server"
for _ in $(seq 1 180); do
  if $SSH "$HOST" true 2>/dev/null; then break; fi
  sleep 1
done
$SSH "$HOST" true

echo "== the host: $($SSH "$HOST" 'grep ^PRETTY_NAME= /etc/os-release; uname -m' | tr '\n' ' ')"
brclone --version

# If the brclone in this image could start there, this test would prove nothing.
$SSH "$HOST" 'cat > /tmp/brclone-from-image && chmod 755 /tmp/brclone-from-image' \
  < /usr/local/bin/brclone
if $SSH "$HOST" '/tmp/brclone-from-image --version' >/dev/null 2>&1; then
  echo "the brclone in the image runs on this host: the test no longer tests anything" >&2
  exit 1
fi
$SSH "$HOST" 'rm -f /tmp/brclone-from-image'

mkdir -p /tmp/src/sub/deep
head -c 5000000 /dev/urandom > /tmp/src/big
echo hello > /tmp/src/sub/file
for i in $(seq 1 200); do echo "file $i" > "/tmp/src/sub/deep/f$i"; done
ln -s sub/file /tmp/src/link

echo "== copy to the host; the helper is installed on the way"
brclone copy /tmp/src "$HOST:/tmp/dst" --ssh-cmd "$SSH" 2>&1 | tee /tmp/first.log
grep -q "installed the brclone helper" /tmp/first.log
# The helper that went there is the one for that host's machine type.
grep -q "for Linux $($SSH "$HOST" 'uname -m'))" /tmp/first.log
$SSH "$HOST" 'ls -l /root/.cache/brclone/'

echo "== check with the host as the source; nothing is installed a second time"
brclone check "$HOST:/tmp/dst" /tmp/src --ssh-cmd "$SSH" 2>&1 | tee /tmp/second.log
if grep -q "installed the brclone helper" /tmp/second.log; then
  echo "the helper was installed twice" >&2
  exit 1
fi

echo "== copy back from the host"
brclone copy "$HOST:/tmp/dst" /tmp/back --ssh-cmd "$SSH"
diff -r /tmp/src /tmp/back
test "$(readlink /tmp/back/link)" = sub/file

echo "== damage on the host, same size, is found from here"
$SSH "$HOST" 'printf XXXXXXXXXXXXXXXX | dd of=/tmp/dst/big bs=1 seek=1000 conv=notrunc 2>/dev/null'
if brclone check "$HOST:/tmp/dst" /tmp/src --ssh-cmd "$SSH"; then
  echo "check did not notice a damaged file" >&2
  exit 1
fi
echo "== all good"
CLIENT_SCRIPT

docker network create "$NET" >/dev/null
docker run -d --name "$SERVER" --network "$NET" --network-alias alpine-host \
  ${PLATFORM:+--platform "$PLATFORM"} \
  -v "$WORK/key.pub:/key.pub:ro" -v "$WORK/server.sh:/server.sh:ro" \
  "$ALPINE" sh /server.sh >/dev/null

docker run --rm --network "$NET" -v "$WORK:/work:ro" "$IMAGE" bash /work/client.sh
