#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

version=${SESSIONBUS_VERSION:-latest}
repo=https://github.com/sessionbus/agy-peer
case "$version" in
    latest) ;;
    *) printf '%s\n' "$version" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$' || {
        echo 'SESSIONBUS_VERSION must be latest or a stable tag such as v0.1.0.' >&2
        exit 1
    } ;;
esac
case "$(uname -s)" in
    Linux) platform=linux ;;
    Darwin) platform=darwin ;;
    *) echo 'Supported systems: Linux and macOS' >&2; exit 1 ;;
esac
case "$(uname -m)" in
    x86_64|amd64) arch=amd64 ;;
    aarch64|arm64) arch=arm64 ;;
    *) echo 'Supported architectures: amd64 and arm64' >&2; exit 1 ;;
esac

asset="agy-peer-$platform-$arch.tar.gz"
if [ -n "${SESSIONBUS_DOWNLOAD_ROOT:-}" ]; then
    base=$SESSIONBUS_DOWNLOAD_ROOT
    case "$base" in
        https://?*|http://?*|file:///*) ;;
        *) echo 'SESSIONBUS_DOWNLOAD_ROOT must be an HTTP(S) or absolute file URL.' >&2; exit 1 ;;
    esac
else
    if [ "$version" = latest ]; then
        # Pin the archive and checksum to a single resolved release.
        release=$(curl -IsS --retry 2 --connect-timeout 10 --max-time 30 -o /dev/null \
            -w '%{http_code} %{redirect_url}' "$repo/releases/latest")
        case "$release" in
            30[12378]' '"$repo/releases/tag/"*) version=${release#*"$repo/releases/tag/"} ;;
            *) echo "Cannot determine latest stable AGY peer release ($release)" >&2; exit 1 ;;
        esac
        printf '%s\n' "$version" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$' || {
            echo 'Invalid stable AGY peer release redirect' >&2
            exit 1
        }
    fi
    base="$repo/releases/download/$version"
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0
trap 'exit 1' HUP INT TERM
curl -fLsS --retry 2 -o "$tmp/$asset" -- "$base/$asset"
curl -fLsS --retry 2 -o "$tmp/SHA256SUMS" -- "$base/SHA256SUMS"
expected=$(awk -v file="$asset" '$2 == file { print $1 }' "$tmp/SHA256SUMS")
case "$expected" in
    ''|*[!0-9a-f]*) echo 'Missing, invalid, or ambiguous release checksum' >&2; exit 1 ;;
esac
[ "${#expected}" -eq 64 ] || { echo 'Invalid release checksum length' >&2; exit 1; }
if command -v sha256sum >/dev/null; then
    digest=$(sha256sum "$tmp/$asset")
else
    digest=$(shasum -a 256 "$tmp/$asset")
fi
[ "${digest%% *}" = "$expected" ] || { echo 'Release checksum mismatch' >&2; exit 1; }

tar -tzf "$tmp/$asset" > "$tmp/members"
if awk '/^\// || /(^|\/)\.\.(\/|$)/ {bad=1} END {exit !bad}' "$tmp/members"; then
    echo 'Unsafe archive member' >&2
    exit 1
fi
tar -tvzf "$tmp/$asset" > "$tmp/types"
if awk '/^[^-d]/ {bad=1} END {exit !bad}' "$tmp/types"; then
    echo 'Unexpected non-file archive member' >&2
    exit 1
fi
mkdir "$tmp/payload"
tar -xzf "$tmp/$asset" -C "$tmp/payload"
payload=$tmp/payload
if [ -f "$payload/ROLE" ] && [ "$(cat "$payload/ROLE")" = agy ] && [ -x "$payload/install" ]; then
    sh "$payload/install" </dev/null
elif { [ "$version" = v0.1.0 ] || [ "$version" = latest ]; } &&
     [ ! -e "$payload/ROLE" ] && [ ! -e "$payload/install" ] &&
     [ -f "$payload/SOURCE.txt" ] &&
     [ "$(cat "$payload/SOURCE.txt")" = af09b7f31839f7413b1efc0dcc64a29ea5f1251d ] &&
     [ -x "$payload/scripts/install" ] && [ -x "$payload/agy-peer" ]; then
    # The published v0.1.0 archive predates ROLE and the top-level installer.
    sh "$payload/scripts/install" "$payload/agy-peer" </dev/null
else
    echo 'Invalid AGY peer release archive or role' >&2
    exit 1
fi
