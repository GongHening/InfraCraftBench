#!/bin/sh
# fetch.sh URL DIGEST DEST [sha256|sha512]
# Download URL to DEST and keep it only if its digest is DIGEST (hex). Used by the image builds for every
# pinned download in images/training/pins.env; a mismatch stops the build instead of installing the file.
set -eu
url=$1 digest=$2 dest=$3 algo=${4:-sha256}
case "$algo" in sha256|sha512) ;; *) echo "fetch.sh: unknown digest algorithm $algo" >&2; exit 2 ;; esac
tmp="$dest.part"
rm -f "$tmp"
curl -fsSL --retry 5 --retry-delay 10 --retry-all-errors --connect-timeout 30 -o "$tmp" "$url"
actual=$("${algo}sum" "$tmp" | cut -d' ' -f1)
if [ "$actual" != "$digest" ]; then
    echo "fetch.sh: $algo of $url is $actual, the pin says $digest" >&2
    rm -f "$tmp"
    exit 1
fi
mv "$tmp" "$dest"
