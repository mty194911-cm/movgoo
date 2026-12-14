#!/usr/bin/env bash
# Prepares an isolated quic-go copy with the Movgoo datagram extensions.
# Usage: GO=/path/to/go patches/prepare-quic.sh <directory>
# The Windows high-resolution clock patch is applied by prepare-quic.ps1 only.
set -euo pipefail

go_bin="${GO:?set GO to the go binary}"
directory="${1:?usage: prepare-quic.sh <directory>}"
if [ "$#" -ne 1 ]; then
    echo "unknown argument: $2" >&2
    exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
module="$(cd "$root" && "$go_bin" list -m -f '{{.Dir}}' github.com/quic-go/quic-go)"
if [ -z "$module" ]; then
    echo "cannot obtain the pinned quic-go module" >&2
    exit 1
fi

mkdir -p "$directory"
directory="$(cd "$directory" && pwd)"
fork="$directory/quic-go"
if [ -e "$fork" ]; then
    echo "build directory is already in use: $directory" >&2
    exit 1
fi

cp -r "$module" "$fork"
chmod -R u+w "$fork"
cp "$root/patches/quic_datagram.go.txt" "$fork/movgoo_datagram.go"
cp "$root/patches/quic_h3_datagram.go.txt" "$fork/http3/movgoo_datagram.go"

mod="$directory/movgoo.mod"
cp "$root/go.mod" "$mod"
cp "$root/go.sum" "$directory/movgoo.sum"
"$go_bin" mod edit "-modfile=$mod" "-replace=github.com/quic-go/quic-go=$fork"
echo "$mod"
