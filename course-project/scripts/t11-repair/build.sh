#!/usr/bin/env bash
# Use the original Dockerfile paths in a private mount namespace for byte-for-byte comparison.
set -euo pipefail
if [[ $# != 3 ]]; then
    echo "Usage: sudo bash build.sh <demo-git-dir> <go-1.27.1-root> <go-cache-dir>" >&2
    exit 2
fi
builder=$(realpath "$(dirname "$0")/build.py")
repo=$(realpath "$1")
toolchain=$(realpath "$2")
mkdir -p "$3"
cache=$(realpath "$3")
[[ $EUID == 0 && -x "$toolchain/bin/go" ]] || exit 2
# Mount only inside unshare. An empty mount point is the only host path needed here.
if [[ ! -d /go ]]; then
    mkdir /go
    trap 'rmdir /go' EXIT
fi
unshare --mount --propagation private bash -s -- "$repo" "$toolchain" "$cache" "$builder" <<'BUILD'
set -euo pipefail
mount -t tmpfs tmpfs /usr/src
mkdir /usr/src/app
if [[ "$2" != /usr/local/go ]]; then
    mount -t tmpfs tmpfs /usr/local
    mkdir /usr/local/go
    mount --bind "$2" /usr/local/go
fi
mount --bind "$3" /go
export GOPATH=/go GOROOT=/usr/local/go
export PATH=/usr/local/go/bin:$PATH
python3 "$4" "$1" /var/tmp/oop-t11-repair
BUILD
