#!/bin/bash
# Builds the program for every system for which it is offered, adds the licenses that have to come with it, and writes the
# checksums of the files:
#
#   build.sh VERSION FOLDER
#
# FOLDER must be empty or not exist yet. The programs contain the commit and whether files were changed since, so programs for
# others are built from a checkout without changes. To check the files: shasum -a 256 -c checksums.txt, or sha256sum -c checksums.txt
set -euo pipefail
export LC_ALL=C
# The settings of whoever builds must not change the programs. GOENV=off ignores those from "go env -w", also a GOPROXY, which has
# to be in the environment then. GOWORK=off ignores a go.work in a folder above, which can replace packages.
export GOENV=off GOWORK=off CGO_ENABLED=0 GOFLAGS= GOAMD64=v1 GOARM64=v8.0 GOFIPS140=off
unset GOEXPERIMENT

fail() {
	echo "build.sh: $1" >&2
	exit 1
}

[ $# -eq 2 ] || fail "usage: build.sh VERSION FOLDER"
version=$1
folder=$2
case $version in
'' | [!0-9A-Za-z]* | *[!0-9A-Za-z.+-]*) fail "VERSION must start with a letter or a digit, and have only these, dots, plus signs and hyphens" ;;
esac
case $folder in
'') fail "FOLDER is empty" ;;
/*) ;;
*) folder=$PWD/$folder ;;
esac

mkdir -p "$folder"
content=$(ls -A "$folder")
[ -z "$content" ] || fail "$folder is not empty"

# Files that were not finished must not look like a complete download. The folder was empty, so they are all from here.
trap 'rm -f "$folder"/opendivdb-* "$folder/LICENSES.txt" "$folder/checksums.txt"' EXIT

cd "$(dirname "$0")"
go version
# This file makes a FOLDER in the checkout count as a change, which it is for Go too, unless Git ignores it.
: >"$folder/checksums.txt"
if changes=$(git status --porcelain 2>/dev/null) && [ -n "$changes" ]; then
	echo "build.sh: warning: the checkout has changes that are not committed, or FOLDER is in it. The programs will say so" >&2
fi
for system in linux darwin; do
	for processor in amd64 arm64; do
		GOOS=$system GOARCH=$processor go build -trimpath -ldflags "-X main.version=$version" -o "$folder/opendivdb-$system-$processor" .
	done
done
cp LICENSES.txt "$folder/LICENSES.txt"

cd "$folder"
if command -v shasum >/dev/null; then
	shasum -a 256 opendivdb-* LICENSES.txt >checksums.txt
else
	sha256sum opendivdb-* LICENSES.txt >checksums.txt
fi
trap - EXIT
