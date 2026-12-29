#!/bin/bash
# Builds the program for every system for which it is offered, and writes the checksums of the files:
#
#   build.sh VERSION FOLDER
#
# FOLDER must be empty or not exist yet. To check the files: shasum -a 256 -c checksums.txt, or sha256sum -c checksums.txt
set -euo pipefail
export LC_ALL=C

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
trap 'rm -f "$folder"/opendivdb-* "$folder/checksums.txt"' EXIT

cd "$(dirname "$0")"
for system in linux darwin; do
	for processor in amd64 arm64; do
		CGO_ENABLED=0 GOOS=$system GOARCH=$processor \
			go build -trimpath -ldflags "-X main.version=$version" -o "$folder/opendivdb-$system-$processor" .
	done
done

cd "$folder"
if command -v shasum >/dev/null; then
	shasum -a 256 opendivdb-* >checksums.txt
else
	sha256sum opendivdb-* >checksums.txt
fi
trap - EXIT
