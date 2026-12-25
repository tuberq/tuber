#!/usr/bin/env bash
#
# Puts the release files in <dir> on <tag>'s GitHub release, making the release
# if there isn't one. release.yml runs it, for Linux and then for macOS.
# Usage: release-files.sh <tag> <dir>
#
# A target already on the release is left as it is. A build of the same tag
# gives an archive with another checksum, and the Homebrew formula has the
# checksum of the one it was made from. The notes of a release that's there
# are left alone too, as they're edited by hand.

set -euo pipefail

tag=$1
cd "$2"

shopt -s nullglob
archives=(tuber-*.tar.gz)
if [ ${#archives[@]} -eq 0 ]; then
  echo "::error::no release files in $2"
  exit 1
fi

if ! gh release view "$tag" --json tagName >/dev/null 2>&1; then
  # A tag with a pre-release part, like v0.17.0-dev.1, isn't the latest release.
  prerelease=false
  case $tag in *-*) prerelease=true ;; esac
  # Given files, gh publishes the release only once they're all on it.
  gh release create "$tag" --verify-tag --title "$tag" --generate-notes \
    --prerelease="$prerelease" "${archives[@]}" "${archives[@]/%/.sha256}"
  exit
fi

there=$(gh release view "$tag" --json assets --jq '.assets[].name')
for archive in "${archives[@]}"; do
  if grep -qxF "$archive" <<<"$there" && grep -qxF "$archive.sha256" <<<"$there"; then
    echo "$archive is already on $tag, so it's left as it is"
    continue
  fi
  # The checksum goes last. If an upload stops halfway, the target has no
  # checksum yet, so no formula was made from it and both can be replaced.
  gh release upload "$tag" --clobber "$archive"
  gh release upload "$tag" --clobber "$archive.sha256"
done
