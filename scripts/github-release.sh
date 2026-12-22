#!/usr/bin/env bash
# Attach files to a tag's GitHub release, creating the release first if it doesn't exist yet (`release.yml`: several
# jobs attach their binaries, whichever finishes first creates it).
#
#   GH_TOKEN=... scripts/github-release.sh v0.23.0 dist/todo-server [more files]
#
# The release's notes are the version's section of CHANGELOG.md (scripts/release-notes.sh), so the upgrade notes are
# on the release page, followed by GitHub's generated list of pull requests. A prerelease (`v0.24.0-rc.1`) is marked
# as one, and may have no section of its own: it then gets the generated list only. A release without a section is
# an error otherwise (the `gates` job checks it before anything is published).
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ $# -lt 2 ]]; then
  echo "usage: $0 <tag> <file>..." >&2
  exit 2
fi
tag="$1"
shift

if ! gh release view "$tag" > /dev/null 2>&1; then
  notes="$(mktemp)"
  flags=(--title "$tag" --verify-tag --generate-notes --notes-file "$notes")
  if [[ "$tag" == *-* ]]; then
    flags+=(--prerelease)
    scripts/release-notes.sh "$tag" > "$notes" 2> /dev/null || : > "$notes"
  else
    scripts/release-notes.sh "$tag" > "$notes"
  fi
  # Another job may have created it since the check above: then use that one.
  gh release create "$tag" "${flags[@]}" || gh release view "$tag" > /dev/null
  rm -f "$notes"
fi
gh release upload "$tag" "$@" --clobber
