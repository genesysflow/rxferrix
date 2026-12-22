#!/usr/bin/env bash
# Print a version's section of CHANGELOG.md: the body of a GitHub release (`release.yml` creates the release with it),
# so the upgrade notes ("Changed: check these when upgrading") are on the release page, not only in the file.
#
#   scripts/release-notes.sh 0.23.0          # or v0.23.0
#   scripts/release-notes.sh 0.23.0 path/to/CHANGELOG.md
#
# The section is everything between its heading (`## 0.23.0 - 2026-12-10`) and the next `## ` heading, without blank
# lines at either end. The version is matched as text, not as a pattern (`0.10.0-rc.1` included), and must be
# followed by the end of the line or " - ". Exits 1 when the changelog has no such section, or an empty one: a release
# must not go out without its notes.
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "usage: $0 <version> [CHANGELOG.md]" >&2
  exit 2
fi
version="${1#v}"
changelog="${2:-$(dirname "$0")/../CHANGELOG.md}"

notes="$(awk -v heading="## $version" '
  # The section starts at its exact heading and ends at the next second-level heading.
  /^## / {
    if (found) exit
    if ($0 == heading || substr($0, 1, length(heading) + 3) == heading " - ") { found = 1; next }
  }
  found { lines[++n] = $0 }
  END {
    first = 1; last = n
    while (first <= last && lines[first] ~ /^[[:space:]]*$/) first++
    while (last >= first && lines[last] ~ /^[[:space:]]*$/) last--
    for (i = first; i <= last; i++) print lines[i]
    exit found ? 0 : 3
  }
' "$changelog")" || {
  echo "error: $changelog has no section for $version (a heading \`## $version - <date>\`)" >&2
  exit 1
}
if [[ -z "$notes" ]]; then
  echo "error: the $version section of $changelog is empty" >&2
  exit 1
fi
printf '%s\n' "$notes"
