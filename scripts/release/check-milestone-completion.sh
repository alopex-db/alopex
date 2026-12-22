#!/usr/bin/env bash
# Read-only final release check. Requires gh and jq.
set -euo pipefail
if [[ $# != 3 || ! $1 =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ || ! $2 =~ ^[1-9][0-9]*$ || ! $3 =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: $0 vX.Y.Z MILESTONE_NUMBER TRACKER_ISSUE_NUMBER" >&2
  exit 2
fi
version=$1
milestone=$2
tracker=$3
query='query($milestone: Int!, $tracker: Int!) {
  repository(owner: "alopex-db", name: "alopex") {
    issue(number: $tracker) { number state milestone { number } }
    milestone(number: $milestone) {
      number title state
      issues(states: OPEN) { totalCount }
      pullRequests(states: OPEN) { totalCount }
    }
  }
}'

gh api graphql -f query="$query" -F milestone="$milestone" -F tracker="$tracker" |
  jq -e --arg version "$version" --argjson milestone "$milestone" --argjson tracker "$tracker" '
    .data.repository as $repo |
    if ($repo.issue | .number != $tracker or .state != "CLOSED" or .milestone.number != $milestone)
    then error("release tracker missing, open, or outside milestone")
    elif ($repo.milestone | .number != $milestone or .title != $version or .state != "CLOSED"
          or .issues.totalCount != 0 or .pullRequests.totalCount != 0)
    then error("version milestone missing, open, mismatched, or has open items")
    else true end' >/dev/null
echo "$version milestone $milestone closed with zero open items; tracker #$tracker closed"
