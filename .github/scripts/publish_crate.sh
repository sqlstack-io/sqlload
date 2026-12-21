#!/usr/bin/env bash
# Publishes one workspace crate to crates.io at the release version, so a Publish run can be rerun.
#
# Each crate requires the crates before it at exactly this version, but crates.io can take longer
# than the minute `cargo publish` waits to list a crate it accepted, and then the next crate fails
# to package. This waits until crates.io lists each dependency, and skips the crate when crates.io
# already has this version, so dispatching Publish again finishes a release a step left half done.
#
#   CARGO_REGISTRY_TOKEN=... .github/scripts/publish_crate.sh <crate> <version> [<dependency> ...]
#
# PUBLISH_CRATE_WAIT_SECONDS sets how long to wait for each dependency (default 900).
set -euo pipefail

crate="$1"
version="$2"
shift 2
wait_seconds="${PUBLISH_CRATE_WAIT_SECONDS:-900}"

# Whether the crates.io sparse index, which cargo resolves against, lists this crate version.
listed() {
  local name="$1" entries
  entries="$(curl --fail --silent --max-time 30 --header 'Cache-Control: no-cache' \
    "https://index.crates.io/${name:0:2}/${name:2:2}/${name}")" || return 1
  grep --quiet --fixed-strings "\"vers\":\"$2\"" <<< "${entries}"
}

if listed "${crate}" "${version}"; then
  echo "crates.io already has ${crate} ${version}; skipping it."
  exit 0
fi

for dependency in "$@"; do
  waited=0
  until listed "${dependency}" "${version}"; do
    if (( waited >= wait_seconds )); then
      echo "crates.io still doesn't list ${dependency} ${version} after ${wait_seconds}s, so ${crate} can't be packaged yet. Dispatch Publish again for this tag later." >&2
      exit 1
    fi
    echo "Waiting for crates.io to list ${dependency} ${version} (${waited}s so far)."
    sleep 20
    waited=$(( waited + 20 ))
  done
done

cargo publish --locked -p "${crate}"
