#!/usr/bin/env bash
# Install the exact Nim 2.2.10 compiler for Linux and macOS jobs without making
# one origin a single point of failure.
#
# Order of preference, each step skipping the ones after it on success:
#   1. a verified installation already present in the runner tool cache
#      (persistent on self-hosted runners, restored by actions/cache on
#      GitHub-hosted runners) -- no network access at all;
#   2. the nim-lang/nightlies GitHub release that publishes the official
#      2.2.10 archives;
#   3. nim-lang.org.
# Every downloaded archive must match the pinned SHA-256 before it is unpacked,
# so the source never decides which bytes run.
set -euo pipefail

readonly nim_version='2.2.10'
readonly release_tag='2026-04-24-version-2-2-bfeb3146d1638b39f69007a4ae5a23e23ae4e5ef'
readonly mirror_base="https://github.com/nim-lang/nightlies/releases/download/${release_tag}"
readonly origin_base='https://nim-lang.org/download'
readonly marker_name='.alopex-archive-sha256'

: "${RUNNER_OS:?RUNNER_OS is required}"
: "${RUNNER_ARCH:?RUNNER_ARCH is required}"
: "${RUNNER_TOOL_CACHE:?RUNNER_TOOL_CACHE is required}"
: "${GITHUB_PATH:?GITHUB_PATH is required}"

case "${RUNNER_OS}/${RUNNER_ARCH}" in
  Linux/X64)
    platform='linux_x64'
    expected_sha256='0a3a38752e97e9d44aa479b3a7b37336dfe0176daf22ee5b5218ad0991ecd211'
    ;;
  Linux/ARM64)
    platform='linux_arm64'
    expected_sha256='cd86a6e2bcbf029c4870aa51df5c0169345dbf9959889112fd15d403c13ae33a'
    ;;
  macOS/ARM64)
    platform='macosx_arm64'
    expected_sha256='9a3b012d0680d11d6163dd2f145470b090c1045f5e634f42daf119bea1cb2b5e'
    ;;
  macOS/X64)
    platform='macosx_x64'
    expected_sha256='35df59b9bbe9f5dfcdf40a82b41037e6ac499e2ec0be6688cd3dd0e55c8bc851'
    ;;
  *)
    echo "no pinned Nim ${nim_version} archive for ${RUNNER_OS}/${RUNNER_ARCH}" >&2
    exit 2
    ;;
esac

asset="nim-${nim_version}-${platform}.tar.xz"
tool_cache="${RUNNER_TOOL_CACHE%/}"
case "${tool_cache}" in
  ''|'/')
    echo "unsafe RUNNER_TOOL_CACHE: ${tool_cache:-<empty>}" >&2
    exit 2
    ;;
esac
install_root="${tool_cache}/alopex-nim"
install_dir="${install_root}/${nim_version}-${platform}-${expected_sha256:0:12}"

log() {
  printf '%s [nim-install] %s\n' "$(date +'%Y-%m-%d %H:%M:%S')" "$*"
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -- "$1" | cut -d' ' -f1
  else
    shasum -a 256 -- "$1" | cut -d' ' -f1
  fi
}

reported_version() {
  "$1" --version 2>/dev/null | sed -n 's/.*Version \([0-9][0-9.]*\).*/\1/p' | head -n 1
}

# A directory counts only when it was produced by this script from the pinned
# archive and its compiler reports exactly the required version.
installation_is_valid() {
  local dir="$1"
  [[ -x "${dir}/bin/nim" && -f "${dir}/${marker_name}" ]] || return 1
  [[ "$(cat -- "${dir}/${marker_name}")" == "${expected_sha256}" ]] || return 1
  [[ "$(reported_version "${dir}/bin/nim")" == "${nim_version}" ]] || return 1
}

fetch() {
  curl --fail --silent --show-error --location \
    --proto '=https' --tlsv1.2 \
    --retry 3 --retry-delay 2 --retry-all-errors \
    --connect-timeout 20 --max-time 300 \
    --output "$2" -- "$1"
}

if installation_is_valid "${install_dir}"; then
  log "using verified Nim ${nim_version} already present in the tool cache"
else
  mkdir -p -- "${install_root}"
  staging="$(mktemp -d "${install_root}/.staging.XXXXXX")"
  trap 'rm -rf -- "${staging}"' EXIT
  archive="${staging}/${asset}"

  downloaded=0
  for base in "${mirror_base}" "${origin_base}"; do
    rm -f -- "${archive}"
    log "fetching ${asset} from ${base%%/download*}"
    if ! fetch "${base}/${asset}" "${archive}"; then
      log "download failed, trying the next source"
      continue
    fi
    actual_sha256="$(sha256_of "${archive}")"
    if [[ "${actual_sha256}" != "${expected_sha256}" ]]; then
      log "SHA-256 mismatch from ${base%%/download*}, trying the next source"
      continue
    fi
    downloaded=1
    break
  done
  if [[ "${downloaded}" != '1' ]]; then
    echo "could not obtain a verified ${asset} from any source" >&2
    exit 1
  fi

  # Refuse archives whose members escape the expected top-level directory.
  while IFS= read -r member; do
    case "${member}" in
      /*|*'/../'*|'../'*|*'/..')
        echo "unsafe archive member: ${member}" >&2
        exit 1
        ;;
      "nim-${nim_version}"|"nim-${nim_version}/"*) ;;
      *)
        echo "unexpected archive member: ${member}" >&2
        exit 1
        ;;
    esac
  done < <(tar -tf "${archive}")

  mkdir -p -- "${staging}/unpacked"
  tar -xf "${archive}" -C "${staging}/unpacked"
  unpacked="${staging}/unpacked/nim-${nim_version}"
  [[ -x "${unpacked}/bin/nim" ]] || {
    echo "Nim executable missing from the archive" >&2
    exit 1
  }
  [[ "$(reported_version "${unpacked}/bin/nim")" == "${nim_version}" ]] || {
    echo "unpacked compiler does not report Nim ${nim_version}" >&2
    exit 1
  }
  printf '%s\n' "${expected_sha256}" >"${unpacked}/${marker_name}"
  rm -rf -- "${install_dir}"
  mv -- "${unpacked}" "${install_dir}"
  log "installed Nim ${nim_version} (${platform}) from the pinned archive"
fi

printf '%s\n' "${install_dir}/bin" >>"${GITHUB_PATH}"
