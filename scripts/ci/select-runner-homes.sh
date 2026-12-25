#!/usr/bin/env bash
# Point a self-hosted job at rustup and pip directories beside its workspace.
# Hosted runners already have a private image toolchain, so they keep the default.
# This script never changes HOME.
set -euo pipefail

if [[ "${RUNNER_ENVIRONMENT:-}" != "self-hosted" ]]; then
  exit 0
fi
if [[ -z "${GITHUB_WORKSPACE:-}" || -z "${GITHUB_ENV:-}" ]]; then
  echo "select-runner-homes: GITHUB_WORKSPACE and GITHUB_ENV are required on a self-hosted runner" >&2
  exit 1
fi

parent=$(dirname "${GITHUB_WORKSPACE}")
rustup_home="${parent}/.alopex-rustup-home"
pip_cache="${parent}/.alopex-pip-cache"
mkdir -p "${rustup_home}" "${pip_cache}"
{
  printf 'RUSTUP_HOME=%s\n' "${rustup_home}"
  printf 'PIP_CACHE_DIR=%s\n' "${pip_cache}"
} >> "${GITHUB_ENV}"
