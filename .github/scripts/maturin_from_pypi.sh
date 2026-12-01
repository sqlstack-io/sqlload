#!/usr/bin/env bash
# Builds with maturin installed from PyPI, for when PyO3/maturin-action can't download maturin from
# GitHub releases. MATURIN_VERSION is the version the action is pinned to. A Linux wheel builds in
# the manylinux image the action builds in (MANYLINUX), after the action's before script
# (LINUX_BEFORE_SCRIPT), so it carries the same platform tag and bundles the same unixODBC; macOS and
# Windows wheels and sdists build on the host. Runs in the package's directory.
# Usage: maturin_from_pypi.sh build|sdist [maturin arguments...]; a build reads TARGET (x86_64 or aarch64).
set -euo pipefail

: "${MATURIN_VERSION:?MATURIN_VERSION names the maturin version to install}"
command=$1
shift
echo "::warning::maturin-action failed; building with maturin ${MATURIN_VERSION} from PyPI"

if [[ "${RUNNER_OS}" == Linux && "${command}" == build ]]; then
	# The action's container pipes this download into tar without curl -f, so its log never shows
	# what came back. Fetch it once more and log the status, and the body when it is short.
	asset="https://github.com/PyO3/maturin/releases/download/v${MATURIN_VERSION}/maturin-${TARGET}-unknown-linux-musl.tar.gz"
	probe="$(mktemp)"
	# Only the host is logged: the final URL is a signed download link.
	curl -sSL -o "${probe}" -w 'maturin asset: HTTP %{http_code}, %{size_download} bytes from %{url_effective}\n' "${asset}" \
		| sed -E 's#(from https://[^/]+)/.*#\1#' || true
	if (( $(wc -c < "${probe}") < 4096 )); then head -c 2000 "${probe}"; echo; fi
	rm -f "${probe}"
	# Rust stable, as the action installs it, and the wheel's environment as the action passes it.
	exec docker run --rm -v "${GITHUB_WORKSPACE}:${GITHUB_WORKSPACE}" -w "${PWD}" \
		-e GITHUB_WORKSPACE -e CFLAGS -e LDFLAGS -e CARGO_INCREMENTAL -e CARGO_TERM_COLOR \
		-e MATURIN_VERSION -e LINUX_BEFORE_SCRIPT \
		"quay.io/pypa/manylinux_${MANYLINUX}_${TARGET}:latest" bash -euo pipefail -c '
			curl --proto "=https" --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
			export PATH="${HOME}/.cargo/bin:/opt/python/cp312-cp312/bin:${PATH}"
			bash -euo pipefail -c "${LINUX_BEFORE_SCRIPT:-}"
			python3.12 -m pip install --disable-pip-version-check "maturin==${MATURIN_VERSION}"
			exec maturin "$@"' maturin build --manylinux "${MANYLINUX}" --target "${TARGET}-unknown-linux-gnu" "$@"
fi

python=python
command -v python > /dev/null || python=python3
"${python}" -m venv "${RUNNER_TEMP}/maturin-pypi"
venv_python="${RUNNER_TEMP}/maturin-pypi/bin/python"
[[ -x "${venv_python}" ]] || venv_python="${RUNNER_TEMP}/maturin-pypi/Scripts/python.exe"
"${venv_python}" -m pip install --disable-pip-version-check "maturin==${MATURIN_VERSION}"

if [[ "${command}" == sdist ]]; then
	exec "${venv_python}" -m maturin sdist "$@"
fi
case "${RUNNER_OS}-${TARGET}" in
	macOS-x86_64) triple=x86_64-apple-darwin ;;
	macOS-aarch64) triple=aarch64-apple-darwin ;;
	Windows-x86_64) triple=x86_64-pc-windows-msvc ;;
	*) echo "no host fallback for ${RUNNER_OS} ${TARGET}" >&2; exit 1 ;;
esac
rustup target add "${triple}"
exec "${venv_python}" -m maturin build --target "${triple}" "$@"
