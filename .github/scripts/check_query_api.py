"""Fail when a change breaks the stable `sqlload::query` API, compared with the merge base.

cargo-semver-checks has no module filter, so this runs it on the whole `sqlload` crate as a minor
release (every SQLLoad release before 1.0 is one) and fails only on findings that name an item under
`sqlload::query`. The rest of the crate is not stable; its findings are printed for information.
A run that fails without findings, such as a build error, fails this check too.

Usage: python3 .github/scripts/check_query_api.py <baseline git revision>
"""

from __future__ import annotations

import re
import subprocess
import sys

STABLE_PREFIX = "sqlload::query"
FINDING = re.compile(r"^--- failure (?P<lint>[a-z_0-9]+):")


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    baseline = sys.argv[1]
    command = [
        "cargo",
        "semver-checks",
        "check-release",
        "--package",
        "sqlload",
        "--baseline-rev",
        baseline,
        "--release-type",
        "minor",
        "--default-features",
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    output = result.stdout + result.stderr
    print(output)
    if result.returncode == 0:
        return 0
    findings = stable_findings(output)
    if findings:
        print(f"The stable {STABLE_PREFIX} API breaks without a major release:", file=sys.stderr)
        for finding in findings:
            print(f"  {finding}", file=sys.stderr)
        return 1
    if not any(FINDING.match(line) for line in output.splitlines()):
        print("cargo-semver-checks failed without reporting a finding", file=sys.stderr)
        return result.returncode or 1
    print(f"Only items outside {STABLE_PREFIX} changed; they are not covered by the stability promise.")
    return 0


def stable_findings(output: str) -> list[str]:
    """Each finding line naming an item under the stable module, with its lint."""
    findings: list[str] = []
    lint = ""
    for line in output.splitlines():
        match = FINDING.match(line)
        if match:
            lint = match.group("lint")
            continue
        if lint and re.search(rf"\b{re.escape(STABLE_PREFIX)}(::|\b)", line):
            findings.append(f"{lint}: {line.strip()}")
    return findings


if __name__ == "__main__":
    sys.exit(main())
