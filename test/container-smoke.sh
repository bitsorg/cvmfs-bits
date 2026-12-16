#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: Apache-2.0
#
# Smoke-tests a built cvmfs-prepub image: the account it runs as, the CernVM-FS
# tools it ships, its directory modes, and the entrypoint's repository and S3
# handling. No gateway needed. Run: bash test/container-smoke.sh [image]
set -euo pipefail
IMAGE=${1:-cvmfs-prepub:dev}
# The account the image was built with; override when PREPUB_USER was passed.
EXPECT_USER=${PREPUB_USER:-cvmfs-prepub}
W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
fails=0
check() { if eval "$2"; then echo "ok   $1"; else echo "FAIL $1"; fails=$((fails + 1)); fi; }

# inside: a shell in the image. entry: the entrypoint, which execs `true` once its
# setup is done, so its own output is all that is under test.
# Both ignore the exit status: several probes are MEANT to fail, and under
# `set -e` with pipefail a non-zero probe would fail its check even when the
# output is exactly what the check looks for. Checks assert on output.
inside() { docker run --rm --entrypoint /bin/bash "$IMAGE" -c "$1" 2>&1 || true; }
entry() { docker run --rm "$@" --entrypoint /usr/local/bin/prepub-entrypoint.sh "$IMAGE" true 2>&1 || true; }

# ── The account and what install.sh's modes assume of it ──────────────────────
check "runs as ${EXPECT_USER}"      "[ \"\$(inside 'id -un')\" = '${EXPECT_USER}' ]"
check "not root"                    "[ \"\$(inside 'id -u')\" != 0 ]"
check "config dir root:grp 0750"    "[ \"\$(inside 'stat -c %a:%U:%G /etc/cvmfs-prepub')\" = \"750:root:${EXPECT_USER}\" ]"
check "spool 0700, owned"           "[ \"\$(inside 'stat -c %a:%U /var/spool/cvmfs-prepub')\" = \"700:${EXPECT_USER}\" ]"
check "CAS 0750, owned"             "[ \"\$(inside 'stat -c %a:%U /srv/cvmfs/cas')\" = \"750:${EXPECT_USER}\" ]"

# ── What the image must ship, and must not ───────────────────────────────────
check "cvmfs_server present"        "inside 'test -x /usr/bin/cvmfs_server && echo yes' | grep -q yes"
check "swissknife runs"             "inside 'cvmfs_swissknife --help >/dev/null && echo yes' | grep -q yes"
check "swissknife has the cap"      "inside 'getcap /usr/bin/cvmfs_swissknife' | grep -q cap_dac_read_search"
check "cvmfs_publish has the cap"   "inside 'getcap /usr/bin/cvmfs_publish' | grep -q cap_dac_read_search"
check "no FUSE client"              "! inside 'command -v cvmfs2' | grep -q ."
check "prepub reports a version"    "inside '/usr/local/bin/cvmfs-prepub --version' | grep -q '^cvmfs-prepub '"

# ── Entrypoint: the repository spool ─────────────────────────────────────────
check "spool created for REPO_NAME" "entry -e REPO_NAME=r | grep -q 'spool ready: /var/spool/cvmfs/r'"
check "several repositories"        "[ \$(entry -e REPO_NAMES='a,b' | grep -c 'spool ready:') = 2 ]"
# A wildcard must be rejected as a name, never expanded against the filesystem.
check "wildcard refused, not globbed" "entry -e REPO_NAMES='*' | grep -q 'is not a repository name'"
check "separators only = none"      "entry -e REPO_NAMES=',' | grep -q 'no repositories named'"

# ── Entrypoint: the unit's EnvironmentFile equivalent ────────────────────────
printf 'REPO_NAME=fromenv\n' > "$W/env"
check "env file sourced"            "entry -v '$W/env:/etc/cvmfs-prepub/env:ro' | grep -q 'spool ready: /var/spool/cvmfs/fromenv'"

# ── Entrypoint: S3 config provisioned by the deployment ──────────────────────
mkdir -p "$W/s3"; printf 'CVMFS_S3_BUCKET=b\n' > "$W/s3/r.s3.conf"
check "provisioned S3 config used"  "entry -e REPO_NAME=r -e S3_ENABLED=1 \
    -e CVMFS_INGEST_DIRECT_S3_CONFIG=/etc/cvmfs/s3/r.s3.conf \
    -v '$W/s3:/etc/cvmfs/s3:ro' | grep -q 'Using provisioned S3 config'"

echo "---"
[ "$fails" = 0 ] && echo "all checks passed" || echo "$fails check(s) failed"
exit $(( fails > 0 ))
