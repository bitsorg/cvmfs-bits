# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: Apache-2.0
#
# cvmfs-prepub as a container, the alternative to install.sh on a physical node.
# Build from the repository root:
#   docker build -f containers/cvmfs-prepub/Dockerfile -t cvmfs-prepub .
#
# Paths match install.sh, so INSTALL.md's operations section describes both ways
# of running the service. x86_64 only, like the cvmfs-tools image it takes the
# CernVM-FS packages from.

ARG BASE_IMAGE=almalinux:10
ARG CVMFS_TOOLS_IMAGE=gitlab-registry.cern.ch/bits/services/cvmfs-tools:571216fd493f15af9d1d0d8e2ede575cda22807e

FROM golang:1.24 AS build
WORKDIR /src
# Named rather than "COPY . .": a .dockerignore beside a Dockerfile is not read,
# only one at the context root, so the context is narrowed here instead.
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
COPY pkg/ pkg/
# Pure Go: the sqlite driver is modernc, so a static binary needs no cgo and
# runs on any base. VERSION is what the Makefile stamps; "dev" without one.
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -ldflags "-X main.version=${VERSION}" \
      -o /out/cvmfs-prepub ./cmd/prepub

# The patched CernVM-FS server packages, built from the fork. Taken as packages
# rather than binaries so dnf resolves what they need.
FROM ${CVMFS_TOOLS_IMAGE} AS tools

FROM ${BASE_IMAGE}
COPY --from=tools /packages /packages
# cvmfs-server ships cvmfs_server, cvmfs_swissknife and cvmfs_publish and needs
# only cvmfs-libs. No FUSE client: mountless gateway ingest never mounts.
RUN dnf -y install /packages/cvmfs/*/cvmfs-libs-*.rpm /packages/cvmfs/*/cvmfs-server-*.rpm \
 && dnf clean all \
 && rm -rf /packages
# cvmfs-server's %post already runs `cvmfs_server fix-permissions`, which is
# ensure_swissknife_suid and sets cap_dac_read_search+p on all four binaries.
# Checked, not repeated: doing two of the four by hand would leave the _debug
# pair behind. It stays inert unless the service adds DAC_READ_SEARCH to the
# bounding set, which matches install.sh, whose unit sets NoNewPrivileges=true.
RUN getcap /usr/bin/cvmfs_swissknife | grep -q cap_dac_read_search \
 && getcap /usr/bin/cvmfs_publish | grep -q cap_dac_read_search

# install.sh's account and layout, including the modes: 0750 config, 0700 spool
# and 0750 CAS are how it keeps credentials off world-read. The ids are build
# args so they can be pinned to the host's when its directories are mounted.
ARG PREPUB_USER=cvmfs-prepub
ARG PREPUB_UID=
ARG PREPUB_GID=
RUN groupadd -r ${PREPUB_GID:+-g ${PREPUB_GID}} "${PREPUB_USER}" \
 && useradd -r -s /sbin/nologin -g "${PREPUB_USER}" \
            ${PREPUB_UID:+-u ${PREPUB_UID}} \
            -d /var/spool/cvmfs-prepub "${PREPUB_USER}" \
 && mkdir -p /etc/cvmfs-prepub/tls /var/spool/cvmfs-prepub/tmp /srv/cvmfs/cas \
             /var/spool/cvmfs /etc/cvmfs/repositories.d /etc/cvmfs/keys \
 && chown root:"${PREPUB_USER}" /etc/cvmfs-prepub /etc/cvmfs-prepub/tls \
 && chmod 0750 /etc/cvmfs-prepub /etc/cvmfs-prepub/tls \
 && chown -R "${PREPUB_USER}":"${PREPUB_USER}" \
            /var/spool/cvmfs-prepub /srv/cvmfs/cas /var/spool/cvmfs \
 && chmod 0700 /var/spool/cvmfs-prepub /var/spool/cvmfs-prepub/tmp \
 && chmod 0750 /srv/cvmfs/cas

COPY --from=build /out/cvmfs-prepub /usr/local/bin/cvmfs-prepub
# 0755, not chmod +x: +x keeps whatever read bits the context carried, and a
# shell script has to be readable by the interpreter that runs it.
COPY containers/cvmfs-prepub/entrypoint.sh /usr/local/bin/prepub-entrypoint.sh
RUN chmod 0755 /usr/local/bin/prepub-entrypoint.sh

USER ${PREPUB_USER}
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/prepub-entrypoint.sh"]
CMD ["/usr/local/bin/cvmfs-prepub", "--config", "/etc/cvmfs-prepub/config.yaml"]
