.PHONY: build test lint clean run-sim container container-smoke

# Version stamped into the binary (cvmfs-prepub --version); empty outside git,
# where the binary falls back to the go tool's VCS stamp or "dev".
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null)
LDFLAGS := -X main.version=$(VERSION)

build:
	@echo "Building cvmfs-prepub..."
	@mkdir -p bin
	go build -v -ldflags "$(LDFLAGS)" -o bin/cvmfs-prepub  ./cmd/prepub
	@echo "Building bits-messenger..."
	go build -v -ldflags "$(LDFLAGS)" -o bin/bits-messenger ./cmd/bits-messenger

# x86_64 only: the CernVM-FS packages it installs are built for the architecture
# that built them, and the cvmfs-tools tag does not record one.
CVMFS_TOOLS_IMAGE ?= gitlab-registry.cern.ch/bits/services/cvmfs-tools:571216fd493f15af9d1d0d8e2ede575cda22807e

# PREPUB_UID/PREPUB_GID: pin them to the host's cvmfs-prepub account when the
# container mounts directories install.sh created, or its 0750/0700 modes keep
# the service out of its own config and spool.
container:
	@echo "Building the cvmfs-prepub image..."
	docker build -f containers/cvmfs-prepub/Dockerfile \
	  --build-arg VERSION="$(VERSION)" \
	  --build-arg CVMFS_TOOLS_IMAGE="$(CVMFS_TOOLS_IMAGE)" \
	  --build-arg PREPUB_UID="$(PREPUB_UID)" \
	  --build-arg PREPUB_GID="$(PREPUB_GID)" \
	  -t cvmfs-prepub:$(or $(VERSION),dev) .

# Checks a built image rather than the source: the account it runs as, the
# CernVM-FS tools it ships, its directory modes and the entrypoint's handling of
# repository names. Needs `make container` first; no gateway required.
container-smoke:
	@echo "Smoke-testing the cvmfs-prepub image..."
	bash test/container-smoke.sh cvmfs-prepub:$(or $(VERSION),dev)

test:
	@echo "Running tests..."
	go test -v -race -cover ./...

lint:
	@echo "Running linters..."
	go fmt ./...
	go vet ./...

clean:
	@echo "Cleaning..."
	rm -rf bin/
	go clean -testcache ./...

run-sim:
	@echo "Running cluster simulator integration test..."
	go test -v -run TestCluster ./testutil/simulate/...

all: clean lint test build
