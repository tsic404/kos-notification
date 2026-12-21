.PHONY: check build vet test cover acceptance pack image

# Local image reference; CI does not build or push the image. Publish the image
# under a registry reference and pass the resulting manifest digest to
# kos-notification-pack's --controller-image flag.
DOCKER ?= docker
CONTROLLER_IMAGE ?= kos-notification-controller:dev

# The minimum statement coverage the product source must hold. Go's cover tool
# counts statements, not physical lines; the rate is compared exactly before any
# rounding, and the metric difference is stated in README.md.
COVERAGE_THRESHOLD := 80

# Unit tests: every own production package, including the two commands. The
# integration suite under tests/ needs sockets, TLS or cross-component wiring
# and does not count toward the unit rate.
UNIT_PACKAGES := ./pkg/... ./cmd/...

check: build vet cover

build:
	go build ./...

vet:
	go vet ./...

test:
	go test $(UNIT_PACKAGES) -count=1 -v

# cover runs the unit suite and holds it to the exact statement rate over every
# own production file: pkg/ and cmd/, with zero-hit files counted. The
# internal/harness fixture (test-only) and tests/ (the integration suite) are
# outside the product source.
cover:
	go test $(UNIT_PACKAGES) -count=1 -v -coverprofile=cover.out
	@echo "coverage scope: all non-test statements in $(UNIT_PACKAGES); zero-hit files counted; internal/harness fixture and tests/ excluded"
	@awk -v threshold=$(COVERAGE_THRESHOLD) 'NR > 1 { statements += $$2; if ($$3 > 0) covered += $$2 } END { if (statements == 0) { print "coverage gate failed: no statements measured"; exit 1 } printf "product coverage: %d/%d statements = %.2f%% (threshold %s%%)\n", covered, statements, 100 * covered / statements, threshold; if (covered * 100 < threshold * statements) { print "coverage gate failed"; exit 1 } }' cover.out

acceptance:
	go test ./tests/... -count=1 -v

pack:
	go run ./cmd/kos-notification-pack

image:
	$(DOCKER) build -t $(CONTROLLER_IMAGE) .
