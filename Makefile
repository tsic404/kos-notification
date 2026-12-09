.PHONY: check build vet test cover pack

check: build vet test

build:
	go build ./...

vet:
	go vet ./...

test:
	go test ./...

# Cover runs the unit tests with coverage and enforces the ≥80% line
# coverage threshold over the production packages. A failure prints the
# measured total and exits non-zero.
COVERAGE_MIN ?= 80
cover:
	go test ./pkg/... -coverprofile=coverage.out -covermode=atomic
	@total=$$(go tool cover -func=coverage.out | tail -1 | awk '{print $$3}' | tr -d '%'); \
	echo "total coverage: $$total%"; \
	awk -v total="$$total" -v min="$(COVERAGE_MIN)" \
		'BEGIN { if (total+0 < min+0) { printf "coverage %.1f%% is below the %.1f%% threshold\n", total, min; exit 1 } }'

pack:
	go run ./cmd/kos-notification-pack
