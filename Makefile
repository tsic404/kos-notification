.PHONY: check build vet test acceptance pack

check: build vet test

build:
	go build ./...

vet:
	go vet ./...

test:
	go test ./...

acceptance:
	go test ./tests/... -count=1 -v

pack:
	go run ./cmd/kos-notification-pack
