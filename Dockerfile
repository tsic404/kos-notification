# The notification controller's image (KOSD-C-106). An installation runs the
# digest-pinned image this repository publishes, so the build only adds the
# controller binary to a minimal runtime layer.
FROM golang:1.27-alpine AS build

WORKDIR /src
ENV CGO_ENABLED=0
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/kos-notification-controller ./cmd/kos-notification-controller

FROM alpine:3.22

RUN adduser -D -u 65532 -h /home/kos kos
COPY --from=build /out/kos-notification-controller /usr/local/bin/kos-notification-controller

# The private endpoint and control-plane flags carry every credential and path,
# so the process keeps its own identity and never needs a writable filesystem.
USER 65532:65532
EXPOSE 8443
ENTRYPOINT ["/usr/local/bin/kos-notification-controller"]
