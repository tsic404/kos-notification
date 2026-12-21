# The delivery controller image. The package declaration carries the published
# digest; the same image is run by the installation (KOSD-C-106, NOTIFY-C-9).
FROM golang:1.27-alpine AS build

WORKDIR /src
ENV CGO_ENABLED=0
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags="-s -w" -o /out/kos-notification-controller ./cmd/kos-notification-controller

FROM alpine:3.22

# Public HTTPS destinations need the system trust roots at send time
# (NOTIFY-C-11, NOTIFY-ADR-001).
RUN apk add --no-cache ca-certificates \
    && adduser -D -u 65532 -h /var/lib/kos-notification kos \
    && mkdir -p /var/lib/kos-notification \
    && chown -R 65532:65532 /var/lib/kos-notification
COPY --from=build /out/kos-notification-controller /usr/local/bin/kos-notification-controller

USER 65532:65532
ENTRYPOINT ["/usr/local/bin/kos-notification-controller"]
