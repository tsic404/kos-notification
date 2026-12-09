// Command kos-notification-controller runs the notification delivery
// controller's independent backend (KOSD-C-106, NOTIFY-C-9). It serves the
// control plane's private reconcile trigger over mTLS, requests one delivery's
// credential from the control plane, sends it once, and writes the attempt's
// DeliveryRecord natively with its own identity.
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/tsic404/kos-notification/pkg/backend"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(run(ctx, os.Args[1:], os.Stderr, logger))
}

// run parses the serving flags and runs the assembled backend. It returns the
// process exit code: 0 for success or a requested help, 2 for an unusable
// invocation (as the flag package does), and 1 for a configuration or serving
// failure.
func run(ctx context.Context, args []string, output io.Writer, logger *slog.Logger) int {
	return runWith(ctx, args, output, logger, func(ctx context.Context, server *backend.Server) error {
		return server.Run(ctx)
	})
}

// runWith takes the serve step so a test can observe whether the start branch
// is reached without opening a listener.
func runWith(ctx context.Context, args []string, output io.Writer, logger *slog.Logger,
	serve func(context.Context, *backend.Server) error) int {
	flags := flag.NewFlagSet("kos-notification-controller", flag.ContinueOnError)
	flags.SetOutput(output)
	address := flags.String("address", backend.DefaultAddress, "private HTTPS listen address")
	tlsCert := flags.String("tls-cert", "", "TLS certificate for the private endpoint and the control plane client")
	tlsKey := flags.String("tls-key", "", "TLS private key for the private endpoint and the control plane client")
	clientCA := flags.String("client-ca", "", "CA that signs the control plane's client certificate")
	controlPlaneURL := flags.String("control-plane-url", "", "control plane base URL")
	controlPlaneCA := flags.String("control-plane-ca", "", "CA that signs the control plane's server certificate")
	kubeconfig := flags.String("kubeconfig", "", "kubeconfig path; empty uses the in-cluster identity")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	server, err := backend.Build(backend.ServerConfig{
		Address:  *address,
		TLSCert:  *tlsCert,
		TLSKey:   *tlsKey,
		ClientCA: *clientCA,
	}, *controlPlaneURL, *controlPlaneCA, *kubeconfig, logger)
	if err != nil {
		logger.Error("notification backend configuration failed", "error", err)
		return 1
	}
	if err := serve(ctx, server); err != nil {
		logger.Error("notification backend stopped with an error", "error", err)
		return 1
	}
	return 0
}
