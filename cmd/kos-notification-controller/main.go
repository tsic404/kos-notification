// Command kos-notification-controller runs the notification delivery
// controller's independent backend (KOSD-C-106, NOTIFY-C-9). It serves the
// control plane's private reconcile trigger over mTLS, requests one delivery's
// credential from the control plane, sends it once, and writes the attempt's
// DeliveryRecord natively with its own identity.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/tsic404/kos-notification/pkg/backend"
	"github.com/tsic404/kos-notification/pkg/notification"

	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	address := flag.String("address", backend.DefaultAddress, "private HTTPS listen address")
	tlsCert := flag.String("tls-cert", "", "TLS certificate for the private endpoint and the control plane client")
	tlsKey := flag.String("tls-key", "", "TLS private key for the private endpoint and the control plane client")
	clientCA := flag.String("client-ca", "", "CA that signs the control plane's client certificate")
	controlPlaneURL := flag.String("control-plane-url", "", "control plane base URL")
	controlPlaneCA := flag.String("control-plane-ca", "", "CA that signs the control plane's server certificate")
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig path; empty uses the in-cluster identity")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	server, err := build(backend.ServerConfig{
		Address:  *address,
		TLSCert:  *tlsCert,
		TLSKey:   *tlsKey,
		ClientCA: *clientCA,
	}, *controlPlaneURL, *controlPlaneCA, *kubeconfig, logger)
	if err != nil {
		logger.Error("notification backend configuration failed", "error", err)
		os.Exit(1)
	}
	if err := server.Run(ctx); err != nil {
		logger.Error("notification backend stopped with an error", "error", err)
		os.Exit(1)
	}
}

// build wires the private endpoint, the credential client, the native reader,
// and the delivery controller.
func build(cfg backend.ServerConfig, controlPlaneURL, controlPlaneCA, kubeconfig string, logger *slog.Logger) (*backend.Server, error) {
	controlPlaneTLS, err := backend.ControlPlaneTLSConfig(cfg.TLSCert, cfg.TLSKey, controlPlaneCA)
	if err != nil {
		return nil, err
	}
	credentialClient, err := backend.NewCredentialUseClient(controlPlaneURL, controlPlaneTLS)
	if err != nil {
		return nil, err
	}
	credentials, err := backend.NewChannelCredentials(credentialClient)
	if err != nil {
		return nil, err
	}
	reader, err := nativeReader(kubeconfig)
	if err != nil {
		return nil, err
	}
	controller := &notification.Controller{
		Subscriptions: reader,
		Channels:      reader,
		Events:        reader,
		States:        reader,
		Secrets:       credentials,
		Records:       reader,
		Sender:        backend.WebhookSender{},
		Log:           logger,
	}
	return backend.NewServer(cfg, controller, logger)
}

// nativeReader builds the backend's own dynamic client and the source-state
// resolver.
func nativeReader(kubeconfig string) (*backend.DynamicReader, error) {
	config, err := clusterConfig(kubeconfig)
	if err != nil {
		return nil, err
	}
	config.UserAgent = notification.Identifier + "/" + notification.ControllerDelivery
	client, err := dynamic.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("build the native client: %w", err)
	}
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("build the discovery client: %w", err)
	}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(discoveryClient))
	return backend.NewDynamicReader(client, mapper)
}

// clusterConfig reads the in-cluster identity unless a kubeconfig is named.
func clusterConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("read kubeconfig %s: %w", kubeconfig, err)
		}
		return config, nil
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("read the in-cluster identity: %w", err)
	}
	return config, nil
}
