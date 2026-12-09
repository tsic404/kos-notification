package backend

import (
	"fmt"
	"log/slog"

	"github.com/tsic404/kos-notification/pkg/notification"

	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
)

// Build wires the private endpoint, the credential client, the native reader
// and the delivery controller the controller command serves (KOSD-C-106,
// KOSD-C-113). It lives beside the pieces it wires so a unit test can hold the
// assembly to the same identity and URL rules as the endpoint itself.
func Build(cfg ServerConfig, controlPlaneURL, controlPlaneCA, kubeconfig string, logger *slog.Logger) (*Server, error) {
	controlPlaneTLS, err := ControlPlaneTLSConfig(cfg.TLSCert, cfg.TLSKey, controlPlaneCA)
	if err != nil {
		return nil, err
	}
	credentialClient, err := NewCredentialUseClient(controlPlaneURL, controlPlaneTLS)
	if err != nil {
		return nil, err
	}
	credentials, err := NewChannelCredentials(credentialClient)
	if err != nil {
		return nil, err
	}
	reader, err := NativeReader(kubeconfig)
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
		Sender:        WebhookSender{},
		Log:           logger,
	}
	return NewServer(cfg, controller, logger)
}

// NativeReader builds the backend's own dynamic client and the source-state
// resolver (KOSD-C-107).
func NativeReader(kubeconfig string) (*DynamicReader, error) {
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
	return NewDynamicReader(client, mapper)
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
