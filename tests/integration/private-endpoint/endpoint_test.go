// Exercise the private endpoint's run/stop cycle over a real socket and a real
// mTLS handshake (KOSD-C-111). The unit suite keeps the handler and identity
// construction; this suite is where the listener and transport live.
package privateendpoint

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/backend"
	"github.com/tsic404/kos-notification/pkg/notification"
)

// roundRunner counts the delivery rounds the endpoint ran.
type roundRunner struct {
	calls atomic.Int32
}

// Sync records one round.
func (r *roundRunner) Sync(context.Context) (notification.Report, error) {
	r.calls.Add(1)
	return notification.Report{Attempts: 1, Delivered: 1}, nil
}

// TestEndpoint__serves_authenticated_rounds_until_canceled verifies the
// endpoint refuses an unauthenticated peer, serves the authenticated control
// plane, and stops cleanly on cancellation (KOSD-C-111).
func TestEndpoint__serves_authenticated_rounds_until_canceled(t *testing.T) {
	authority := newTestAuthority(t)
	serverFiles := authority.files(t, "backend", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	_, _, clientCertificate := authority.issue(t, "control-plane", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	roots := authority.pool(t)

	address := freeAddress(t)
	rounds := &roundRunner{}
	server, err := backend.NewServer(backend.ServerConfig{
		Address:  address,
		TLSCert:  serverFiles.certFile,
		TLSKey:   serverFiles.keyFile,
		ClientCA: serverFiles.caFile,
	}, rounds, nil)
	if err != nil {
		t.Fatalf("NewServer = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()
	waitReady(t, server)

	authenticated := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{clientCertificate},
		RootCAs:      roots,
	}}}
	base := "https://" + address

	// A peer without the control plane's client identity fails the handshake.
	unauthenticated := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
	}}}
	if response, err := unauthenticated.Get(base + "/readyz"); err == nil {
		response.Body.Close()
		t.Error("the endpoint answered a client without a certificate")
	}

	// A peer with a certificate from another CA fails the handshake too.
	untrustedAuthority := newTestAuthority(t)
	_, _, untrustedCertificate := untrustedAuthority.issue(t, "impostor", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	untrusted := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{untrustedCertificate},
		RootCAs:      roots,
	}}}
	if response, err := untrusted.Get(base + "/readyz"); err == nil {
		response.Body.Close()
		t.Error("the endpoint answered a client signed by an untrusted CA")
	}

	// The authenticated control plane reads readiness and runs one round.
	response, err := authenticated.Get(base + "/readyz")
	if err != nil {
		t.Fatalf("read readiness: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("readiness answered %s, want 204", response.Status)
	}

	body, err := json.Marshal(backend.ReconcileRequest{
		Group: notification.APIGroup, Resource: notification.ResourceChannel,
		Namespace: "apps", Name: "shop",
	})
	if err != nil {
		t.Fatalf("encode the trigger: %v", err)
	}
	response, err = authenticated.Post(base+"/reconcile", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("run the reconcile round: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("reconcile answered %s, want 204", response.Status)
	}
	if calls := rounds.calls.Load(); calls != 1 {
		t.Fatalf("the endpoint ran %d rounds, want 1", calls)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
	if server.Ready() {
		t.Fatal("the endpoint still reports ready after stopping")
	}
}

// freeAddress reserves and releases one loopback port for the endpoint.
func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve an address: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release the address: %v", err)
	}
	return address
}

// waitReady polls until the endpoint accepts rounds.
func waitReady(t *testing.T, server *backend.Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !server.Ready() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !server.Ready() {
		t.Fatal("the endpoint never became ready")
	}
}
