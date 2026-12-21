// The backend's outbound mTLS identity: it presents a client certificate to
// the control plane's credential endpoint and validates the answer. This is an
// integration case because it needs a real TLS handshake; it does not count
// toward the unit rate.
package privateendpoint

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/backend"
)

// TestControlPlaneClient__presents_the_backend_identity_over_mtls verifies the
// credential client authenticates with the backend's own certificate and the
// control plane can read that verified identity (KOSD-C-112, KOSD-C-113).
func TestControlPlaneClient__presents_the_backend_identity_over_mtls(t *testing.T) {
	authority := newTestAuthority(t)
	_, _, serverCertificate := authority.issue(t, "control-plane", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	_, _, clientCertificate := authority.issue(t, "production-backend", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	var received backend.CredentialUseRequest
	var peer string
	started := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != backend.CredentialUsePath {
			t.Errorf("credential request path is %q, want %q", r.URL.Path, backend.CredentialUsePath)
		}
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			t.Errorf("the control plane saw no client certificate")
		} else {
			peer = r.TLS.PeerCertificates[0].Subject.CommonName
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Errorf("decode the credential request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		answer := map[string]any{
			"attemptID":     received.AttemptID,
			"channelUID":    received.ChannelUID,
			"configVersion": received.ConfigVersion,
			"destination":   received.Destination,
			"expiresAt":     time.Now().Add(time.Minute).UTC().Format(time.RFC3339),
			"credential":    map[string]any{"bearerToken": "token-1"},
		}
		if err := json.NewEncoder(w).Encode(answer); err != nil {
			t.Errorf("encode the credential answer: %v", err)
		}
	}))
	started.Config.ErrorLog = log.New(io.Discard, "", 0)
	started.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCertificate},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    authority.pool(t),
	}
	started.StartTLS()
	defer started.Close()

	client, err := backend.NewCredentialUseClient(started.URL, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{clientCertificate},
		RootCAs:      authority.pool(t),
	})
	if err != nil {
		t.Fatalf("build the credential client: %v", err)
	}
	request := backend.CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42.0",
		Destination: "https://hooks.example.test/notify",
	}
	result, err := client.Use(context.Background(), request)
	if err != nil {
		t.Fatalf("request the credential over mTLS: %v", err)
	}
	if peer != "production-backend" {
		t.Errorf("the control plane verified the client identity %q, want production-backend", peer)
	}
	if received != request {
		t.Errorf("the control plane received %+v, want %+v", received, request)
	}
	if result.AttemptID != request.AttemptID || result.ChannelUID != request.ChannelUID ||
		result.ConfigVersion != request.ConfigVersion || result.Destination != request.Destination {
		t.Errorf("the credential result does not echo the request: %+v", result)
	}
	var credential struct {
		BearerToken string `json:"bearerToken"`
	}
	if err := json.Unmarshal(result.Credential, &credential); err != nil || credential.BearerToken != "token-1" {
		t.Errorf("the credential object reads %s", result.Credential)
	}
}
