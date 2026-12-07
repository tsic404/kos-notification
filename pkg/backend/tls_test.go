package backend

import (
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestPrivateEndpointRequiresTrustedClientCertificate verifies the private
// endpoint's mTLS boundary (KOSD-C-109): a peer with no client certificate or
// one signed by another CA is rejected during the handshake, and the control
// plane's trusted certificate reaches the handler.
func TestPrivateEndpointRequiresTrustedClientCertificate(t *testing.T) {
	authority := newTestAuthority(t)
	serverFiles := authority.files(t, "notification-backend", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth})
	server, err := NewServer(ServerConfig{
		TLSCert:  serverFiles.certFile,
		TLSKey:   serverFiles.keyFile,
		ClientCA: serverFiles.caFile,
	}, &roundRecorder{}, nil)
	if err != nil {
		t.Fatalf("build the private endpoint: %v", err)
	}
	server.ready.Store(true)

	started := httptest.NewUnstartedServer(server.Handler())
	started.Config.ErrorLog = log.New(io.Discard, "", 0)
	started.TLS = server.tlsConfig
	started.StartTLS()
	defer started.Close()

	roots := authority.pool(t)
	_, _, trustedCertificate := authority.issue(t, "control-plane", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	untrustedAuthority := newTestAuthority(t)
	_, _, untrustedCertificate := untrustedAuthority.issue(t, "impostor", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	cases := []struct {
		name       string
		clientCert *tls.Certificate
		wantStatus int
		wantTLSErr bool
	}{
		{name: "trusted control plane certificate", clientCert: &trustedCertificate, wantStatus: http.StatusNoContent},
		{name: "no client certificate", wantTLSErr: true},
		{name: "untrusted client certificate", clientCert: &untrustedCertificate, wantTLSErr: true},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			configuration := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
			if test.clientCert != nil {
				configuration.Certificates = []tls.Certificate{*test.clientCert}
			}
			client := &http.Client{Transport: &http.Transport{TLSClientConfig: configuration}}
			response, err := client.Get(started.URL + "/readyz")
			if test.wantTLSErr {
				if err == nil {
					response.Body.Close()
					t.Fatalf("the peer without a trusted client certificate reached the endpoint with %d", response.StatusCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("the trusted client reached the endpoint: %v", err)
			}
			defer response.Body.Close()
			if response.StatusCode != test.wantStatus {
				t.Fatalf("readyz answered %d, want %d", response.StatusCode, test.wantStatus)
			}
		})
	}
}
