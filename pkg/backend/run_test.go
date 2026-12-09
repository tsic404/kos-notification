package backend

// Cover the control-plane client identity construction with real certificate
// fixtures (KOSD-C-113). The private endpoint's own run/stop cycle needs a
// listening socket and lives in the integration suite.

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"testing"
)

// TestControlPlaneTLSConfig__presents_the_input_identity_and_trusts_the_named_ca
// verifies the backend client presents the certificate it was given and trusts
// the named CA and nothing else (KOSD-C-113).
func TestControlPlaneTLSConfig__presents_the_input_identity_and_trusts_the_named_ca(t *testing.T) {
	authority := newTestAuthority(t)
	certPEM, keyPEM, certificate := authority.issue(t, "backend", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	dir := t.TempDir()
	config, err := ControlPlaneTLSConfig(
		writeFile(t, dir, "tls.crt", certPEM),
		writeFile(t, dir, "tls.key", keyPEM),
		writeFile(t, dir, "ca.crt", authority.pem),
	)
	if err != nil {
		t.Fatalf("ControlPlaneTLSConfig = %v", err)
	}
	if config.MinVersion != tls.VersionTLS12 {
		t.Errorf("the client admits TLS versions below 1.2: %x", config.MinVersion)
	}
	if len(config.Certificates) != 1 {
		t.Fatalf("the client presents %d certificates, want one", len(config.Certificates))
	}
	if got := config.Certificates[0].Certificate; len(got) == 0 ||
		!bytes.Equal(got[0], certificate.Certificate[0]) {
		t.Fatalf("the client presents a certificate other than the input identity")
	}
	if config.RootCAs == nil {
		t.Fatal("the client trusts no control-plane CA")
	}
	if !config.RootCAs.Equal(authority.pool(t)) {
		t.Errorf("the client trusts a pool other than the named CA")
	}
	other := newTestAuthority(t)
	if config.RootCAs.Equal(other.pool(t)) {
		t.Errorf("the client trusts an unrelated CA")
	}
}
