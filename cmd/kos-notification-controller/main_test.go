package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeTestIdentity writes one self-signed CA certificate and its key, and
// returns the paths. The same certificate serves as the CA bundle, so a test
// can get past TLS loading to the check it wants to exercise.
func writeTestIdentity(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate the test key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "controller-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create the test certificate: %v", err)
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("encode the test key: %v", err)
	}
	dir := t.TempDir()
	certFile = filepath.Join(dir, "tls.crt")
	keyFile = filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write the certificate: %v", err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedKey}), 0o600); err != nil {
		t.Fatalf("write the key: %v", err)
	}
	return certFile, keyFile
}

// bufferLogger returns a logger writing to logs.
func bufferLogger(logs *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(logs, nil))
}

// TestRun__exits_zero_for_requested_help verifies -h keeps the baseline
// behaviour: usage is printed and the exit code is 0.
func TestRun__exits_zero_for_requested_help(t *testing.T) {
	var output bytes.Buffer
	if code := run(context.Background(), []string{"-h"}, &output, bufferLogger(&output)); code != 0 {
		t.Fatalf("run -h exited %d, want 0", code)
	}
	if !strings.Contains(output.String(), "Usage") {
		t.Errorf("run -h printed no usage: %q", output.String())
	}
}

// TestRun__exits_two_for_an_unknown_flag verifies an unusable invocation keeps
// the flag package's exit code 2.
func TestRun__exits_two_for_an_unknown_flag(t *testing.T) {
	var output bytes.Buffer
	if code := run(context.Background(), []string{"-unknown"}, &output, bufferLogger(&output)); code != 2 {
		t.Fatalf("run exited %d, want 2", code)
	}
	if !strings.Contains(output.String(), "flag provided but not defined") {
		t.Errorf("output does not report the unknown flag: %q", output.String())
	}
}

// TestRun__exits_one_for_missing_configuration verifies missing identity or
// control plane material is a runtime failure (exit 1), not a usage error
// (KOSD-C-113).
func TestRun__exits_one_for_missing_configuration(t *testing.T) {
	var output bytes.Buffer
	if code := run(context.Background(), nil, &output, bufferLogger(&output)); code != 1 {
		t.Fatalf("run exited %d, want 1", code)
	}
	if !strings.Contains(output.String(), "configuration failed") {
		t.Errorf("output does not report a configuration failure: %q", output.String())
	}
}

// TestRun__exits_one_for_a_control_plane_url_failure_with_valid_tls proves the
// failure comes from the URL check: with a loadable identity and CA the backend
// reaches the credential client and refuses the plaintext URL (KOSD-C-113).
func TestRun__exits_one_for_a_control_plane_url_failure_with_valid_tls(t *testing.T) {
	certFile, keyFile := writeTestIdentity(t)
	var output bytes.Buffer
	code := run(context.Background(), []string{
		"-tls-cert", certFile,
		"-tls-key", keyFile,
		"-client-ca", certFile,
		"-control-plane-ca", certFile,
		"-control-plane-url", "http://control-plane.example.test",
	}, &output, bufferLogger(&output))
	if code != 1 {
		t.Fatalf("run exited %d, want 1", code)
	}
	if !strings.Contains(output.String(), "must be an https URL") {
		t.Fatalf("output does not report the URL refusal: %q", output.String())
	}
}

// TestRun__reaches_the_identity_check_when_the_url_is_https proves the URL case
// is discriminating: with the same valid identity an https URL passes the URL
// check and fails later at the cluster identity, not at the URL.
func TestRun__reaches_the_identity_check_when_the_url_is_https(t *testing.T) {
	certFile, keyFile := writeTestIdentity(t)
	var output bytes.Buffer
	code := run(context.Background(), []string{
		"-tls-cert", certFile,
		"-tls-key", keyFile,
		"-client-ca", certFile,
		"-control-plane-ca", certFile,
		"-control-plane-url", "https://control-plane.example.test",
	}, &output, bufferLogger(&output))
	if code != 1 {
		t.Fatalf("run exited %d, want 1", code)
	}
	if strings.Contains(output.String(), "must be an https URL") {
		t.Fatalf("the https URL was refused by the URL check: %q", output.String())
	}
	if !strings.Contains(output.String(), "in-cluster identity") {
		t.Fatalf("the run did not reach the identity check: %q", output.String())
	}
}
