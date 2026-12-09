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

	"github.com/tsic404/kos-notification/pkg/backend"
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

// serveRecorder records whether the serving branch was reached.
type serveRecorder struct {
	started bool
}

// serve records the start branch and returns without opening a listener.
func (r *serveRecorder) serve(context.Context, *backend.Server) error {
	r.started = true
	return nil
}

// runWithoutServing runs the command with a recorder in place of the serving
// step, so a test can prove the start branch was never reached without opening
// a socket.
func runWithoutServing(t *testing.T, args ...string) (code int, output string, started bool) {
	t.Helper()
	var buffer bytes.Buffer
	recorder := &serveRecorder{}
	code = runWith(context.Background(), args, &buffer, bufferLogger(&buffer), recorder.serve)
	return code, buffer.String(), recorder.started
}

// TestRun__exits_zero_for_requested_help verifies -h keeps the baseline
// behaviour: usage is printed, the exit code is 0, and no serving branch runs.
func TestRun__exits_zero_for_requested_help(t *testing.T) {
	code, output, started := runWithoutServing(t, "-h")
	if code != 0 {
		t.Fatalf("run -h exited %d, want 0", code)
	}
	if !strings.Contains(output, "Usage") {
		t.Errorf("run -h printed no usage: %q", output)
	}
	if started {
		t.Fatal("run -h reached the serving branch")
	}
}

// TestRun__exits_two_for_an_unknown_flag verifies an unusable invocation keeps
// the flag package's exit code 2 and never reaches the serving branch.
func TestRun__exits_two_for_an_unknown_flag(t *testing.T) {
	code, output, started := runWithoutServing(t, "-unknown")
	if code != 2 {
		t.Fatalf("run exited %d, want 2", code)
	}
	if !strings.Contains(output, "flag provided but not defined") {
		t.Errorf("output does not report the unknown flag: %q", output)
	}
	if started {
		t.Fatal("a rejected invocation reached the serving branch")
	}
}

// TestRun__exits_one_for_missing_configuration verifies missing identity or
// control plane material is a runtime failure (exit 1), not a usage error, and
// that it stops before the serving branch (KOSD-C-113).
func TestRun__exits_one_for_missing_configuration(t *testing.T) {
	code, output, started := runWithoutServing(t)
	if code != 1 {
		t.Fatalf("run exited %d, want 1", code)
	}
	if !strings.Contains(output, "configuration failed") {
		t.Errorf("output does not report a configuration failure: %q", output)
	}
	if started {
		t.Fatal("a configuration failure reached the serving branch")
	}
}

// TestRun__exits_one_for_a_control_plane_url_failure_with_valid_tls proves the
// failure comes from the URL check: with a loadable identity and CA the backend
// reaches the credential client and refuses the plaintext URL (KOSD-C-113). An
// explicit missing kubeconfig keeps the cluster identity deterministic; the URL
// check must fire first, so the fixture is never read and the serving branch is
// never reached.
func TestRun__exits_one_for_a_control_plane_url_failure_with_valid_tls(t *testing.T) {
	certFile, keyFile := writeTestIdentity(t)
	kubeconfig := filepath.Join(t.TempDir(), "absent")
	code, output, started := runWithoutServing(t,
		"-tls-cert", certFile,
		"-tls-key", keyFile,
		"-client-ca", certFile,
		"-control-plane-ca", certFile,
		"-control-plane-url", "http://control-plane.example.test",
		"-kubeconfig", kubeconfig,
	)
	if code != 1 {
		t.Fatalf("run exited %d, want 1", code)
	}
	if !strings.Contains(output, "must be an https URL") {
		t.Fatalf("output does not report the URL refusal: %q", output)
	}
	if strings.Contains(output, "read kubeconfig") {
		t.Fatalf("the plaintext URL reached the cluster identity: %q", output)
	}
	if started {
		t.Fatal("the plaintext URL reached the serving branch")
	}
}

// TestRun__reaches_the_identity_check_when_the_url_is_https proves the URL case
// is discriminating: with the same valid identity an https URL passes the URL
// check and fails at the explicit kubeconfig fixture instead, still before the
// serving branch.
func TestRun__reaches_the_identity_check_when_the_url_is_https(t *testing.T) {
	certFile, keyFile := writeTestIdentity(t)
	kubeconfig := filepath.Join(t.TempDir(), "absent")
	code, output, started := runWithoutServing(t,
		"-tls-cert", certFile,
		"-tls-key", keyFile,
		"-client-ca", certFile,
		"-control-plane-ca", certFile,
		"-control-plane-url", "https://control-plane.example.test",
		"-kubeconfig", kubeconfig,
	)
	if code != 1 {
		t.Fatalf("run exited %d, want 1", code)
	}
	if strings.Contains(output, "must be an https URL") {
		t.Fatalf("the https URL was refused by the URL check: %q", output)
	}
	if !strings.Contains(output, "read kubeconfig") {
		t.Fatalf("the run did not reach the explicit kubeconfig failure: %q", output)
	}
	if started {
		t.Fatal("the https URL case reached the serving branch")
	}
}
