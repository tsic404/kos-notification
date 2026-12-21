package backend

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// testAuthority is one certificate authority for TLS fixtures.
type testAuthority struct {
	certificate *x509.Certificate
	key         ed25519.PrivateKey
	pem         []byte
}

// newTestAuthority creates one CA.
func newTestAuthority(t *testing.T) *testAuthority {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate the CA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kos-notification test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatalf("create the CA certificate: %v", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse the CA certificate: %v", err)
	}
	return &testAuthority{
		certificate: certificate,
		key:         private,
		pem:         pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

// issue signs one leaf certificate and returns its PEM files.
func (a *testAuthority) issue(t *testing.T, name string, usages []x509.ExtKeyUsage) (certPEM, keyPEM []byte, certificate tls.Certificate) {
	return a.issueWithNames(t, name, []string{"localhost"}, usages)
}

// issueForHosts signs one leaf certificate for the supplied DNS names and
// returns the TLS key pair.
func (a *testAuthority) issueForHosts(t *testing.T, name string, dnsNames []string) tls.Certificate {
	t.Helper()
	_, _, certificate := a.issueWithNames(t, name, dnsNames, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	return certificate
}

// issueWithNames signs one leaf certificate for the supplied names.
func (a *testAuthority) issueWithNames(t *testing.T, name string, dnsNames []string, usages []x509.ExtKeyUsage) (certPEM, keyPEM []byte, certificate tls.Certificate) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate the %s key: %v", name, err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
		DNSNames:     dnsNames,
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.certificate, public, a.key)
	if err != nil {
		t.Fatalf("sign the %s certificate: %v", name, err)
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatalf("encode the %s key: %v", name, err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedKey})
	certificate, err = tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("build the %s key pair: %v", name, err)
	}
	return certPEM, keyPEM, certificate
}

// pool returns a pool that trusts this CA.
func (a *testAuthority) pool(t *testing.T) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(a.pem) {
		t.Fatalf("trust the test CA")
	}
	return pool
}

// writeFile writes one PEM fixture and returns its path.
func writeFile(t *testing.T, dir, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// fileSet is one written certificate fixture.
type fileSet struct {
	certFile string
	keyFile  string
	caFile   string
}

// files writes one leaf and its CA to a temporary directory.
func (a *testAuthority) files(t *testing.T, leaf string, usages []x509.ExtKeyUsage) fileSet {
	t.Helper()
	certPEM, keyPEM, _ := a.issue(t, leaf, usages)
	dir := t.TempDir()
	return fileSet{
		certFile: writeFile(t, dir, "tls.crt", certPEM),
		keyFile:  writeFile(t, dir, "tls.key", keyPEM),
		caFile:   writeFile(t, dir, "ca.crt", a.pem),
	}
}

// tlsClient is one client identity and the CA that verifies the server.
type tlsClient struct {
	certificate tls.Certificate
	roots       *x509.CertPool
}

// client builds a client TLS configuration.
func (c tlsClient) config() *tls.Config {
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{c.certificate},
		RootCAs:      c.roots,
	}
}
